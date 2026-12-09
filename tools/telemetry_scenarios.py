"""End-to-end scenario checks shared by the CLI regression and unittest suite."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from tools import telemetry as T
from tools import telemetry_mutations as M
from tools.processes import Child, barrier

CHECK_TIMEOUT = 60


def check(name, passed, detail=''):
    return {'name': name, 'passed': bool(passed), 'detail': str(detail)}


def _deadline(seconds=CHECK_TIMEOUT):
    return time.monotonic() + seconds


def _cli_scan(directory, query, query_file):
    query_file = Path(query_file)
    query_file.write_text(json.dumps(query), encoding='utf-8')
    env = dict(os.environ)
    env['PYTHONPATH'] = str(T.ROOT) + os.pathsep + env.get('PYTHONPATH', '')
    return subprocess.run(
        [sys.executable, '-B', '-m', 'columnar_scan_store',
         '--dir', str(directory), 'scan', '--query', str(query_file)],
        cwd=str(T.ROOT), env=env, capture_output=True, text=True, timeout=120)


def _consume_catching(store, query):
    emitted = []
    error = None
    try:
        for record in store.scan(query):
            emitted.append(record)
    except Exception as exc:  # noqa: BLE001 - the scenario records the failure
        error = exc
    return emitted, error


def run_bad_page_matrix(work_root, workload, master_dir):
    """Three checksum-valid illegal pages plus CLI/scan/recover isolation."""
    work_root = Path(work_root)
    work_root.mkdir(parents=True, exist_ok=True)
    css = T.modified_store()
    checks = []
    for kind in ('truncate', 'extra', 'overclaim'):
        label = f'bad-page-{kind}'
        copy_dir = work_root / label
        M.copy_table(master_dir, copy_dir)
        info = M.mutate_reading_window0(copy_dir, kind)
        checks.append(check(f'{label}: mutation prepared with valid outer checksums',
                            info['mutated_length'] > 0, info['detail']))

        # The outer directory is readable and a seq-only projection reads
        # every row without touching the corrupted reading page.
        seq_rows, seq_done = T.collect(css.Store(copy_dir), {'project': ['seq']})
        checks.append(check(f'{label}: seq-only scan reads all 24576 rows',
                            seq_done and seq_done.get('ok') and len(seq_rows) == 24576
                            and seq_done['generation'] == 24,
                            f'rows={len(seq_rows)} gen={seq_done and seq_done.get("generation")}'))

        # The reading projection query must fail and emit no row/ok record.
        emitted, error = _consume_catching(css.Store(copy_dir), T.batch2_reading_query())
        no_success = not any(record.get('ok') for record in emitted)
        no_page_rows = not any('row' in record for record in emitted)
        checks.append(check(f'{label}: reading query errors on illegal page',
                            isinstance(error, css.StoreError), f'{type(error).__name__}: {error}'))
        checks.append(check(f'{label}: no rows or success record emitted',
                            no_success and no_page_rows,
                            f'emitted={len(emitted)}'))

        proc = _cli_scan(copy_dir, T.batch2_reading_query(), work_root / f'q-{kind}.json')
        cli_ok = (proc.returncode == 1 and '"ok": true' not in proc.stdout
                  and '"row"' not in proc.stdout)
        checks.append(check(f'{label}: CLI exits 1 without success output',
                            cli_ok, f'rc={proc.returncode} stderr={proc.stderr.strip()[-160:]}'))

        # Ordinary recover must reject the bad page and retain evidence.
        recover_error = None
        try:
            css.Store(copy_dir).recover()
        except css.StoreError as exc:
            recover_error = exc
        group_exists = (copy_dir / info['group_file']).exists()
        catalog_exists = (copy_dir / css.MANIFEST).exists()
        checks.append(check(f'{label}: recover rejects bad page and keeps files',
                            isinstance(recover_error, css.StoreError) and group_exists and catalog_exists,
                            f'{type(recover_error).__name__}: {recover_error}; group={group_exists}'))
    return checks


def run_stats_mismatch_and_restore(work_root, workload, master_dir):
    """Stats inconsistency rejected by recover; restore healthy bytes then clean."""
    work_root = Path(work_root)
    work_root.mkdir(parents=True, exist_ok=True)
    css = T.modified_store()
    checks = []

    stats_dir = work_root / 'stats-mismatch'
    M.copy_table(master_dir, stats_dir)
    stats_info = M.mutate_stats(stats_dir)
    error = None
    try:
        css.Store(stats_dir).recover()
    except css.StoreError as exc:
        error = exc
    checks.append(check('stats-mismatch: recover rejects inconsistent group statistics',
                        isinstance(error, css.StoreError) and 'statistics mismatch' in str(error),
                        f'{type(error).__name__}: {error}'))
    # Pages themselves decode fully, so ordinary scans still answer.
    rows, done = T.collect(css.Store(stats_dir), T.batch2_reading_query())
    checks.append(check('stats-mismatch: fully decodable pages still serve scans',
                        done and done.get('ok') and len(rows) == 1024,
                        f'rows={len(rows) if rows is not None else 0}'))

    restore_dir = work_root / 'recover-restore'
    M.copy_table(master_dir, restore_dir)
    info = M.mutate_reading_window0(restore_dir, 'truncate')
    residue = M.add_pending_residue(restore_dir)
    catalog_before = (restore_dir / 'catalog.csc').read_bytes()
    group_before = (restore_dir / info['group_file']).read_bytes()
    pending_path = restore_dir / residue

    recover_error = None
    try:
        css.Store(restore_dir).recover()
    except css.StoreError as exc:
        recover_error = exc
    retained = ((restore_dir / info['group_file']).read_bytes() == group_before
                and (restore_dir / 'catalog.csc').read_bytes() == catalog_before
                and pending_path.exists())
    checks.append(check('restore-flow: failed recover retains group, catalog and pending residue',
                        isinstance(recover_error, css.StoreError) and retained,
                        f'recover={recover_error}; retained={retained}; residue={residue}'))

    M.restore_group_and_catalog(master_dir, restore_dir, info['group'])
    result = css.Store(restore_dir).recover()
    cleaned = residue in result['removed']
    checks.append(check('restore-flow: healthy bytes restored, recover succeeds and removes residue',
                        result['generation'] == 24 and result['groups'] == 24 and cleaned
                        and not pending_path.exists(),
                        f'recover={result}; removed={result["removed"]}'))
    rows, done = T.collect(css.Store(restore_dir), T.full_projection_query())
    expected = [[r['seq'], r['reading']] for r in T.expected_all_rows(workload)]
    checks.append(check('restore-flow: full table reads back 24576 ordered rows at gen 24',
                        rows == expected and done and done['generation'] == 24 and done['ok'],
                        f'rows={len(rows)} gen={done and done.get("generation")}'))
    qrows, qdone = T.collect(css.Store(restore_dir), T.batch2_reading_query())
    checks.append(check('restore-flow: batch-2 query back to 2464-byte page payload',
                        qrows == [[v] for v in T.batch2_readings(workload)]
                        and qdone['page_bytes'] <= T.PAGE_READ_LIMIT,
                        f'page_bytes={qdone["page_bytes"]}'))
    return checks


def snapshot_reader_worker(peer, directory):
    store = T.modified_store().Store(
        directory, _test_hook=lambda phase: barrier(peer, phase) if phase == 'snapshot' else None)
    rows, done = T.collect(store, T.full_projection_query())
    peer.send({'rows': rows, 'done': done})


def run_snapshot_isolation(work_root, workload):
    """A scan captured at generation 1 stays on batch 1 while batch 2 lands."""
    work_root = Path(work_root)
    work_root.mkdir(parents=True, exist_ok=True)
    directory = work_root / 'snapshot-isolation'
    frozen = T.frozen_store()
    frozen.Store(directory).init(T.SCHEMA)
    frozen.Store(directory).append(workload[0])
    css = T.modified_store()
    deadline = _deadline(30)
    checks = []
    with Child(snapshot_reader_worker, str(directory)) as reader:
        phase = reader.receive('old scan snapshot capture', deadline)
        checks.append(check('snapshot: reader announced generation-1 capture', phase == 'snapshot', phase))
        # Complete the second batch append while the old scan is paused.
        commit = css.Store(directory).append(workload[1])
        checks.append(check('snapshot: batch 2 appended after old capture',
                            commit['generation'] == 2 and commit['rows'] == 1024, commit))
        new_rows, new_done = T.collect(css.Store(directory), T.full_projection_query())
        expected_two = [[r['seq'], r['reading']] for r in T.expected_all_rows(workload[:2])]
        checks.append(check('snapshot: new scan sees both batches (2048 rows, gen 2)',
                            new_rows == expected_two and new_done['generation'] == 2 and new_done['ok'],
                            f'rows={len(new_rows)} gen={new_done.get("generation")}'))
        reader.send('go')
        old = reader.receive('old scan result', deadline)
        status, _usage = reader.wait(deadline)
        expected_one = [[r['seq'], r['reading']] for r in workload[0]]
        checks.append(check('snapshot: paused old scan returns only batch 1 at gen 1',
                            status == 0 and old['rows'] == expected_one
                            and old['done']['generation'] == 1 and old['done']['matched_rows'] == 1024
                            and old['done']['ok'],
                            f'status={status} rows={len(old["rows"])} gen={old["done"].get("generation")}'))
    return checks


def kill_writer_worker(peer, directory, rows, phase):
    def hook(name):
        if name == phase:
            barrier(peer, phase)
    T.modified_store().Store(directory, _test_hook=hook).append(rows)


def run_kill_boundaries(work_root, workload):
    """SIGKILL at both publication boundaries, recover, retry/append, reopen."""
    work_root = Path(work_root)
    work_root.mkdir(parents=True, exist_ok=True)
    css = T.modified_store()
    frozen = T.frozen_store()
    checks = []
    for phase, visible in (('before_replace', False), ('after_sync', True)):
        label = f'kill-{phase}'
        directory = work_root / label
        frozen.Store(directory).init(T.SCHEMA)
        frozen.Store(directory).append(workload[0])
        g0_files = list(directory.glob('group-*.csg'))
        assert len(g0_files) == 1
        g0_name = g0_files[0].name
        g0_bytes = g0_files[0].read_bytes()
        deadline = _deadline(30)
        with Child(kill_writer_worker, str(directory), workload[1], phase) as writer:
            announced = writer.receive(f'{label} boundary', deadline)
            assert announced == phase, announced
            kill_status = writer.kill()[0]
        checks.append(check(f'{label}: writer killed with SIGKILL at boundary',
                            kill_status == -9, f'wait status={kill_status}'))

        store = css.Store(directory)
        recovery = store.recover()
        expected_gen = 2 if visible else 1
        if visible:
            cleanup_ok = recovery['generation'] == 2 and recovery['removed'] == []
        else:
            removed = recovery['removed']
            cleanup_ok = (recovery['generation'] == 1
                          and '.catalog.pending' in removed
                          and any(name.startswith('group-') and name.endswith('.csg') for name in removed)
                          and len(removed) == 2)
        checks.append(check(f'{label}: reopen+recover keeps {"two" if visible else "one"} batch',
                            cleanup_ok, recovery))

        rows, done = T.collect(css.Store(directory), T.full_projection_query())
        kept = workload[:2] if visible else workload[:1]
        expected = [[r['seq'], r['reading']] for r in T.expected_all_rows(kept)]
        checks.append(check(f'{label}: scan after recovery matches retained batches',
                            rows == expected and done['generation'] == expected_gen and done['ok'],
                            f'rows={len(rows)} gen={done.get("generation")}'))

        if not visible:
            retry = store.append(workload[1])
            checks.append(check(f'{label}: batch 2 can be retried after cleanup',
                                retry['generation'] == 2 and retry['rows'] == 1024, retry))
        third = store.append(workload[2])
        checks.append(check(f'{label}: batch 3 appended', third['generation'] == 3 and third['rows'] == 1024, third))

        # Reopen from scratch and verify the full 3072-row ordered read.
        rows, done = T.collect(css.Store(directory), T.full_projection_query())
        expected_three = [[r['seq'], r['reading']] for r in T.expected_all_rows(workload[:3])]
        g0_after = (directory / g0_name).read_bytes()
        checks.append(check(f'{label}: reopened table restores 3072 rows at generation 3; batch-1 group bytes unchanged',
                            rows == expected_three and done['generation'] == 3 and done['matched_rows'] == 3072
                            and g0_after == g0_bytes,
                            f'rows={len(rows)} gen={done.get("generation")}'))
    return checks


def run_all_scenarios(work_root, workload, master_dir):
    checks = []
    checks += run_bad_page_matrix(work_root / 'matrix', workload, master_dir)
    checks += run_stats_mismatch_and_restore(work_root, workload, master_dir)
    checks += run_snapshot_isolation(work_root, workload)
    checks += run_kill_boundaries(work_root, workload)
    return checks
