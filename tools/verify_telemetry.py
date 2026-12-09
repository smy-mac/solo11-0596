#!/usr/bin/env python3
"""Offline end-to-end regression for the telemetry storage upgrade.

Protocol (mirrors the task's measurement contract):

* the exact 24-batch load from ``tools.telemetry.build_workload`` (one
  ``random.Random(61729)`` generator, mandated call order);
* two versions -- ``frozen`` (verbatim v1 snapshot writes all batches) and
  ``upgraded`` (frozen v1 writes batch 1, upgraded package appends 2..24
  onto the untouched old table);
* one warmup round plus three measured rounds per version, each in an
  independent directory, one sequential client, no concurrency;
* hard assertions: upgraded logical directory size <= 110000 bytes per
  round; the seq-[1024,2047] projection-of-reading query reads <= 4000
  column-page payload bytes; all 24576 rows/values/generation and the
  batch-2 filtered aggregates match;
* checksum-valid illegal pages (truncation / extra bytes / over-claim),
  stats mismatch, failed-recover evidence retention and restore cleanup;
* generation-1 scan snapshot isolation across the batch-2 append;
* SIGKILL at both publication boundaries followed by recover, retry,
  batch-3 append and a 3072-row generation-3 reopen read.

Stderr gets progress; stdout's last line is a ``telemetry-upgrade-v1``
JSON report. Exit code is 0 only when every check passes.
"""
from __future__ import annotations

import hashlib
import json
import os
import platform
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools import telemetry as T  # noqa: E402
from tools import telemetry_scenarios as S  # noqa: E402

WARMUP = 1
REPETITIONS = 3


def log(message):
    print(f'[verify-telemetry] {message}', file=sys.stderr, flush=True)


def evaluate_round(version, index, directory, workload):
    _pkg, store, evidence = T.build_round(directory, workload, version=version)
    total, parts = T.logical_bytes(directory)

    full_start = time.monotonic()
    rows, done = T.collect(store, T.full_projection_query())
    full_seconds = time.monotonic() - full_start
    expected_all = [[r['seq'], r['reading']] for r in T.expected_all_rows(workload)]
    full_ok = rows == expected_all and done and done.get('ok') \
        and done.get('generation') == T.BATCHES and done.get('matched_rows') == T.BATCHES * T.ROWS_PER_BATCH

    q_start = time.monotonic()
    b2_rows, b2_done = T.collect(store, T.batch2_reading_query())
    q_seconds = time.monotonic() - q_start
    b2_values_ok = b2_rows == [[v] for v in T.batch2_readings(workload)]

    filt_rows, filt_done = T.collect(store, T.batch2_notnull_query())
    expected_filt = [[r['seq'], r['reading']] for r in T.batch2_filtered(workload)]
    agg = list(store.scan(T.batch2_aggregate_query()))[0]['aggregate']
    count, nonnull, total_sum = T.batch2_aggregate(workload)
    filter_ok = filt_rows == expected_filt and agg == [count, nonnull, total_sum] \
        and agg == [T.BATCH2_NONNULL_ROWS, T.BATCH2_NONNULL_ROWS, T.BATCH2_SUM]

    recover_result = store.recover()
    recover_ok = recover_result['generation'] == T.BATCHES and recover_result['groups'] == T.BATCHES \
        and recover_result['removed'] == []

    batch0_immutable = True
    if evidence:
        batch0_path = directory / f"group-{evidence['batch0_group']}.csg"
        after = hashlib.sha256(batch0_path.read_bytes()).hexdigest()
        batch0_immutable = after == evidence['batch0_sha256']

    report = {
        'version': version, 'round_index': index, 'directory': str(directory),
        'logical_bytes': total, 'file_count': len(parts), 'parts': parts,
        'full_scan_seconds': full_seconds, 'batch2_query_seconds': q_seconds,
        'full_rows_ok': bool(full_ok), 'batch2_values_ok': bool(b2_values_ok),
        'batch2_page_bytes': b2_done['page_bytes'], 'batch2_pages_read': b2_done['pages_read'],
        'batch2_metadata_bytes': b2_done['metadata_bytes'],
        'batch2_filter_ok': bool(filter_ok), 'batch2_aggregate': agg,
        'recover_ok': bool(recover_ok), 'recover': recover_result,
        'batch0_group': evidence.get('batch0_group') if evidence else None,
        'batch0_immutable': bool(batch0_immutable),
    }
    return report


def run_protocol(work_root, workload, checks):
    rounds = {'frozen': [], 'upgraded': []}
    for version in ('frozen', 'upgraded'):
        for index in range(WARMUP + REPETITIONS):
            role = 'warmup' if index < WARMUP else f'measured-{index - WARMUP + 1}'
            directory = work_root / 'protocol' / f'{version}-{index}'
            log(f'{version} {role} -> {directory}')
            started = time.monotonic()
            report = evaluate_round(version, index, directory, workload)
            report['build_and_verify_seconds'] = time.monotonic() - started
            rounds[version].append(report)
            log(f'  total={report["logical_bytes"]} bytes, batch2 page_payload='
                f'{report["batch2_page_bytes"]}, full_ok={report["full_rows_ok"]}, '
                f'filter_ok={report["batch2_filter_ok"]}, recover_ok={report["recover_ok"]}')

            checks.append({'name': f'{version}/{role}: all 24576 rows, order, gen 24',
                           'passed': report['full_rows_ok'], 'detail': f'{len(report["parts"])} files'})
            checks.append({'name': f'{version}/{role}: batch-2 reading values and filter/aggregate',
                           'passed': report['batch2_values_ok'] and report['batch2_filter_ok'],
                           'detail': f'aggregate={report["batch2_aggregate"]}'})
            checks.append({'name': f'{version}/{role}: healthy recover succeeds cleanly',
                           'passed': report['recover_ok'], 'detail': str(report['recover'])})
            checks.append({'name': f'{version}/{role}: first-batch group bytes stay unchanged',
                           'passed': report['batch0_immutable'],
                           'detail': f"group={report['batch0_group']}"})
            if version == 'frozen' and index >= WARMUP:
                checks.append({'name': f'frozen/measured-{index - WARMUP}: catalog directory is 234917 bytes',
                               'passed': report['logical_bytes'] == T.FROZEN_BASELINE_BYTES,
                               'detail': f'logical_bytes={report["logical_bytes"]}'})
                checks.append({'name': f'frozen/measured-{index - WARMUP}: control query reads 9244 page bytes',
                               'passed': report['batch2_page_bytes'] == 9244,
                               'detail': f'page_bytes={report["batch2_page_bytes"]}'})
            if version == 'upgraded':
                budget_pass = report['logical_bytes'] <= T.BYTE_BUDGET_LIMIT
                page_pass = report['batch2_page_bytes'] <= T.PAGE_READ_LIMIT
                checks.append({'name': f'upgraded/{role}: persistent logical bytes <= 110000',
                               'passed': budget_pass,
                               'detail': f'logical_bytes={report["logical_bytes"]} (limit {T.BYTE_BUDGET_LIMIT})'})
                checks.append({'name': f'upgraded/{role}: reading interval query page payload <= 4000',
                               'passed': page_pass,
                               'detail': f'page_bytes={report["batch2_page_bytes"]} '
                                         f'(pages={report["batch2_pages_read"]}, metadata={report["batch2_metadata_bytes"]})'})
    return rounds


def main(argv=None):
    parser = None
    keep = '--keep' in (argv if argv is not None else sys.argv[1:])
    work_root = Path(tempfile.mkdtemp(prefix='telemetry-verify-'))
    checks = []
    report = {
        'kind': 'telemetry-upgrade-v1',
        'python': sys.version.split()[0], 'platform': platform.platform(),
        'machine': platform.node() or 'unknown',
        'cgroup_limits': T.cgroup_limits(), 'fs': T.fs_kind(work_root),
        'workload': {'seed': T.SEED, 'batches': T.BATCHES, 'rows_per_batch': T.ROWS_PER_BATCH,
                     'total_rows': T.BATCHES * T.ROWS_PER_BATCH,
                     'byte_budget': T.BYTE_BUDGET_LIMIT, 'page_read_budget': T.PAGE_READ_LIMIT,
                     'warmup': WARMUP, 'repetitions': REPETITIONS},
        'checks': checks, 'rounds': {}, 'scenarios': [], 'all_passed': False,
    }
    try:
        log('building exact 24-batch workload with one Random(61729) generator')
        workload = T.build_workload()
        assert T.batch2_aggregate(workload) == (T.BATCH2_NONNULL_ROWS, T.BATCH2_NONNULL_ROWS, T.BATCH2_SUM)

        rounds = run_protocol(work_root, workload, checks)
        report['rounds'] = rounds

        # Pristine upgraded master used by independent-copy fault scenarios.
        master_dir = work_root / 'master-upgraded'
        log('building pristine upgraded master for fault copies')
        _pkg, master_store, _evidence = T.build_round(master_dir, workload, version='upgraded')
        master_total, _ = T.logical_bytes(master_dir)
        checks.append({'name': 'master: upgraded table within byte budget',
                       'passed': master_total <= T.BYTE_BUDGET_LIMIT,
                       'detail': f'logical_bytes={master_total}'})

        log('running bad-page / recovery-restore / snapshot / kill scenarios')
        scenario_checks = S.run_all_scenarios(work_root / 'scenarios', workload, master_dir)
        report['scenarios'] = scenario_checks
        checks.extend(scenario_checks)

        failed = [c for c in checks if not c['passed']]
        report['all_passed'] = not failed
        report['failed_checks'] = [c['name'] for c in failed]
        log(f'{len(checks) - len(failed)}/{len(checks)} checks passed')
        if failed:
            for item in failed:
                log(f'FAILED: {item["name"]} -- {item["detail"]}')
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc(file=sys.stderr)
        report['fatal_error'] = f'{type(exc).__name__}: {exc}'
        report['all_passed'] = False
    finally:
        report['report_sha256'] = hashlib.sha256(
            T.json_line(report).encode('utf-8')).hexdigest()
        print(T.json_line(report))
        if not keep:
            T.remove_work_root(work_root)
        else:
            print(f'[verify-telemetry] kept work root: {work_root}', file=sys.stderr)
    return 0 if report['all_passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
