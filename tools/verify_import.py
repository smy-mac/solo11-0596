"""Offline acceptance regression for the framed v1 row-group import entry.

Protocol (seed 64109 workload from tools/generate.py):

* 24 batches of 1024 rows (groups 0..23) are sent as one framed v1 group each;
  batch 0's ``key`` first 256-row window is a legal raw page with unchanged
  logical values.  The target is preloaded with a normal append of batch 24.
* A single real ``python -m columnar_scan_store import`` process reads the
  non-rewindable stdin framing.  The slow sender stops after the 23rd complete
  group (before the zero-length end marker); at that pause a normal recover, a
  normal append of batch 25 and a new query all complete while the importer is
  still alive.  An old-generation scan captured before the pause finishes only
  after the import confirms and still returns its captured generation.
* After success, new scans see batches 24 and 25 first, then the 24 imported
  groups in input order (24576 rows).  Batch 26 is then appended and a reopen
  plus recover and scans must still hold.
* One warmup round and three measured rounds use independent directories and
  every round asserts the import-produced logical file-byte peak is at most
  2359296 (including unpublished files, the import manifest, final groups and
  any staging copies; files from the sender, the preloaded table and normal
  appends are excluded).  The meter uses inotify plus a 1 ms poll and is
  self-checked with a file that is created and deleted briefly.
* A CLI rejection sweep covers every mandated error class, including the two
  samples whose outer integrity checks are valid (illegal page encoding data;
  fully decodable but false statistics), a near-end rejection with 24 good
  groups preceding the bad record, failure not undoing a normal append, and a
  later complete import succeeding.
* A real CLI process is SIGKILLed mid-stream; after reopen no import row is
  visible, recover runs, and the same input re-imports.  The deterministic
  both-publication-boundaries SIGKILL case lives in tests/test_import.py and is
  executed by the unittest gate.

Logs go to stderr; the last stdout line is the ``systems-import-v1`` JSON
report.  Exit code is 0 only when every check passes.
"""
import argparse
import ctypes
import hashlib
import json
import os
import platform
import py_compile
import select
import stat as fsstat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from columnar_scan_store import Store, catalog_bytes  # noqa: E402
from columnar_scan_store.format import FILE  # noqa: E402
from tools.generate import SCHEMA, SEED, SIZE, batch  # noqa: E402
from tools.import_fixture import (IMPORT_CAP_BYTES, build_group_bytes,
                                   build_stream, end_marker, frame,
                                   group_id, illegal_page_group,
                                   row_fingerprint, scenario_group_bytes,
                                   stats_mismatch_group, write_batch_jsonl)
from tools.processes import Child, barrier  # noqa: E402

WARMUP = 1
MEASURED = 3
ROUND_DEADLINE = 240


def demand(condition, message):
    if not condition:
        raise RuntimeError(message)


def last_json(text):
    lines = [line for line in text.splitlines() if line.strip()]
    demand(lines, 'no JSON output')
    return json.loads(lines[-1])


def run_cli(directory, command, *, input_bytes=None, timeout=180):
    cmd = [sys.executable, '-B', '-m', 'columnar_scan_store',
           '--dir', str(directory), *command]
    kwargs = {'cwd': str(ROOT), 'stdout': subprocess.PIPE,
             'stderr': subprocess.PIPE, 'timeout': timeout}
    if input_bytes is None:
        kwargs['stdin'] = subprocess.DEVNULL
    else:
        kwargs['input'] = input_bytes
    proc = subprocess.run(cmd, **kwargs)
    return (proc.returncode,
            proc.stdout.decode('utf-8', 'replace'),
            proc.stderr.decode('utf-8', 'replace'))


def fingerprint_rows(rows):
    names = [col['name'] for col in SCHEMA]
    digest = hashlib.sha256()
    for row in rows:
        digest.update(row_fingerprint(row, names))
    return digest.hexdigest()


def hash_scan_worker(peer, directory, pause=False):
    """Forked scan worker: ordered full-schema hash + key sequence."""
    names = [col['name'] for col in SCHEMA]

    def hook(phase):
        if pause and phase == 'snapshot':
            barrier(peer, phase)

    query = {'project': names}
    hasher = hashlib.sha256()
    keys = []
    count = 0
    done = None
    for item in Store(directory, _test_hook=hook).scan(query):
        if 'row' in item:
            values = item['row']
            hasher.update(json.dumps(values, ensure_ascii=False,
                                     separators=(',', ':')).encode('utf-8'))
            hasher.update(b'\n')
            keys.append(values[0])
            count += 1
        else:
            done = item
    peer.send({'count': count, 'sha256': hasher.hexdigest(),
               'keys': keys, 'done': done})


class SpaceMeter:
    """Peak logical bytes attributed to import-owned files in one directory.

    A background thread samples the directory every ``poll_interval`` seconds
    and also wakes immediately on inotify events.  The account callback maps
    each path/stat to the bytes that belong to the import (0 means excluded,
    e.g. preloaded or normal-append group files).
    """

    _IN_CREATE = 0x100
    _IN_DELETE = 0x200
    _IN_MOVED_FROM = 0x40
    _IN_MOVED_TO = 0x80
    _IN_MODIFY = 0x2
    _IN_CLOSE_WRITE = 0x8
    _MASK = (_IN_CREATE | _IN_DELETE | _IN_MOVED_FROM | _IN_MOVED_TO
             | _IN_MODIFY | _IN_CLOSE_WRITE)

    def __init__(self, directory, account, poll_interval=0.001):
        self.directory = Path(directory)
        self.account = account
        self.poll_interval = poll_interval
        self.peak = 0
        self.peak_detail = None
        self.peak_at = None
        self.samples = 0
        self.event_batches = 0
        self.all_peak = 0
        self._stop = threading.Event()
        self._thread = None
        self._fd = None

    def _open_inotify(self):
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            fd = libc.inotify_init1(0o2000000 | 0o4000)  # CLOEXEC|NONBLOCK
            if fd < 0:
                return None
            watch = libc.inotify_add_watch(fd, os.fsencode(str(self.directory)),
                                           self._MASK)
            if watch < 0:
                os.close(fd)
                return None
            self._fd = fd
            return fd
        except Exception:
            return None

    def sample(self):
        total = 0
        all_total = 0
        detail = {}
        try:
            entries = list(os.scandir(self.directory))
        except FileNotFoundError:
            return
        for entry in entries:
            try:
                stat_result = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not fsstat.S_ISREG(stat_result.st_mode):
                continue
            all_total += stat_result.st_size
            counted = self.account(entry.path, stat_result) or 0
            if counted:
                total += counted
                detail[entry.name] = {'size': stat_result.st_size, 'counted': counted}
        self.samples += 1
        if all_total > self.all_peak:
            self.all_peak = all_total
        if total > self.peak:
            self.peak = total
            self.peak_detail = detail
            self.peak_at = time.monotonic()

    def _run(self):
        fd = self._open_inotify()
        while not self._stop.is_set():
            if fd is not None:
                readable, _, _ = select.select([fd], [], [], self.poll_interval)
                if readable:
                    try:
                        data = os.read(fd, 65536)
                    except OSError:
                        data = b''
                    if data:
                        self.event_batches += 1
                        self.sample()
                        while True:
                            extra, _, _ = select.select([fd], [], [], 0)
                            if not extra:
                                break
                            try:
                                os.read(fd, 65536)
                            except OSError:
                                break
            else:
                time.sleep(self.poll_interval)
            self.sample()
        self.sample()

    def start(self):
        self._thread = threading.Thread(target=self._run, name='space-meter',
                                        daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None


class RssSampler:
    def __init__(self, pid, interval=0.005):
        self.pid = pid
        self.interval = interval
        self.peak_kib = 0
        self._stop = threading.Event()
        self._thread = None

    def _run(self):
        status = Path(f'/proc/{self.pid}/status')
        while not self._stop.is_set():
            try:
                for line in status.read_text().splitlines():
                    if line.startswith('VmHWM:'):
                        self.peak_kib = max(self.peak_kib, int(line.split()[1]))
            except OSError:
                pass
            self._stop.wait(self.interval)

    def start(self):
        self._thread = threading.Thread(target=self._run, name='rss-sampler',
                                       daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)


def meter_canary(work):
    directory = work / 'meter-canary'
    directory.mkdir()
    meter = SpaceMeter(directory, lambda _path, stat_result: stat_result.st_size)
    meter.start()
    time.sleep(0.02)
    canary = directory / 'briefly-created-deleted.bin'
    with open(canary, 'wb') as handle:
        handle.write(b'x' * 70000)
        handle.flush()
        os.fsync(handle.fileno())
    time.sleep(0.05)
    canary.unlink()
    time.sleep(0.02)
    meter.stop()
    demand(meter.peak >= 70000,
           f'meter failed to count a transient file: peak={meter.peak}')
    return {'canary_bytes': 70000, 'meter_peak_bytes': meter.peak,
            'samples': meter.samples, 'inotify_batches': meter.event_batches}


def compile_and_test_gate(work):
    paths = [path for directory in ('columnar_scan_store', 'tests', 'tools')
             for path in sorted((ROOT / directory).glob('*.py'))]
    for index, path in enumerate(paths):
        py_compile.compile(str(path), cfile=str(work / f'compile-{index}.pyc'),
                            doraise=True)
    proc = subprocess.run([sys.executable, '-B', '-m', 'unittest', 'discover'],
                         cwd=str(ROOT), stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, timeout=300)
    log = proc.stdout.decode('utf-8', 'replace')
    (work / 'unittest.log').write_text(log, encoding='utf-8')
    demand(proc.returncode == 0 and 'OK' in log, 'unittest gate failed; see unittest.log')
    return {'compiled_files': len(paths), 'unittest_returncode': proc.returncode,
            'log_tail': '\n'.join(log.splitlines()[-6:])}


def phase_rejection_cli(work, groups):
    directory = work / 'rejection'
    directory.mkdir()
    table = directory / 'table'
    store = Store(table)
    store.init(SCHEMA)
    store.append(list(batch(24)))
    write_batch_jsonl(directory / 'batch-025.jsonl', 25)

    legal_delta = build_group_bytes(SCHEMA, list(batch(5)), group_id(105))
    bad_page = illegal_page_group(legal_delta)
    legal_stats = build_group_bytes(SCHEMA, list(batch(6)), group_id(106))
    bad_stats = stats_mismatch_group(legal_stats)
    other_schema = [{'name': 'key', 'type': 'int', 'nullable': False},
                    {'name': 'extra', 'type': 'text', 'nullable': True}]
    mismatched = build_group_bytes(
        other_schema, [{'key': i, 'extra': f'x{i}'} for i in range(10)],
        group_id(107))
    corrupted_footer = bytearray(legal_delta)
    corrupted_footer[-1] ^= 0xFF

    cases = [
        ('length-over-limit', struct.pack('<I', FILE + 1), 'exceeds'),
        ('truncated-length-prefix', b'\x01\x00', 'length prefix'),
        ('truncated-group', struct.pack('<I', 50000) + legal_delta[:100], 'truncated'),
        ('missing-end-marker', build_stream(groups[:2], with_end=False), 'end marker'),
        ('data-after-end-marker', end_marker() + b'X', 'after end'),
        ('empty-batch', end_marker(), 'empty'),
        ('schema-mismatch', build_stream([mismatched]), 'schema'),
        ('illegal-page-data-valid-outer-checksums', build_stream([bad_page]), 'delta'),
        ('decodable-but-false-statistics', build_stream([bad_stats]), 'statistics'),
        ('footer-checksum', build_stream([bytes(corrupted_footer)]), 'checksum'),
        ('near-end-rejected-24-good-then-bad', build_stream(groups + [bad_stats]),
         'statistics'),
    ]
    case_results = []
    for name, payload, needle in cases:
        code, out, err = run_cli(table, ['import'], input_bytes=payload)
        last_error = err.strip().splitlines()[-1] if err.strip() else ''
        ok = code == 1 and not out.strip() and needle in err
        case_results.append({'name': name, 'exit_code': code, 'rejected': ok,
                             'error': last_error})
        demand(ok, f'rejection case {name}: code={code} needle={needle!r} '
                   f'err={err!r} out={out!r}')

    # A failed import must not undo the ordinary append that follows it.
    code, out, err = run_cli(table, ['append', '--input',
                                     str(directory / 'batch-025.jsonl')])
    demand(code == 0, f'append after rejection failed: {err}')
    appended = last_json(out)
    demand(appended['generation'] == 2 and appended['rows'] == SIZE,
           f'append after rejection wrong: {out}')

    # And a later complete import on the same table must succeed.
    code, out, err = run_cli(table, ['import'], input_bytes=build_stream(groups))
    demand(code == 0, f'complete import after failures failed: {err}')
    imported = last_json(out)
    demand(imported['ok'] and imported['generation'] == 26
           and imported['groups'] == 24 and imported['rows'] == 24576,
           f'post-failure import wrong: {out}')

    reader = Child(hash_scan_worker, table, False)
    result = reader.receive('rejection-phase ordered scan',
                            time.monotonic() + ROUND_DEADLINE)
    code, _usage = reader.wait(time.monotonic() + ROUND_DEADLINE)
    demand(code == 0, 'rejection-phase scan worker failed')
    expected = (list(batch(24)) + list(batch(25))
                + [row for g in range(24) for row in batch(g)])
    demand(result['count'] == 26 * SIZE, 'rejection-phase row count mismatch')
    demand(result['sha256'] == fingerprint_rows(expected),
           'rejection-phase ordered hash mismatch')
    demand(result['done']['generation'] == 26, 'rejection-phase generation mismatch')
    code, out, err = run_cli(table, ['recover'])
    demand(code == 0 and last_json(out)['removed'] == [],
           f'rejection-phase recover wrong: {out} {err}')
    return {'cases': case_results, 'final_generation': 26,
            'ordered_sha256': result['sha256']}


def phase_space_rejection(work, groups):
    """Meter a stream rejected only at its final record (24 good groups + bad)."""
    directory = work / 'space-rejection'
    directory.mkdir()
    table = directory / 'table'
    store = Store(table)
    store.init(SCHEMA)
    store.append(list(batch(24)))
    bad_last = stats_mismatch_group(
        build_group_bytes(SCHEMA, list(batch(99)), group_id(199)))
    payload = build_stream(groups + [bad_last])

    meter = SpaceMeter(table, lambda _path, stat_result: stat_result.st_size)
    meter.start()
    time.sleep(0.02)
    code, _out, err = run_cli(table, ['import'], input_bytes=payload, timeout=180)
    time.sleep(0.02)
    meter.stop()

    demand(code == 1 and 'statistics' in err,
           f'near-end rejection did not fail explicitly: code={code} err={err}')
    count_query = directory / 'count.json'
    count_query.write_text(json.dumps({'aggregate': [{'op': 'count'}]}))
    ccode, cout, cerr = run_cli(table, ['scan', '--query', str(count_query)])
    record = last_json(cout)
    demand(ccode == 0 and record['aggregate'] == [SIZE]
           and record['generation'] == 1,
           f'near-end rejected import became visible: {cout} {cerr}')
    return {'exit_code': code, 'error': err.strip().splitlines()[-1],
            'stream_bytes': len(payload),
            'meter_peak_all_table_bytes': meter.peak, 'meter_samples': meter.samples,
            'remaining_generation': 1, 'remaining_rows': SIZE,
            'space_cap_bytes': IMPORT_CAP_BYTES,
            'within_cap': meter.peak <= IMPORT_CAP_BYTES}


def phase_kill_restart(work, groups):
    directory = work / 'kill-restart'
    directory.mkdir()
    table = directory / 'table'
    store = Store(table)
    store.init(SCHEMA)
    store.append(list(batch(24)))

    proc = subprocess.Popen(
        [sys.executable, '-B', '-m', 'columnar_scan_store', '--dir', str(table),
         'import'], cwd=str(ROOT), stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    killed = False
    try:
        for data in groups[:12]:
            proc.stdin.write(frame(data))
            proc.stdin.flush()
        time.sleep(0.3)  # let the importer consume and validate the 12 records
        proc.kill()
        killed = True
        proc.wait(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=30)
        try:
            proc.stdin.close()
        except OSError:
            pass

    count_query = directory / 'count.json'
    count_query.write_text(json.dumps({'aggregate': [{'op': 'count'}]}))
    code, out, err = run_cli(table, ['scan', '--query', str(count_query)])
    demand(code == 0, f'post-kill scan failed: {err}')
    record = last_json(out)
    demand(record['aggregate'] == [SIZE] and record['generation'] == 1,
           f'killed import leaked rows: {out}')

    code, out, err = run_cli(table, ['recover'])
    demand(code == 0, f'post-kill recover failed: {err}')
    recovery = last_json(out)
    demand(recovery['generation'] == 1, f'post-kill recover generation: {out}')

    code, out, err = run_cli(table, ['import'], input_bytes=build_stream(groups))
    demand(code == 0, f're-import after kill failed: {err}')
    reimported = last_json(out)
    demand(reimported['generation'] == 25 and reimported['groups'] == 24,
           f're-import record wrong: {out}')

    reader = Child(hash_scan_worker, table, False)
    result = reader.receive('kill-restart ordered scan',
                           time.monotonic() + ROUND_DEADLINE)
    code, _usage = reader.wait(time.monotonic() + ROUND_DEADLINE)
    demand(code == 0, 'kill-restart scan worker failed')
    expected = list(batch(24)) + [row for g in range(24) for row in batch(g)]
    demand(result['count'] == 25 * SIZE, 'kill-restart row count mismatch')
    demand(result['sha256'] == fingerprint_rows(expected),
           'kill-restart ordered hash mismatch')
    demand(result['done']['generation'] == 25, 'kill-restart generation mismatch')
    code, out, err = run_cli(table, ['recover'])
    demand(code == 0 and last_json(out)['generation'] == 25
           and last_json(out)['removed'] == [], f'final recover wrong: {out}')
    return {'sigkill_after_records': 12, 'killed': killed,
            'post_kill_generation': 1, 'recover_removed': recovery['removed'],
            'reimport_generation': 25, 'ordered_sha256': result['sha256']}


def run_acceptance_round(index, work, groups):
    deadline = time.monotonic() + ROUND_DEADLINE
    round_dir = work / f'round-{index}'
    round_dir.mkdir(parents=True)
    table = round_dir / 'table'
    store = Store(table)
    store.init(SCHEMA)
    preload_start = time.monotonic()
    preload_commit = store.append(list(batch(24)))
    preload_seconds = time.monotonic() - preload_start

    write_batch_jsonl(round_dir / 'batch-025.jsonl', 25)
    write_batch_jsonl(round_dir / 'batch-026.jsonl', 26)
    pause_query = round_dir / 'query-pause.json'
    pause_query.write_text(json.dumps(
        {'aggregate': [{'op': 'count'}, {'op': 'sum', 'column': 'key'}]}))
    range_query = round_dir / 'query-import-keys.json'
    range_query.write_text(json.dumps(
        {'aggregate': [{'op': 'count'}, {'op': 'sum', 'column': 'key'}],
         'where': [{'column': 'key', 'op': 'range', 'min': 0, 'max': 24575}]}))
    null_query = round_dir / 'query-i1-null.json'
    expected_nulls_import = sum(1 for g in range(24) for row in batch(g)
                                if row['i1'] is None)
    # The null query runs at generation 26: batches 24 and 25 precede the import.
    expected_nulls_gen26 = sum(1 for g in (24, 25, *range(24))
                               for row in batch(g) if row['i1'] is None)
    null_query.write_text(json.dumps(
        {'aggregate': [{'op': 'count'}],
         'where': [{'column': 'i1', 'op': 'is_null'}]}))
    count_query = round_dir / 'query-count.json'
    count_query.write_text(json.dumps({'aggregate': [{'op': 'count'}]}))

    import_ids = {group_id(g) for g in range(len(groups))}
    catalog_state = {'size': None}

    def account(path, stat_result):
        name = os.path.basename(path)
        gid = None
        if name.startswith('group-') and name.endswith('.csg'):
            gid = name[len('group-'):-len('.csg')]
        elif name.startswith('.group-') and name.endswith('.pending'):
            gid = name[len('.group-'):-len('.pending')]
        if gid in import_ids:
            return stat_result.st_size
        if (name in ('catalog.csc', '.catalog.pending')
                and catalog_state['size']
                and stat_result.st_size == catalog_state['size']):
            return stat_result.st_size
        return 0

    meter = SpaceMeter(table, account)
    rss = None
    proc = None
    old_reader = new_reader = final_reader = None
    try:
        old_reader = Child(hash_scan_worker, table, True)
        snapshot_phase = old_reader.receive('old generation snapshot', deadline)
        demand(snapshot_phase == 'snapshot', 'old reader missed snapshot barrier')
        meter.start()

        spawn_start = time.monotonic()
        proc = subprocess.Popen(
            [sys.executable, '-B', '-m', 'columnar_scan_store', '--dir', str(table),
             'import'], cwd=str(ROOT), stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        rss = RssSampler(proc.pid)
        rss.start()

        send_start = time.monotonic()
        for data in groups:  # sender writes groups 0..23, then stops before marker
            proc.stdin.write(frame(data))
            proc.stdin.flush()
        send_seconds = time.monotonic() - send_start
        pause_start = time.monotonic()

        # Pause point, in the protocol order: ordinary recover, ordinary append
        # of batch 25, then a new query.  The importer process is still alive
        # and blocked on its stdin (it holds no directory lock while reading),
        # so each of these separate CLI processes completes before the sender
        # resumes.
        rec_code, rec_out, rec_err = run_cli(table, ['recover'])
        demand(rec_code == 0, f'pause recover failed: {rec_err}')
        recovery = last_json(rec_out)
        demand(recovery['generation'] == 1 and recovery['removed'] == [],
               f'pause recover result wrong: {rec_out}')

        app_code, app_out, app_err = run_cli(
            table, ['append', '--input', str(round_dir / 'batch-025.jsonl')])
        pause_ops_seconds = time.monotonic() - pause_start
        demand(app_code == 0, f'pause append batch25 failed: {app_err}')
        appended25 = last_json(app_out)
        demand(appended25['generation'] == 2 and appended25['rows'] == SIZE,
               f'pause append result wrong: {app_out}')
        g25 = appended25['group']

        q_code, q_out, q_err = run_cli(table, ['scan', '--query', str(pause_query)])
        demand(q_code == 0, f'pause query failed: {q_err}')
        pause_record = last_json(q_out)
        demand(pause_record.get('ok') and pause_record['generation'] == 2
               and pause_record['aggregate'] == [2 * SIZE, sum(range(24 * SIZE, 26 * SIZE))],
               f'pause query saw wrong state: {q_out}')

        _schema, refs_gen2, _meta_len = Store(table)._read_catalog()
        g25_ref = next(ref for ref in refs_gen2 if ref[0] == g25)
        final_refs = refs_gen2 + [[group_id(g), SIZE, len(groups[g])]
                                  for g in range(len(groups))]
        catalog_state['size'] = len(catalog_bytes(SCHEMA, final_refs))

        # Sender resumes: zero-length end marker and EOF.
        proc.stdin.write(end_marker())
        proc.stdin.close()
        imp_code = proc.wait(timeout=ROUND_DEADLINE)
        imp_out = proc.stdout.read().decode('utf-8', 'replace')
        imp_err = proc.stderr.read().decode('utf-8', 'replace')
        import_seconds = time.monotonic() - spawn_start
        import_rss_kib = rss.peak_kib if rss is not None else None
        rss.stop()
        rss = None
        meter.stop()
        demand(imp_code == 0, f'import process exited {imp_code}: {imp_err}')
        imported = last_json(imp_out)
        demand(imported.get('ok') and imported['generation'] == 26
               and imported['groups'] == 24 and imported['rows'] == 24576
               and imported['bytes'] == sum(map(len, groups)),
               f'import success record wrong: {imp_out} {imp_err}')

        peak = meter.peak
        demand(peak <= IMPORT_CAP_BYTES,
               f'import space peak {peak} > cap {IMPORT_CAP_BYTES} '
               f'(detail={meter.peak_detail})')
        demand(peak >= sum(map(len, groups)),
               f'meter peak {peak} below imported group bytes {sum(map(len, groups))}')

        # The pre-pause snapshot finishes after commit and keeps gen 1.
        old_reader.send('go')
        old_result = old_reader.receive('old snapshot after import', deadline)
        old_code, old_usage = old_reader.wait(deadline)
        demand(old_code == 0, 'old snapshot worker exited nonzero')
        expected_g24 = list(batch(24))
        demand(old_result['count'] == SIZE, f'old scan count {old_result["count"]}')
        demand(old_result['sha256'] == fingerprint_rows(expected_g24),
               'old snapshot returned data outside its captured generation')
        demand(old_result['done']['generation'] == 1 and old_result['done']['ok'],
               'old snapshot completion record wrong')

        # New scan order: batch24, batch25, then batches 0..23 in input order.
        new_reader = Child(hash_scan_worker, table, False)
        new_result = new_reader.receive('post-import ordered scan', deadline)
        new_code, _usage = new_reader.wait(deadline)
        demand(new_code == 0, 'post-import scan worker failed')
        expected_pre26 = (list(batch(24)) + list(batch(25))
                          + [row for g in range(24) for row in batch(g)])
        expected_keys_pre26 = [row['key'] for row in expected_pre26]
        demand(new_result['count'] == 26 * SIZE, 'post-import count mismatch')
        demand(new_result['keys'] == expected_keys_pre26,
               'post-import key order mismatch')
        demand(new_result['sha256'] == fingerprint_rows(expected_pre26),
               'post-import full-row hash mismatch')
        demand(new_result['done']['generation'] == 26
               and new_result['done']['matched_rows'] == 26 * SIZE,
               'post-import completion record wrong')

        # Integer range and null predicates plus aggregates on imported data.
        rc, ro, re_err = run_cli(table, ['scan', '--query', str(range_query)])
        demand(rc == 0, f'import range query failed: {re_err}')
        range_record = last_json(ro)
        demand(range_record['aggregate'] == [24 * SIZE, sum(range(24 * SIZE))],
               f'import range aggregate wrong: {ro}')
        nc, no, ne_err = run_cli(table, ['scan', '--query', str(null_query)])
        demand(nc == 0, f'import null query failed: {ne_err}')
        null_record = last_json(no)
        demand(null_record['aggregate'] == [expected_nulls_gen26],
               f'import null aggregate wrong: {no}')

        # Normal append of batch 26 after the import.
        ac, ao, ae = run_cli(table, ['append', '--input',
                                     str(round_dir / 'batch-026.jsonl')])
        demand(ac == 0, f'batch26 append failed: {ae}')
        appended26 = last_json(ao)
        demand(appended26['generation'] == 27 and appended26['rows'] == SIZE,
               f'batch26 append result wrong: {ao}')

        # Reopen: recover must validate and keep everything; scans hold.
        vc, vo, ve = run_cli(table, ['recover'])
        demand(vc == 0, f'reopen recover failed: {ve}')
        recovered = last_json(vo)
        demand(recovered['generation'] == 27 and recovered['groups'] == 27
               and recovered['removed'] == [], f'reopen recover wrong: {vo}')

        final_reader = Child(hash_scan_worker, table, False)
        final_result = final_reader.receive('reopened ordered scan', deadline)
        final_code, _usage = final_reader.wait(deadline)
        demand(final_code == 0, 'reopened scan worker failed')
        expected_post26 = (list(batch(24)) + list(batch(25))
                           + [row for g in range(24) for row in batch(g)]
                           + list(batch(26)))
        demand(final_result['count'] == 27 * SIZE, 'reopened count mismatch')
        demand(final_result['keys'] == [row['key'] for row in expected_post26],
               'reopened key order mismatch')
        demand(final_result['sha256'] == fingerprint_rows(expected_post26),
               'reopened full-row hash mismatch')
        demand(final_result['done']['generation'] == 27,
               'reopened scan generation mismatch')
        cc, co, ce = run_cli(table, ['scan', '--query', str(count_query)])
        demand(cc == 0 and last_json(co)['aggregate'] == [27 * SIZE],
               f'final count query wrong: {co} {ce}')

        return {
            'round': index,
            'independent_directory': str(round_dir),
            'preload_seconds': round(preload_seconds, 3),
            'sender_write_seconds': round(send_seconds, 3),
            'pause_ops_seconds': round(pause_ops_seconds, 3),
            'import_wall_seconds': round(import_seconds, 3),
            'import_peak_rss_kib': import_rss_kib,
            'peak_import_bytes': peak,
            'space_cap_bytes': IMPORT_CAP_BYTES,
            'within_cap': peak <= IMPORT_CAP_BYTES,
            'meter_all_table_peak_bytes': meter.all_peak,
            'meter_samples': meter.samples,
            'meter_inotify_batches': meter.event_batches,
            'meter_peak_detail': meter.peak_detail,
            'pause_recover': recovery,
            'pause_append_generation': appended25['generation'],
            'pause_query_aggregate': pause_record['aggregate'],
            'old_snapshot_generation': old_result['done']['generation'],
            'old_snapshot_sha256': old_result['sha256'],
            'post_import_generation': new_result['done']['generation'],
            'post_import_sha256': new_result['sha256'],
            'expected_null_i1_import_only': expected_nulls_import,
            'expected_null_i1_generation_26': expected_nulls_gen26,
            'final_generation': 27,
            'final_sha256': final_result['sha256'],
            'reopen_recover_removed': recovered['removed'],
        }
    finally:
        for child in (old_reader, new_reader, final_reader):
            if child is not None and getattr(child, 'pid', None) is not None:
                try:
                    child.kill()
                except Exception:
                    pass
        if proc is not None and proc.poll() is None:
            try:
                proc.kill()
                proc.wait(timeout=10)
            except Exception:
                pass
        if meter is not None:
            meter.stop()
        if rss is not None:
            rss.stop()


def environment_info():
    info = {'platform': platform.platform(), 'python': platform.python_version(),
            'cpu_count_host': os.cpu_count(), 'machine': platform.node() or 'unknown'}
    for filename in ('cpu.max', 'memory.max'):
        try:
            info[filename] = (Path('/sys/fs/cgroup') / filename).read_text().strip()
        except OSError:
            info[filename] = 'unknown'
    return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', default=None,
                        help='directory for round tables and logs (default: temp dir)')
    parser.add_argument('--measured-rounds', type=int, default=MEASURED)
    args = parser.parse_args()
    os.chdir(ROOT)
    work = Path(args.workdir) if args.workdir else Path(
        tempfile.mkdtemp(prefix='columnar-import-verify-'))
    work.mkdir(parents=True, exist_ok=True)
    report = {
        'kind': 'systems-import-v1',
        'command': 'python3 -B tools/verify_import.py',
        'environment': environment_info(),
        'workload': {'seed': SEED, 'import_batches': 24, 'rows_per_batch': SIZE,
                     'import_rows': 24 * SIZE, 'raw_key_first_window': True,
                     'normal_preload_batch': 24, 'pause_append_batch': 25,
                     'post_import_append_batch': 26, 'schema_columns': len(SCHEMA),
                     'space_cap_bytes': IMPORT_CAP_BYTES, 'warmup_rounds': WARMUP,
                     'measured_rounds': args.measured_rounds},
        'checks': [], 'rounds': [],
    }
    try:
        gate = compile_and_test_gate(work)
        report['gate'] = gate
        report['checks'].append({'name': 'compile all modules and pass unittest suite '
                                          '(rejection, concurrency, SIGKILL boundaries)',
                                 'passed': True})
        canary = meter_canary(work)
        report['meter_canary'] = canary
        report['checks'].append({'name': 'space meter counts briefly created/deleted files',
                                 'passed': canary['meter_peak_bytes'] >= 70000})

        groups = scenario_group_bytes()
        report['workload']['wire_group_bytes_total'] = sum(map(len, groups))
        report['workload']['wire_stream_bytes_total'] = len(build_stream(groups))

        rejection = phase_rejection_cli(work, groups)
        report['rejection'] = rejection
        report['checks'].append({'name': 'CLI rejection matrix and failure/append/reimport',
                                 'passed': all(c['rejected'] for c in rejection['cases'])})

        kill = phase_kill_restart(work, groups)
        report['kill_restart'] = kill
        report['checks'].append({'name': 'SIGKILL before publish: no rows, recover, reimport',
                                 'passed': kill['reimport_generation'] == 25})

        space_rej = phase_space_rejection(work, groups)
        report['space_rejection'] = space_rej
        report['checks'].append(
            {'name': 'space regression meters a near-end rejection and stays within cap',
             'passed': space_rej['exit_code'] == 1 and space_rej['within_cap']
             and space_rej['remaining_generation'] == 1})

        for index in range(WARMUP + args.measured_rounds):
            outcome = run_acceptance_round(index, work, groups)
            if index == 0:
                report['warmup_round'] = outcome
            else:
                report['rounds'].append(outcome)
            print(f"round {index}: peak_import_bytes={outcome['peak_import_bytes']} "
                  f"cap={IMPORT_CAP_BYTES} within={outcome['within_cap']} "
                  f"import={outcome['import_wall_seconds']}s "
                  f"final_gen={outcome['final_generation']} sha={outcome['final_sha256'][:12]}",
                  file=sys.stderr, flush=True)

        demand(all(r['within_cap'] for r in report['rounds']),
               'one or more measured rounds exceeded the space cap')
        demand(len(report['rounds']) == args.measured_rounds, 'missing measured rounds')
        report['checks'].append(
            {'name': 'warmup + measured rounds: pause concurrency, snapshot isolation, '
                     'order/values/predicates/aggregates, space cap, reopen recover',
             'passed': True,
             'space_peaks': [r['peak_import_bytes'] for r in report['rounds']]})
        report['workdir'] = str(work)
        payload = json.dumps(report, ensure_ascii=False, separators=(',', ':'),
                             allow_nan=False).encode('utf-8')
        report['report_sha256'] = hashlib.sha256(payload).hexdigest()
        print(json.dumps(report, ensure_ascii=False, allow_nan=False))
        print(f'evidence directory: {work}', file=sys.stderr)
        return 0
    except Exception as exc:
        traceback.print_exc()
        report['checks'].append({'name': 'import acceptance execution', 'passed': False})
        report['error'] = f'{type(exc).__name__}: {exc}'
        report['workdir'] = str(work)
        print(json.dumps(report, ensure_ascii=False, allow_nan=False))
        return 1


if __name__ == '__main__':
    sys.exit(main())
