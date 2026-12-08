"""Compile, validate, and measure the production scanner and writer offline."""
from contextlib import ExitStack
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import signal
import statistics
import sys
import tempfile
import time
import traceback
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import columnar_scan_store as component
from columnar_scan_store import Store
from tools.generate import INITIAL, NARROW, SCHEMA, SEED, SIZE, WAVES, WIDE, batch
from tools.processes import Child, barrier

WARMUP = 1
REPETITIONS = 3
CONCURRENCY = 3
COMMAND = ['python3', '-B', 'tools/verify_baseline.py']


def demand(condition, message):
    if not condition:
        raise RuntimeError(message)


def input_bytes(values):
    return json.dumps(values, ensure_ascii=False, separators=(',', ':')).encode('utf-8') + b'\n'


def narrow_query(wave):
    low = wave * SIZE
    return {'project': NARROW, 'where': [{'column': 'key', 'op': 'range', 'min': low, 'max': low + SIZE - 1},
                                       {'column': 'i1', 'op': 'is_null'}]}


def references():
    """Hash original ordered input independently of storage and query evaluation."""
    source = hashlib.sha256()
    wide = hashlib.sha256()
    narrow_expected = []
    wide_expected = []
    for group in range(INITIAL + WAVES):
        narrow = hashlib.sha256()
        hits = 0
        for row in batch(group):
            source.update(input_bytes([row[col['name']] for col in SCHEMA]))
            wide.update(input_bytes([row[name] for name in WIDE]))
            if row['i1'] is None:
                narrow.update(input_bytes([row[name] for name in NARROW]))
                hits += 1
        if group < WAVES:
            narrow_expected.append((hits, narrow.hexdigest()))
        if INITIAL - 1 <= group < INITIAL + WAVES - 1:
            wide_expected.append(((group + 1) * SIZE, wide.hexdigest()))
    return narrow_expected, wide_expected, source.hexdigest()


def scanning(peer, directory, mode):
    paused = 0.0

    def snapshot(phase):
        nonlocal paused
        start = time.monotonic()
        barrier(peer, phase)
        paused = time.monotonic() - start

    store = Store(directory, _test_hook=snapshot)
    for wave in range(WAVES):
        query = narrow_query(wave) if mode == 'narrow' else {'project': WIDE}
        sha = hashlib.sha256()
        count = 0
        done = None
        start = time.monotonic()
        for item in store.scan(query):
            if 'row' in item:
                sha.update(input_bytes(item['row']))
                count += 1
            else:
                done = item
        elapsed = time.monotonic() - start - paused
        demand(done and done['ok'] and done['matched_rows'] == count, f'{mode}: missing completion')
        peer.send((count, sha.hexdigest(), elapsed, done))


def writing(peer, directory):
    store = Store(directory)
    for wave in range(WAVES):
        rows = list(batch(INITIAL + wave))
        barrier(peer, 'append_ready')
        peer.send(store.append(rows))


def rss_kib(usage):
    multiplier = {'Linux': 1, 'Darwin': 1 / 1024}.get(platform.system())
    demand(multiplier is not None and usage.ru_maxrss > 0, 'unsupported platform or unavailable RSS')
    return usage.ru_maxrss * multiplier


def summarize(samples):
    seconds = sorted(sample[2] for sample in samples)
    return {'rows_per_second': sum(sample[0] for sample in samples) / sum(seconds),
            'p95_ms': 1000 * seconds[math.ceil(0.95 * len(seconds)) - 1],
            'samples': len(samples), 'returned_rows': sum(sample[0] for sample in samples),
            **{key: sum(sample[3][key] for sample in samples) for key in
               ('candidate_groups', 'skipped_groups', 'pages_read', 'pages_decoded', 'page_bytes', 'metadata_bytes')}}


def run_round(directory, expected):
    start = time.monotonic()
    deadline = start + 120
    store = Store(directory)
    store.init(SCHEMA)
    for group in range(INITIAL):
        store.append(batch(group))
    preload = time.monotonic() - start
    samples = {'narrow': [], 'wide': []}
    per_pid = {}
    with ExitStack() as children:
        readers = {mode: children.enter_context(Child(scanning, directory, mode)) for mode in samples}
        writer = children.enter_context(Child(writing, directory))
        for wave in range(WAVES):
            for mode, reader in readers.items():
                demand(reader.receive(f'{mode} wave {wave} snapshot', deadline) == 'snapshot', 'wrong snapshot phase')
            demand(writer.receive(f'writer wave {wave} ready', deadline) == 'append_ready', 'wrong append phase')
            if wave == 0:
                mixed_start = time.monotonic()
            for child in (*readers.values(), writer):
                child.send('go')
            current = {mode: child.receive(f'{mode} wave {wave} result', deadline) for mode, child in readers.items()}
            commit = writer.receive(f'writer wave {wave} commit', deadline)
            mixed_end = time.monotonic()
            demand(commit['generation'] == INITIAL + wave + 1 and commit['rows'] == SIZE, f'wrong commit at wave {wave}')
            for mode, reference in zip(samples, expected):
                sample = current[mode]
                stats = sample[3]
                demand(sample[:2] == reference[wave] and stats['generation'] == INITIAL + wave and sample[2] > 0,
                       f'{mode} reference mismatch at wave {wave}: {sample}')
                skipped = INITIAL + wave - 1 if mode == 'narrow' else 0
                expected_pages = 4 * 3 if mode == 'narrow' else 4 * len(WIDE) * (INITIAL + wave)
                demand(stats['skipped_groups'] == skipped and stats['pages_read'] == expected_pages,
                       f'{mode} unexpected page access at wave {wave}: {stats}')
                samples[mode].append(sample)
        for mode, child in readers.items():
            pid = child.pid
            status, usage = child.wait(deadline)
            demand(status == 0, f'{mode} worker exit {status}')
            per_pid[mode] = {'pid': pid, 'peak_rss_kib': rss_kib(usage)}
        demand(writer.wait(deadline)[0] == 0, 'writer failed')
    final, = store.scan({'aggregate': [{'op': 'count'}]})
    demand(final['aggregate'] == [(INITIAL + WAVES) * SIZE] and final['generation'] == INITIAL + WAVES,
           'wrong final row count or generation')
    elapsed = mixed_end - mixed_start
    return {'preload_seconds': preload, 'total_seconds': time.monotonic() - start,
            'mixed_seconds': elapsed, 'scans_per_second': 2 * WAVES / elapsed,
            'durable_append_rows_per_second': SIZE * WAVES / elapsed,
            'scan_processes': per_pid, 'final_rows': final['matched_rows'],
            **{mode: summarize(items) for mode, items in samples.items()}}


def deadline_expired(signum, frame):
    raise TimeoutError('120-second performance round deadline exceeded')


def tests_and_compile(temporary, report):
    paths = [file for directory in ('columnar_scan_store', 'tests', 'tools')
             for file in sorted((ROOT / directory).glob('*.py'))]
    for i, path in enumerate(paths):
        py_compile.compile(str(path), cfile=str(temporary / f'{i}.pyc'), doraise=True)
    demand(Path(component.__file__).resolve().is_relative_to(ROOT), 'production import came from outside source directory')
    report['checks'].append({'name': 'offline compilation and local import', 'passed': True})
    log = io.StringIO()
    suite = unittest.defaultTestLoader.discover(str(ROOT / 'tests'), top_level_dir=str(ROOT))
    start = time.monotonic()
    class TimedResult(unittest.TextTestResult):
        def startTest(self, test):
            self.started = time.monotonic()
            super().startTest(test)

        def stopTest(self, test):
            if test._testMethodName == 'test_sigkill_publication_boundaries':
                report['fault_test_seconds'] = time.monotonic() - self.started
            super().stopTest(test)

    result = unittest.TextTestRunner(stream=log, verbosity=2, resultclass=TimedResult).run(suite)
    report['test_seconds_including_faults'] = time.monotonic() - start
    report['test_log'] = log.getvalue()
    print(report['test_log'], file=sys.stderr, end='')
    failed = {test._testMethodName for test, _ in result.errors + result.failures}
    for method, name in [('test_projection_encodings_statistics_and_aggregates', 'normal reference and selective page reads'),
                         ('test_invalid_input_and_budget_do_not_publish', 'invalid data and budget rejection'),
                         ('test_lock_timeout', 'lock deadline'),
                         ('test_concurrent_snapshot', 'concurrent generation isolation'),
                         ('test_corruption_retains_evidence', 'corruption rejection and evidence retention'),
                         ('test_sigkill_publication_boundaries', 'SIGKILL and restarted recovery at both commit boundaries')]:
        report['checks'].append({'name': name, 'passed': method not in failed and result.wasSuccessful()})
    demand(result.testsRun >= 6 and result.wasSuccessful(), 'test suite failed or incomplete')


def environment():
    limits = {}
    for filename in ('cpu.max', 'memory.max', 'pids.max'):
        try:
            limits[filename] = Path('/sys/fs/cgroup', filename).read_text().strip()
        except OSError:
            limits[filename] = 'unknown'
    return {'machine': platform.node() or 'unknown', 'architecture': platform.machine() or 'unknown',
            'runtime_platform': platform.platform(), 'python': platform.python_version(),
            'host_platform': os.environ.get('BASELINE_HOST_PLATFORM', 'unknown'),
            'image': os.environ.get('BASELINE_IMAGE', 'unknown'),
            'image_digest': os.environ.get('BASELINE_IMAGE_DIGEST', 'unknown'), 'limits': limits,
            'production_module': str(Path(component.__file__).resolve())}


def main():
    report = {'kind': 'systems-baseline-v1', 'command': COMMAND, 'environment': environment(),
              'workload': {'records': INITIAL * SIZE, 'concurrency': CONCURRENCY, 'warmup': WARMUP,
                           'repetitions': REPETITIONS, 'seed': SEED, 'initial_groups': INITIAL,
                           'rows_per_group': SIZE, 'waves_per_round': WAVES, 'scans_per_round': 2 * WAVES,
                           'appends_per_round': WAVES, 'fault_rounds': 2, 'columns': len(SCHEMA),
                           'narrow_projection': NARROW, 'wide_projection': WIDE},
              'rss_scope': 'maximum wait4 ru_maxrss of individual scan processes in measured rounds, normalized to KiB',
              'checks': [], 'measurements': [], 'rounds': []}
    try:
        os.chdir(ROOT)
        with tempfile.TemporaryDirectory(prefix='columnar-baseline-') as dirname:
            temporary = Path(dirname)
            tests_and_compile(temporary, report)
            narrow, wide, source_digest = references()
            report['workload']['input_sha256'] = source_digest
            signal.signal(signal.SIGALRM, deadline_expired)
            for index in range(WARMUP + REPETITIONS):
                signal.alarm(120)
                try:
                    outcome = run_round(temporary / f'round-{index}', (narrow, wide))
                finally:
                    signal.alarm(0)
                if index < WARMUP:
                    report['warmup_round'] = outcome
                else:
                    report['rounds'].append(outcome)
                print(f'round {index + 1}: {outcome["total_seconds"]:.2f}s, {outcome["final_rows"]} final rows', file=sys.stderr)
        report['checks'].append({'name': 'all workload waves match reference counts, value hashes and generations', 'passed': True})
        rounds = report['rounds']
        metrics = {}
        for mode in ('narrow', 'wide'):
            for key, unit in [('rows_per_second', 'rows/s'), ('p95_ms', 'ms')]:
                metrics[f'{mode}_{key}'] = (statistics.median(r[mode][key] for r in rounds), unit)
        for key, unit in [('mixed_seconds', 's'), ('scans_per_second', 'scans/s'), ('durable_append_rows_per_second', 'rows/s')]:
            metrics[key] = (statistics.median(r[key] for r in rounds), unit)
        # Baseline protocol throughput is successful scans per second in the mixed window.
        metrics['throughput'] = metrics['scans_per_second']
        metrics['peak_rss'] = (max(scan['peak_rss_kib'] for r in rounds for scan in r['scan_processes'].values()), 'KiB')
        demand(all(math.isfinite(value) and value > 0 for value, _ in metrics.values()), 'invalid measurement')
        report['measurements'] = [{'name': name, 'value': value, 'unit': unit} for name, (value, unit) in metrics.items()]
    except Exception as exc:
        traceback.print_exc()
        report['checks'].append({'name': 'baseline execution', 'passed': False})
        report['error'] = str(exc)
    report['report_sha256'] = hashlib.sha256(input_bytes(report)).hexdigest()
    print(json.dumps(report, ensure_ascii=False, allow_nan=False))
    return int('error' in report)


if __name__ == '__main__':
    sys.exit(main())
