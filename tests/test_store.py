import fcntl
import json
import signal
import contextlib
import io
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from columnar_scan_store.__main__ import main

from columnar_scan_store import Store, StoreError, group_file, read_batch
from columnar_scan_store.format import TAIL
from tools.processes import Child, barrier

SCHEMA = [{'name': name, 'type': kind, 'nullable': nullable} for name, kind, nullable in
          [('key', 'int', False), ('n', 'int', True), ('word', 'text', True), ('unique', 'text', False)]]
QUERY = {'project': ['key', 'n', 'word', 'unique']}


def rows(base, size):
    return [dict(key=base + i, n=None if i < 256 else (-(1 << 63), (1 << 63) - 1)[i % 2],
                 word=(None, '', '重复', '重复')[i % 4], unique=f'{base}:{i}') for i in range(size)]


def read_worker(peer, directory, pause):
    hook = (lambda phase: barrier(peer, phase)) if pause else None
    peer.send(list(Store(directory, _test_hook=hook).scan(QUERY)))


def write_worker(peer, directory, batch, stop):
    def hook(phase):
        if stop == phase:
            barrier(peer, phase)
    peer.send(Store(directory, _test_hook=hook).append(batch))


def recover_worker(peer, directory):
    peer.send(Store(directory).recover())


def cli_worker(peer, directory, query):
    data = io.BytesIO()
    stdout = io.TextIOWrapper(data, encoding='utf-8')
    stderr = io.StringIO()
    argv = ['columnar_scan_store', '--dir', str(directory), 'scan', '--query', str(query)]
    with patch.object(sys, 'argv', argv), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = main()
    peer.send((code, data.getvalue(), stderr.getvalue()))


class TableTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'table')
        self.store.init(SCHEMA)

    def check_rows(self, stream, expected, generation):
        self.assertEqual([item['row'] for item in stream[:-1]],
                         [[row[name] for name in QUERY['project']] for row in expected])
        self.assertEqual(stream[-1]['generation'], generation)
        self.assertEqual(stream[-1]['matched_rows'], len(expected))
        self.assertTrue(stream[-1]['ok'])

    def test_projection_encodings_statistics_and_aggregates(self):
        batches = [rows(0, 513), rows(1000, 257)]
        for batch in batches:
            self.store.append(batch)
        all_rows = batches[0] + batches[1]
        self.check_rows(list(self.store.scan(QUERY)), all_rows, 2)
        schema, refs, _ = self.store._read_catalog()
        with self.store._group(schema, refs[0]) as (_, cols, _):
            # The upgraded writer encodes the dense consecutive key page as
            # the new 'seq' codec; the other first-page choices are unchanged.
            self.assertEqual([column[1][0][4] for column in cols], ['seq', 'empty', 'dict', 'raw'])
        where = [{'column': 'key', 'op': 'range', 'min': 255, 'max': 256}, {'column': 'word', 'op': 'is_not_null'}]
        result = list(self.store.scan({'project': ['key'], 'where': where}))
        expected = [[r['key']] for r in all_rows if 255 <= r['key'] <= 256 and r['word'] is not None]
        self.assertEqual([r['row'] for r in result[:-1]], expected)
        self.assertEqual(result[-1]['skipped_groups'], 1)
        self.assertEqual(result[-1]['pages_read'], 5)
        ops = [{'op': 'count'}, {'op': 'count', 'column': 'n'}, {'op': 'sum', 'column': 'n'}]
        numbers = [r['n'] for r in all_rows if r['n'] is not None]
        self.assertEqual(list(self.store.scan({'aggregate': ops}))[0]['aggregate'],
                         [len(all_rows), len(numbers), sum(numbers)])
        missing = [{'column': 'key', 'op': 'range', 'min': -2, 'max': -1}]
        self.assertEqual(list(self.store.scan({'aggregate': ops, 'where': missing}))[0]['aggregate'], [0, 0, None])
        self.assertEqual(list(self.store.scan({'aggregate': ops, 'where': [
            {'column': 'n', 'op': 'is_null'}]}))[0]['aggregate'], [512, 0, None])

    def test_invalid_input_and_budget_do_not_publish(self):
        row = rows(0, 1)[0]
        for invalid in [[], [dict(row, key=True)], [dict(row, key=1 << 63)], [dict(row, word='\ud800')],
                        [dict(row, word='é' * 2049)], [dict(row, extra=1)], [dict(row, key=None)],
                        [dict(row, unique='x' * 4096)] * 520, [row] * 4097]:
            with self.assertRaises(StoreError):
                self.store.append(invalid)
        for content in [b'{"key":1,"key":2}', b'{"word":"\xff"}', b' ' * ((2 << 20) + 1)]:
            batch = self.root / 'batch'
            batch.write_bytes(content)
            with self.assertRaises(ValueError):
                read_batch(batch)
        for query in [{}, {'project': ['missing']}, {'project': ['key'], 'aggregate': []},
                      {'project': ['key'], 'where': [{'op': 'range', 'column': 'key', 'min': True, 'max': 1}]}]:
            with self.assertRaises(StoreError):
                list(self.store.scan(query))
        self.assertEqual(self.store.append([row])['generation'], 1)
        with patch('columnar_scan_store.BUDGET', sum(p.stat().st_size for p in self.store.directory.iterdir())):
            with self.assertRaisesRegex(StoreError, 'budget'):
                self.store.append([row])
            self.check_rows(list(self.store.scan(QUERY)), [row], 1)

    def test_lock_timeout(self):
        with self.store._lock(fcntl.LOCK_EX):
            with self.assertRaisesRegex(StoreError, 'deadline'):
                list(Store(self.store.directory, lock_timeout=0.02).scan(QUERY))

    def test_concurrent_snapshot(self):
        directory = self.store.directory
        first, second = rows(0, 12), rows(1000, 17)
        self.store.append(first)
        deadline = time.monotonic() + 20
        with Child(read_worker, directory, True) as left, Child(read_worker, directory, True) as right:
            for child in (left, right):
                self.assertEqual(child.receive('capture', deadline), 'snapshot')
            with Child(write_worker, directory, second, None) as writer:
                self.assertEqual(writer.receive('append', deadline)['generation'], 2)
                self.assertEqual(writer.wait(deadline)[0], 0)
            with Child(read_worker, directory, False) as reader:
                self.check_rows(reader.receive('new snapshot', deadline), first + second, 2)
                self.assertEqual(reader.wait(deadline)[0], 0)
            for child in (left, right):
                child.send('go')
                self.check_rows(child.receive('old snapshot', deadline), first, 1)
                self.assertEqual(child.wait(deadline)[0], 0)

    def test_sigkill_publication_boundaries(self):
        for phase, visible in [('before_replace', False), ('after_sync', True)]:
            with self.subTest(phase=phase):
                directory = self.root / phase
                store = Store(directory)
                store.init(SCHEMA)
                first, second = rows(0, 12), rows(500, 17)
                original = directory / group_file(store.append(first)['group'])
                original_data = original.read_bytes()
                deadline = time.monotonic() + 20
                with Child(write_worker, directory, second, phase) as writer:
                    self.assertEqual(writer.receive(phase, deadline), phase)
                    self.assertEqual(writer.kill()[0], -signal.SIGKILL)
                catalog = (directory / 'catalog.csc').read_bytes()
                for repeat in range(2):
                    with Child(recover_worker, directory) as recovery:
                        result = recovery.receive('restart recovery', deadline)
                        self.assertEqual(result['generation'], 1 + visible)
                        self.assertEqual(len(result['removed']), 2 if not visible and repeat == 0 else 0)
                        self.assertEqual(recovery.wait(deadline)[0], 0)
                    with Child(read_worker, directory, False) as reader:
                        self.check_rows(reader.receive('restart scan', deadline), first + (second if visible else []), 1 + visible)
                        self.assertEqual(reader.wait(deadline)[0], 0)
                    self.assertEqual(len(list(directory.glob('*.csg'))), 1 + visible)
                    self.assertEqual(original.read_bytes(), original_data)
                    self.assertEqual((directory / 'catalog.csc').read_bytes(), catalog)

    def test_corruption_retains_evidence(self):
        for damage in ('page', 'footer', 'catalog', 'missing'):
            with self.subTest(damage=damage):
                directory = self.root / damage
                store = Store(directory)
                store.init(SCHEMA)
                file = directory / group_file(store.append(rows(0, 513))['group'])
                unknown = directory / 'unknown'
                unknown.touch()
                orphan = directory / ('.group-' + 'a' * 32 + '.pending')
                orphan.touch()
                if damage == 'missing':
                    file.unlink()
                else:
                    target = directory / 'catalog.csc' if damage == 'catalog' else file
                    offset = 8 if damage == 'page' else target.stat().st_size - TAIL.size - 1
                    with target.open('r+b') as handle:
                        handle.seek(offset)
                        byte, = handle.read(1)
                        handle.seek(offset)
                        handle.write(bytes([byte ^ 1]))
                with self.assertRaises(StoreError):
                    store.recover()
                self.assertTrue(orphan.exists() and unknown.exists())
                if damage == 'page':
                    self.assertEqual(list(store.scan({'aggregate': [{'op': 'count'}]}))[-1]['aggregate'], [513])
                query = self.root / 'query.json'
                query.write_text(json.dumps(QUERY))
                deadline = time.monotonic() + 10
                with Child(cli_worker, directory, query) as scanner:
                    code, output, error = scanner.receive('corrupt CLI scan', deadline)
                    self.assertEqual(scanner.wait(deadline)[0], 0)
                self.assertEqual(code, 1, error)
                self.assertFalse(any(json.loads(line).get('ok') for line in output.splitlines()))
