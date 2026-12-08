import contextlib
import io
import json
import signal
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from columnar_scan_store.__main__ import main
from columnar_scan_store import Store, StoreError, group_file
from columnar_scan_store.format import FILE

from tools.import_fixture import (SCHEMA, build_group_bytes, build_stream,
                                   end_marker, group_id, illegal_page_group,
                                   scenario_group_bytes, stats_mismatch_group)
from tools.generate import batch
from tools.processes import Child, barrier

IMPORT_SCHEMA = [
    {'name': 'key', 'type': 'int', 'nullable': False},
    {'name': 'n', 'type': 'int', 'nullable': True},
    {'name': 'word', 'type': 'text', 'nullable': True},
    {'name': 'unique', 'type': 'text', 'nullable': False},
]
QUERY = {'project': ['key', 'n', 'word', 'unique']}


def make_rows(base, size):
    return [dict(key=base + i,
                 n=None if i < 256 else (-(1 << 63), (1 << 63) - 1)[i % 2],
                 word=(None, '', '重复', '重复')[i % 4],
                 unique=f'{base}:{i}') for i in range(size)]


class ChunkedStream:
    """Byte stream that only ever returns a few bytes per read."""

    def __init__(self, data, chunks=(1, 3, 7, 13)):
        self.data = data
        self.pos = 0
        self.chunks = chunks
        self.turn = 0

    def read(self, size=-1):
        if size is None or size < 0:
            size = len(self.data) - self.pos
        limit = self.chunks[self.turn % len(self.chunks)]
        self.turn += 1
        size = min(size, limit, len(self.data) - self.pos)
        out = self.data[self.pos:self.pos + size]
        self.pos += len(out)
        return out


def import_worker(peer, directory, payload, pause_after=None):
    state = {'records': 0}

    def hook(phase):
        if phase == 'import_record' and pause_after is not None:
            state['records'] += 1
            if state['records'] == pause_after:
                barrier(peer, 'import_paused')

    store = Store(directory, _test_hook=hook)
    peer.send(store.import_stream(io.BytesIO(payload)))


def recover_worker(peer, directory):
    peer.send(Store(directory).recover())


def append_worker(peer, directory, rows):
    peer.send(Store(directory).append(rows))


def snapshot_reader(peer, directory, query, pause=False):
    hook = (lambda phase: barrier(peer, phase)) if pause else None
    store = Store(directory, _test_hook=hook)
    peer.send(list(store.scan(query)))


def import_kill_worker(peer, directory, payload, stop_phase):
    def hook(phase):
        if phase == stop_phase:
            barrier(peer, phase)

    peer.send(Store(directory, _test_hook=hook).import_stream(io.BytesIO(payload)))


class ImportTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.table = self.root / 'table'
        self.store = Store(self.table)
        self.store.init(IMPORT_SCHEMA)
        self.deadline = time.monotonic() + 30

    def check_order(self, expected, generation):
        stream = list(self.store.scan(QUERY))
        self.assertEqual([item['row'] for item in stream[:-1]],
                         [[row[name] for name in QUERY['project']] for row in expected])
        self.assertEqual(stream[-1]['generation'], generation)
        self.assertEqual(stream[-1]['matched_rows'], len(expected))
        self.assertTrue(stream[-1]['ok'])

    def test_chunked_framed_import_preserves_values_and_encodings(self):
        groups = [
            build_group_bytes(IMPORT_SCHEMA, make_rows(0, 513), group_id(0),
                               force={('key', 0): 'raw'}),
            build_group_bytes(IMPORT_SCHEMA, make_rows(1000, 257), group_id(1)),
            build_group_bytes(IMPORT_SCHEMA, make_rows(5000, 1024), group_id(2),
                              force={('word', 0): 'raw'}),
        ]
        payload = build_stream(groups)
        for label, stream in [('buffered', io.BytesIO(payload)),
                              ('chunked', ChunkedStream(payload))]:
            if label == 'chunked':
                directory = self.root / 'chunked'
                Store(directory).init(IMPORT_SCHEMA)
                result = Store(directory).import_stream(stream)
                store = Store(directory)
            else:
                result = self.store.import_stream(stream)
                store = self.store
            self.assertEqual(result['groups'], 3)
            self.assertEqual(result['rows'], 513 + 257 + 1024)
            expected = make_rows(0, 513) + make_rows(1000, 257) + make_rows(5000, 1024)
            stream_rows = list(store.scan(QUERY))
            self.assertEqual([item['row'] for item in stream_rows[:-1]],
                             [[row[name] for name in QUERY['project']] for row in expected],
                             label)
            self.assertEqual(stream_rows[-1]['generation'], 3, label)
        # The forced raw key page on group 0 must be recorded as raw in the footer.
        schema, refs, _ = self.store._read_catalog()
        with self.store._group(schema, refs[0]) as (_file, columns, _meta):
            key_pages = columns[0][1]
            self.assertEqual(key_pages[0][4], 'raw')
            self.assertEqual(key_pages[1][4], 'delta')
        # Projection / integer range / null predicate / aggregates all agree.
        where = [{'column': 'key', 'op': 'range', 'min': 255, 'max': 256},
                 {'column': 'word', 'op': 'is_not_null'}]
        found = list(self.store.scan({'project': ['key'], 'where': where}))[:-1]
        expected_hits = [[r['key']] for r in make_rows(0, 513)
                         if 255 <= r['key'] <= 256 and r['word'] is not None]
        self.assertEqual([item['row'] for item in found], expected_hits)
        agg = list(self.store.scan({'aggregate': [{'op': 'count'},
                                                   {'op': 'count', 'column': 'n'},
                                                   {'op': 'sum', 'column': 'n'}]}))[0]
        numbers = [r['n'] for r in make_rows(0, 513) + make_rows(1000, 257)
                   + make_rows(5000, 1024) if r['n'] is not None]
        self.assertEqual(agg['aggregate'], [1794, len(numbers), sum(numbers)])
        self.assertEqual(self.store.recover()['removed'], [])

    def test_seed_64109_twenty_four_groups_with_raw_key_window(self):
        scenario_dir = self.root / 'scenario'
        scenario_store = Store(scenario_dir)
        scenario_store.init(SCHEMA)
        groups = scenario_group_bytes()
        self.assertEqual(len(groups), 24)
        self.assertEqual(sum(map(len, groups)), 2241033)
        result = scenario_store.import_stream(io.BytesIO(build_stream(groups)))
        self.assertEqual((result['generation'], result['groups'], result['rows']),
                         (24, 24, 24576))
        expected = [row for g in range(24) for row in batch(g)]
        keys = []
        done = None
        for item in scenario_store.scan({'project': ['key']}):
            if 'row' in item:
                keys.append(item['row'][0])
            else:
                done = item
        self.assertEqual(keys, [g * 1024 + i for g in range(24) for i in range(1024)])
        self.assertEqual(done['matched_rows'], 24576)
        self.assertEqual(done['generation'], 24)
        schema, refs, _ = scenario_store._read_catalog()
        with scenario_store._group(schema, refs[0]) as (_file, columns, _meta):
            self.assertEqual(columns[0][1][0][4], 'raw')
            self.assertEqual(columns[0][1][1][4], 'delta')
        range_result = list(scenario_store.scan(
            {'aggregate': [{'op': 'count'}, {'op': 'sum', 'column': 'key'}],
             'where': [{'column': 'key', 'op': 'range', 'min': 0, 'max': 24575}]}))[0]
        self.assertEqual(range_result['aggregate'], [24576, sum(range(24576))])
        null_result = list(scenario_store.scan(
            {'aggregate': [{'op': 'count'}],
             'where': [{'column': 'i1', 'op': 'is_null'}]}))[0]
        expected_nulls = sum(1 for g in range(24) for row in batch(g) if row['i1'] is None)
        self.assertEqual(null_result['aggregate'], [expected_nulls])
        self.assertEqual(scenario_store.recover()['groups'], 24)

    def test_rejection_matrix_is_explicit_and_atomic(self):
        anchor = make_rows(0, 2)
        self.store.append(anchor)
        good_a = build_group_bytes(IMPORT_SCHEMA, make_rows(10, 20), group_id(11))
        good_b = build_group_bytes(IMPORT_SCHEMA, make_rows(20, 20), group_id(12))
        other_schema = [{'name': 'key', 'type': 'int', 'nullable': False},
                        {'name': 'extra', 'type': 'text', 'nullable': True}]
        mismatched = build_group_bytes(other_schema,
                                       [{'key': i, 'extra': f'x{i}'} for i in range(10)],
                                       group_id(13))
        illegal = illegal_page_group(
            build_group_bytes(IMPORT_SCHEMA, make_rows(30, 300), group_id(14)))
        bad_stats = stats_mismatch_group(
            build_group_bytes(IMPORT_SCHEMA, make_rows(40, 300), group_id(15)))
        corrupted_footer = bytearray(good_a)
        corrupted_footer[-1] ^= 0xFF
        corrupted_page = bytearray(good_a)
        corrupted_page[len(b'CSGROUP\x01')] ^= 0xFF

        cases = {
            'length over limit': struct.pack('<I', FILE + 1),
            'truncated length prefix': b'\x01\x00',
            'truncated group': struct.pack('<I', 50000) + good_a[:100],
            'missing end marker': build_stream([good_a, good_b], with_end=False),
            'data after end marker': end_marker() + b'\x00',
            'empty batch': end_marker(),
            'schema mismatch': build_stream([mismatched]),
            'illegal page encoding': build_stream([illegal]),
            'statistics mismatch': build_stream([bad_stats]),
            'footer checksum': build_stream([bytes(corrupted_footer)]),
            'page checksum': build_stream([bytes(corrupted_page)]),
            'valid prefix then bad last group': build_stream([good_a, good_b, bad_stats]),
        }
        for name, payload in cases.items():
            with self.subTest(name=name):
                with self.assertRaises((StoreError, ValueError)):
                    self.store.import_stream(io.BytesIO(payload))
                # Nothing from any rejected stream is visible: only the anchor.
                self.check_order(anchor, 1)
        # A later complete import on the same table still succeeds.
        recovery_groups = [
            build_group_bytes(IMPORT_SCHEMA, make_rows(900, 50), group_id(90)),
            build_group_bytes(IMPORT_SCHEMA, make_rows(950, 50), group_id(91)),
        ]
        result = self.store.import_stream(io.BytesIO(build_stream(recovery_groups)))
        self.assertEqual(result['generation'], 3)
        self.check_order(anchor + make_rows(900, 50) + make_rows(950, 50), 3)

    def test_group_count_and_budget_caps_still_apply(self):
        with patch('columnar_scan_store.GROUPS', 4):
            directory = self.root / 'caps'
            store = Store(directory)
            store.init(IMPORT_SCHEMA)
            for i in range(3):
                store.append(make_rows(i * 10, 1))
            groups = [build_group_bytes(IMPORT_SCHEMA, make_rows(100 + i, 1), group_id(20 + i))
                      for i in range(2)]
            with self.assertRaisesRegex(StoreError, 'row group limit'):
                store.import_stream(io.BytesIO(build_stream(groups)))
            self.assertEqual(store._read_catalog()[1].__len__(), 3)
        managed = sum(p.lstat().st_size for p in self.store._managed())
        with patch('columnar_scan_store.BUDGET', managed + 64):
            group = build_group_bytes(IMPORT_SCHEMA, make_rows(0, 100), group_id(31))
            with self.assertRaisesRegex(StoreError, 'budget'):
                self.store.import_stream(io.BytesIO(build_stream([group])))

    def test_cli_import_reads_stdin_and_reports_errors(self):
        groups = [build_group_bytes(IMPORT_SCHEMA, make_rows(0, 64), group_id(40))]
        payload = build_stream(groups)
        out = io.BytesIO()
        stdout = io.TextIOWrapper(out, encoding='utf-8')
        stderr = io.StringIO()
        fake_stdin = type('FakeStdin', (), {'buffer': io.BytesIO(payload)})()
        argv = ['columnar_scan_store', '--dir', str(self.table), 'import']
        with patch.object(sys, 'argv', argv), patch.object(sys, 'stdin', fake_stdin), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = main()
        self.assertEqual(code, 0, stderr.getvalue())
        record = json.loads(out.getvalue().decode('utf-8').splitlines()[-1])
        self.assertEqual(record['ok'], True)
        self.assertEqual(record['groups'], 1)
        self.assertEqual(record['rows'], 64)

        bad_stdin = type('FakeStdin', (), {'buffer': io.BytesIO(end_marker())})()
        out2 = io.BytesIO()
        stdout2 = io.TextIOWrapper(out2, encoding='utf-8')
        stderr2 = io.StringIO()
        with patch.object(sys, 'argv', argv), patch.object(sys, 'stdin', bad_stdin), \
                contextlib.redirect_stdout(stdout2), contextlib.redirect_stderr(stderr2):
            code = main()
        self.assertEqual(code, 1)
        self.assertIn('empty import batch', stderr2.getvalue())
        self.assertFalse(out2.getvalue().strip())

    def test_paused_import_allows_recover_append_and_old_snapshot(self):
        directory = self.root / 'concurrent'
        store = Store(directory)
        store.init(IMPORT_SCHEMA)
        first = make_rows(0, 12)
        store.append(first)
        second = make_rows(1000, 17)
        import_groups = [build_group_bytes(IMPORT_SCHEMA, make_rows(2000 + i * 100, 30),
                                           group_id(50 + i)) for i in range(4)]
        payload = build_stream(import_groups)
        with Child(import_worker, directory, payload, 2) as importer, \
                Child(snapshot_reader, directory, QUERY, True) as old_reader:
            self.assertEqual(importer.receive('import paused after 2 records', self.deadline),
                             'import_paused')
            self.assertEqual(old_reader.receive('old snapshot capture', self.deadline),
                             'snapshot')
            with Child(recover_worker, directory) as recovery:
                result = recovery.receive('pause recover', self.deadline)
                self.assertEqual(result['generation'], 1)
                self.assertEqual(result['removed'], [])
                self.assertEqual(recovery.wait(self.deadline)[0], 0)
            with Child(append_worker, directory, second) as writer:
                commit = writer.receive('pause append', self.deadline)
                self.assertEqual(commit['generation'], 2)
                self.assertEqual(writer.wait(self.deadline)[0], 0)
            with Child(snapshot_reader, directory, QUERY) as new_reader:
                new_stream = new_reader.receive('pause new scan', self.deadline)
                self.assertEqual([item['row'] for item in new_stream[:-1]],
                                 [[row[name] for name in QUERY['project']]
                                  for row in first + second])
                self.assertEqual(new_stream[-1]['generation'], 2)
                self.assertEqual(new_reader.wait(self.deadline)[0], 0)
            importer.send('go')
            result = importer.receive('import commit', self.deadline)
            self.assertEqual((result['generation'], result['groups']), (6, 4))
            self.assertEqual(importer.wait(self.deadline)[0], 0)
            old_reader.send('go')
            old_stream = old_reader.receive('old snapshot after commit', self.deadline)
            self.assertEqual([item['row'] for item in old_stream[:-1]],
                             [[row[name] for name in QUERY['project']] for row in first])
            self.assertEqual(old_stream[-1]['generation'], 1)
            self.assertEqual(old_reader.wait(self.deadline)[0], 0)
        final = list(Store(directory).scan(QUERY))
        expected = first + second + [row for i in range(4) for row in make_rows(2000 + i * 100, 30)]
        self.assertEqual([item['row'] for item in final[:-1]],
                         [[row[name] for name in QUERY['project']] for row in expected])
        self.assertEqual(final[-1]['generation'], 6)
        self.assertEqual(Store(directory).recover()['removed'], [])

    def test_import_sigkill_publication_boundaries(self):
        for phase, visible in [('before_replace', False), ('after_sync', True)]:
            with self.subTest(phase=phase):
                directory = self.root / f'kill-{phase}'
                store = Store(directory)
                store.init(IMPORT_SCHEMA)
                first = make_rows(0, 12)
                original = directory / group_file(store.append(first)['group'])
                original_data = original.read_bytes()
                groups = [build_group_bytes(IMPORT_SCHEMA, make_rows(3000 + i * 50, 25),
                                             group_id(70 + i)) for i in range(3)]
                payload = build_stream(groups)
                with Child(import_kill_worker, directory, payload, phase) as importer:
                    self.assertEqual(importer.receive(phase, self.deadline), phase)
                    self.assertEqual(importer.kill()[0], -signal.SIGKILL)
                catalog_before_recover = (directory / 'catalog.csc').read_bytes()
                with Child(recover_worker, directory) as recovery:
                    result = recovery.receive('post-kill recover', self.deadline)
                    self.assertEqual(result['generation'], 1 + 3 * visible)
                    if not visible:
                        self.assertEqual(set(result['removed']),
                                       {'.catalog.pending',
                                        group_file(group_id(70)),
                                        group_file(group_id(71)),
                                        group_file(group_id(72))})
                    else:
                        self.assertEqual(result['removed'], [])
                    self.assertEqual(recovery.wait(self.deadline)[0], 0)
                with Child(snapshot_reader, directory, QUERY) as reader:
                    stream = reader.receive('post-kill scan', self.deadline)
                    expected = first + ([] if not visible else
                                         [row for i in range(3)
                                          for row in make_rows(3000 + i * 50, 25)])
                    self.assertEqual([item['row'] for item in stream[:-1]],
                                     [[row[name] for name in QUERY['project']] for row in expected])
                    self.assertEqual(stream[-1]['generation'], 1 + 3 * visible)
                    self.assertEqual(reader.wait(self.deadline)[0], 0)
                self.assertEqual(original.read_bytes(), original_data)
                if visible:
                    self.assertEqual((directory / 'catalog.csc').read_bytes(),
                                     catalog_before_recover)
                    for i in range(3):
                        self.assertTrue((directory / group_file(group_id(70 + i))).exists())
                else:
                    self.assertEqual((directory / 'catalog.csc').read_bytes(),
                                     catalog_before_recover)
                    # Re-importing the same input after recovery succeeds.
                    retry = Store(directory).import_stream(io.BytesIO(payload))
                    self.assertEqual((retry['generation'], retry['groups']), (4, 3))
                    final = list(Store(directory).scan(QUERY))
                    expected = first + [row for i in range(3)
                                        for row in make_rows(3000 + i * 50, 25)]
                    self.assertEqual([item['row'] for item in final[:-1]],
                                     [[row[name] for name in QUERY['project']] for row in expected])
                    self.assertEqual(Store(directory).recover()['removed'], [])


if __name__ == '__main__':
    unittest.main()
