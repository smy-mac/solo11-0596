"""Regression tests for the streaming low-memory scan/recover path.

The heavyweight same-environment frozen-vs-changed tracemalloc comparison lives
in ``tools/memory_regression.py`` (run it directly).  This module keeps the
offline ``unittest`` suite fast while covering the same guarantees at the
component level: cursor/decode equivalence, the exact 64109 workload, bounded
tracemalloc peaks, iterator-close resource release, bad-page rejection before
the first row, evidence retention, and recovery continuation to generation 3.
"""
import os
import shutil
import tempfile
import tracemalloc
import unittest
from pathlib import Path

from columnar_scan_store import Store, StoreError
from columnar_scan_store.format import PageCursor, decode, encode, stat

from tools import memworkload as mw
from tools.memory_regression import (RESIDUE_NAME, corrupt_bad_utf8,
                                     corrupt_dict_index, corrupt_stats,
                                     dir_hashes, inject_residue)

COLUMNS = mw.COLUMNS
Q_ALL = {'project': COLUMNS}


def table_fds(table):
    root = str(Path(table).resolve())
    found = []
    for fd_name in os.listdir('/proc/self/fd'):
        try:
            target = os.readlink(f'/proc/self/fd/{fd_name}')
        except OSError:
            continue
        if target.startswith(root):
            found.append(target)
    return found


def scan_collect(table, query):
    """Consume a scan; return (rows, terminal, error)."""
    gen = Store(table).scan(query)
    rows = []
    terminal = None
    error = None
    try:
        while True:
            item = next(gen)
            if 'row' in item:
                rows.append(item['row'])
            else:
                terminal = item
                break
    except BaseException as exc:  # noqa: BLE001 - tests assert on the type
        error = exc
    finally:
        gen.close()
    return rows, terminal, error


class PageCursorEquivalenceTest(unittest.TestCase):
    def _check(self, values, kind, col):
        encoding, payload = encode(values, kind)
        cursor = PageCursor(payload, encoding, len(values), col)
        self.assertEqual(cursor.all_values(), decode(payload, encoding, len(values), col))
        self.assertEqual(cursor.statistics(), stat(values))

    def test_text_encodings_match_decode(self):
        col = {'name': 't', 'type': 'text', 'nullable': True}
        long_value = ('0123456789abcdef' + 'a' * 880 + '😀')
        self._check([long_value * 3, None, '短文本', '重复', '重复', None], 'text', col)
        unique = [f'{i:016x}' + 'b' * 880 + '😀' for i in range(256)]
        unique[10] = None
        self._check(unique, 'text', col)
        self._check([None] * 256, 'text', col)
        self._check(['', '', 'a', 'a', None, 'x'], 'text', col)

    def test_int_encodings_match_decode(self):
        col = {'name': 'k', 'type': 'int', 'nullable': True}
        self._check(list(range(300)), 'int', col)
        self._check([-(1 << 63), None, (1 << 63) - 1, 0, 1], 'int', col)
        self._check([None] * 100, 'int', col)

    def test_corrupt_page_raises_during_cursor_construction(self):
        col = {'name': 't', 'type': 'text', 'nullable': True}
        values = [f'{i:016x}' + 'a' * 880 + '😀' for i in range(64)]
        encoding, payload = encode(values, 'text')
        damaged = bytearray(payload)
        damaged[-1] = 0xff  # last UTF-8 byte of the final emoji
        with self.assertRaises(ValueError):
            PageCursor(bytes(damaged), encoding, len(values), col)

        dict_values = ['same-long-value-' + 'z' * 40] * 10 + [f'other-{i}' for i in range(20)]
        encoding, payload = encode(dict_values, 'text')
        if encoding != 'dict':
            self.skipTest('fixture did not select dict encoding')
        damaged = bytearray(payload)
        damaged[-1] = 255  # index out of range
        with self.assertRaises(StoreError):
            PageCursor(bytes(damaged), encoding, len(dict_values), col)


class SpecWorkloadStreamingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='csc-test-spec-')
        cls.root = Path(cls.temp.name)
        cls.table = cls.root / 'table'
        cls.b1, cls.b2 = mw.generate_batches()
        cls.store = Store(cls.table)
        cls.store.init(mw.SCHEMA)
        cls.store.append(cls.b1)
        cls.store.append(cls.b2)
        cls.expected = [[row[name] for name in COLUMNS] for row in cls.b1 + cls.b2]
        cls.expect = mw.null_expectations(cls.b1, cls.b2)
        schema, refs, _ = cls.store._read_catalog()
        cls.group_ids = [ref[0] for ref in refs]

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_full_projection_values_order_and_generation(self):
        rows, terminal, error = scan_collect(self.table, Q_ALL)
        self.assertIsNone(error, error)
        self.assertEqual(rows, self.expected)
        self.assertEqual(terminal['generation'], 2)
        self.assertEqual(terminal['matched_rows'], 2048)
        self.assertEqual((terminal['pages_read'], terminal['page_bytes']), (64, 3404489))

    def test_null_predicate_projections_and_counts(self):
        rows, terminal, error = scan_collect(
            self.table, {'project': ['t0', 't7'],
                         'where': [{'column': 't7', 'op': 'is_null'}]})
        self.assertIsNone(error)
        self.assertEqual(rows, self.expect['t7_is_null_projection'])
        self.assertEqual(terminal['matched_rows'], 1800)

        rows, _, error = scan_collect(
            self.table, {'project': ['t7'],
                         'where': [{'column': 't7', 'op': 'is_not_null'}]})
        self.assertIsNone(error)
        self.assertEqual(rows, self.expect['t7_is_not_null_projection'])

        rows, terminal, error = scan_collect(
            self.table, {'aggregate': [{'op': 'count'}],
                         'where': [{'column': 't0', 'op': 'is_null'}]})
        self.assertIsNone(error)
        self.assertEqual(terminal['aggregate'], [9])

        rows, terminal, error = scan_collect(
            self.table, {'aggregate': [{'op': 'count', 'column': 't0'}],
                         'where': [{'column': 't0', 'op': 'is_not_null'}]})
        self.assertIsNone(error)
        self.assertEqual(terminal['aggregate'], [2039])

    def test_tracemalloc_peaks_are_bounded(self):
        # Scan window mirrors the measurement protocol: start tracemalloc before
        # first consumption, verify each row against pre-prepared expectations
        # and release it immediately; stop at the terminal record.
        tracemalloc.start(25)
        count = 0
        terminal = None
        scan_error = None
        try:
            gen = Store(self.table).scan(Q_ALL)
            try:
                while True:
                    item = next(gen)
                    if 'row' in item:
                        self.assertEqual(item['row'], self.expected[count])
                        count += 1
                        del item
                    else:
                        terminal = item
                        _, scan_peak = tracemalloc.get_traced_memory()
                        break
            except BaseException as exc:  # noqa: BLE001
                scan_error = exc
            finally:
                gen.close()
        finally:
            tracemalloc.stop()
        self.assertIsNone(scan_error, scan_error)
        self.assertEqual(count, 2048)
        self.assertEqual(terminal['generation'], 2)
        # The streaming reader stays far below the baseline ~8.7 MiB peak.
        self.assertLess(scan_peak, 5_000_000, f'scan peak {scan_peak}')

        tracemalloc.start(25)
        try:
            result = Store(self.table).recover()
            _, recover_peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(result['generation'], 2)
        self.assertEqual(result['removed'], [])
        self.assertLess(recover_peak, 3_500_000, f'recover peak {recover_peak}')

    def test_close_iterator_releases_files(self):
        gen = Store(self.table).scan(Q_ALL)
        for _ in range(3):
            item = next(gen)
            self.assertIn('row', item)
        gen.close()
        self.assertEqual(table_fds(self.table), [])

    def _corrupt_copy(self, name, corruptor):
        copy = self.root / f'corrupt-{name}'
        if copy.exists():
            shutil.rmtree(copy)
        shutil.copytree(self.table, copy)
        inject_residue(copy)
        corruptor(copy, self.group_ids[0])
        return copy

    def test_page_corruption_fails_before_first_row_and_recover_rejects(self):
        for name, corruptor, marker in (
                ('utf8', corrupt_bad_utf8, "'utf-8' codec"),
                ('dict', corrupt_dict_index, 'invalid dictionary index')):
            with self.subTest(name=name):
                copy = self._corrupt_copy(name, corruptor)
                before = dir_hashes(copy)
                rows, _, error = scan_collect(copy, Q_ALL)
                self.assertEqual(rows, [], 'no row may be delivered before the error')
                self.assertIsInstance(error, StoreError)
                self.assertIn(marker, str(error))
                with self.assertRaises(StoreError):
                    Store(copy).recover()
                self.assertTrue((copy / RESIDUE_NAME).exists())
                self.assertEqual(dir_hashes(copy), before, 'failed recover modified evidence')

    def test_stats_mismatch_rejected_then_repair_and_continue(self):
        copy = self._corrupt_copy('stats', corrupt_stats)
        before = dir_hashes(copy)
        with self.assertRaisesRegex(StoreError, 'statistics mismatch'):
            Store(copy).recover()
        self.assertTrue((copy / RESIDUE_NAME).exists())
        self.assertEqual(dir_hashes(copy), before)

        # Restore the damaged referenced group to its original bytes.
        shutil.copyfile(self.table / f'group-{self.group_ids[0]}.csg',
                        copy / f'group-{self.group_ids[0]}.csg')
        result = Store(copy).recover()
        self.assertIn(RESIDUE_NAME, result['removed'])
        self.assertFalse((copy / RESIDUE_NAME).exists())

        append_result = Store(copy).append([self.b1[0]])
        self.assertEqual(append_result['generation'], 3)
        expected_final = self.expected + [[row[name] for name in COLUMNS] for row in [self.b1[0]]]
        rows, terminal, error = scan_collect(copy, Q_ALL)
        self.assertIsNone(error, error)
        self.assertEqual(rows, expected_final)
        self.assertEqual(len(rows), 2049)
        self.assertEqual(terminal['generation'], 3)
        self.assertEqual(len(list(copy.glob('group-*.csg'))), 3)


if __name__ == '__main__':
    unittest.main()
