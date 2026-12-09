"""Offline regression for the telemetry workload upgrade.

Covers, all in one suite:
  * the exact 24-batch load reproduces the frozen 234917-byte directory;
  * upgraded rounds stay under 110000 logical bytes and the batch-2
    reading-only interval query stays under 4000 column-page bytes;
  * full two-column restore (24576 rows, generation 24), batch-2 value
    restoration and the reading-non-null filter/count/sum;
  * checksum-valid but byte-illegal pages (truncation, extra bytes,
    over-claim) error in scan and CLI without rows or success records;
  * recover rejects bad pages and statistic mismatches, retains evidence on
    failure and cleans the pending residue after healthy bytes are restored;
  * generation-1 scan snapshot isolation across the batch-2 append;
  * SIGKILL at both publication boundaries, recovery, retry and the final
    3072-row generation-3 reopen read.
"""
import json
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from columnar_scan_store import StoreError
from columnar_scan_store.format import decode, encode

from tools import telemetry as T
from tools import telemetry_mutations as M
from tools import telemetry_scenarios as S

ROOT = Path(__file__).resolve().parents[1]


class TelemetryUpgradeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='telemetry-unittest-')
        cls.work = Path(cls.temp.name)
        cls.workload = T.build_workload()
        assert T.batch2_aggregate(cls.workload) == (
            T.BATCH2_NONNULL_ROWS, T.BATCH2_NONNULL_ROWS, T.BATCH2_SUM)

        cls.frozen_dir = cls.work / 'frozen-control'
        T.build_round(cls.frozen_dir, cls.workload, version='frozen')
        cls.frozen_total, cls.frozen_parts = T.logical_bytes(cls.frozen_dir)

        cls.up_dir = cls.work / 'upgraded-master'
        _pkg, cls.up_store, _evidence = T.build_round(cls.up_dir, cls.workload, version='upgraded')
        cls.up_total, cls.up_parts = T.logical_bytes(cls.up_dir)
        cls.css = T.modified_store()

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    # -- workload and budgets -------------------------------------------------

    def test_01_workload_recipe_matches_frozen_baseline_bytes(self):
        self.assertEqual(self.frozen_total, T.FROZEN_BASELINE_BYTES,
                         'the single-RNG recipe must reproduce 234917 bytes')
        frozen = T.frozen_store()
        rows, done = T.collect(frozen.Store(self.frozen_dir), T.batch2_reading_query())
        self.assertEqual(len(rows), 1024)
        self.assertEqual(done['page_bytes'], 9244)
        self.assertEqual(rows, [[v] for v in T.batch2_readings(self.workload)])

    def test_02_upgrade_byte_budget(self):
        self.assertLessEqual(self.up_total, T.BYTE_BUDGET_LIMIT,
                             f'upgraded table {self.up_total} > {T.BYTE_BUDGET_LIMIT}')
        # The frozen batch-1 group is a v1 file and remains referenced.
        schema, refs, _ = self.up_store._read_catalog()
        self.assertEqual(len(refs), 24)
        first_group = self.up_dir / f'group-{refs[0][0]}.csg'
        self.assertTrue(first_group.exists())
        with self.up_store._group(schema, refs[0]) as (_f, cols, _m):
            self.assertEqual(cols[0][1][0][4], 'delta')  # frozen writer codec
            self.assertEqual(cols[1][1][0][4], 'raw')

    def test_03_full_restore_generation_24(self):
        store = self.css.Store(self.up_dir)  # reopen
        rows, done = T.collect(store, T.full_projection_query())
        expected = [[r['seq'], r['reading']] for r in T.expected_all_rows(self.workload)]
        self.assertEqual(rows, expected)
        self.assertTrue(done['ok'])
        self.assertEqual(done['generation'], 24)
        self.assertEqual(done['matched_rows'], 24576)

    def test_04_batch2_reading_projection_page_budget(self):
        store = self.css.Store(self.up_dir)
        rows, done = T.collect(store, T.batch2_reading_query())
        self.assertEqual(rows, [[v] for v in T.batch2_readings(self.workload)])
        self.assertEqual(done['pages_read'], 8)
        self.assertLessEqual(done['page_bytes'], T.PAGE_READ_LIMIT,
                             f'page payload {done["page_bytes"]} > {T.PAGE_READ_LIMIT}')
        # Exact composition: 4 tiny seq pages + rle/pdict/rle/raw reading pages.
        schema, refs, _ = store._read_catalog()
        with store._group(schema, refs[1]) as (_f, cols, _m):
            seq_lengths = [p[3] for p in cols[0][1]]
            read_lengths = [p[3] for p in cols[1][1]]
            self.assertEqual(seq_lengths, [40, 40, 40, 40])
            self.assertEqual(sum(seq_lengths) + sum(read_lengths), done['page_bytes'])
            self.assertEqual(read_lengths, [84, 128, 84, 2008])

    def test_05_batch2_not_null_filter_and_aggregate(self):
        store = self.css.Store(self.up_dir)
        rows, done = T.collect(store, T.batch2_notnull_query())
        expected = [[r['seq'], r['reading']] for r in T.batch2_filtered(self.workload)]
        self.assertEqual(rows, expected)
        self.assertEqual(done['matched_rows'], 991)
        agg = list(store.scan(T.batch2_aggregate_query()))[0]['aggregate']
        self.assertEqual(agg, [991, 991, T.BATCH2_SUM])
        self.assertEqual(list(T.batch2_aggregate(self.workload)), agg)

    def test_06_healthy_recover_is_clean(self):
        result = self.css.Store(self.up_dir).recover()
        self.assertEqual(result['generation'], 24)
        self.assertEqual(result['groups'], 24)
        self.assertEqual(result['removed'], [])

    # -- bad pages and recovery evidence -------------------------------------

    def test_07_bad_page_matrix(self):
        checks = S.run_bad_page_matrix(self.work / 'matrix', self.workload, self.up_dir)
        failures = [c for c in checks if not c['passed']]
        for check in checks:
            with self.subTest(name=check['name']):
                self.assertTrue(check['passed'], check['detail'])
        self.assertEqual(failures, [])

    def test_08_stats_mismatch_and_restore_cleanup(self):
        checks = S.run_stats_mismatch_and_restore(self.work / 'recovery', self.workload, self.up_dir)
        for check in checks:
            with self.subTest(name=check['name']):
                self.assertTrue(check['passed'], check['detail'])

    # -- concurrency / crash boundaries --------------------------------------

    def test_09_snapshot_generation_isolation(self):
        checks = S.run_snapshot_isolation(self.work / 'snapshot', self.workload)
        for check in checks:
            with self.subTest(name=check['name']):
                self.assertTrue(check['passed'], check['detail'])

    def test_10_sigkill_publication_boundaries_with_telemetry(self):
        checks = S.run_kill_boundaries(self.work / 'kill', self.workload)
        for check in checks:
            with self.subTest(name=check['name']):
                self.assertTrue(check['passed'], check['detail'])

    # -- codec-level adversarial bounds ---------------------------------------

    def test_11_new_codec_roundtrips(self):
        rng_values = [None] + [-(1 << 63), (1 << 63) - 1, 3141592653589793, -2718281828459045]
        for values, kind in [
            (list(range(1024, 1280)), 'int'),                      # seq
            ([-7, 7, 3, -7, 3, 7] * 40 + [None] * 0, 'int'),      # pdict/rle
            ([-9223372036854775808, 9223372036854775807] * 128, 'int'),
        ]:
            encoding, payload = encode(values, kind)
            decoded = decode(payload, encoding, len(values), T.SCHEMA[1] if any(v is None for v in values)
                             else T.SCHEMA[0])
            self.assertEqual(decoded, values, (encoding, values[:8]))

    def test_12_malformed_new_codecs_are_bounded(self):
        col = T.SCHEMA[1]
        rows = 256
        # over-claim packed dictionary: nkeys=300 exceeds the 256 row page
        mask = bytearray(32)
        for i in range(248):
            mask[i // 8] |= 1 << (i % 8)
        malicious = bytes(mask) + struct.pack('<H', 300) + b'\x00' * (300 * 8) + b'\x00' * 279
        with self.assertRaises(StoreError):
            decode(malicious, 'pdict', rows, col)
        # rle run claiming 1000 values is rejected before expansion
        rle = bytes(mask) + struct.pack('<H', 1) + struct.pack('<q', 42) \
            + struct.pack('<H', 1) + struct.pack('<HH', 0, 1000)
        with self.assertRaises(StoreError):
            decode(rle, 'rle', rows, col)
        # truncated rle payload (run-heavy sequence chooses 'rle')
        run_heavy = [1] * 125 + [2] * 125
        good_encoding, good = encode(run_heavy, 'int')
        self.assertEqual(good_encoding, 'rle')
        with self.assertRaises(StoreError):
            decode(good[: len(good) // 2], 'rle', len(run_heavy),
                   {'name': 'x', 'type': 'int', 'nullable': True})
        # extra bytes after a valid packed dictionary
        enc, payload = encode([-1, 5, -1, 5] * 64, 'int')
        self.assertIn(enc, ('pdict', 'rle'))
        with self.assertRaises(StoreError):
            decode(payload + b'\x00' * 4, enc, 256, {'name': 'x', 'type': 'int', 'nullable': True})


if __name__ == '__main__':
    unittest.main(verbosity=2)
