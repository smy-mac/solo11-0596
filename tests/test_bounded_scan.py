"""Offline regressions for the budgeted projection scan (``bounded_scan``).

The fixtures reproduce the 768-row duty workload: a ``key``/``p``/``msg`` table
with deterministic messages, a delta-width-65 integer page that passes its page
and outer checksums but cannot decode, and a text page whose final byte is not
valid UTF-8.  Each round runs on an independent table copy with a 10000-byte
source-page payload budget.
"""
import base64
import contextlib
import io
import json
import random
import shutil
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from columnar_scan_store import MANIFEST, Store, StoreError, group_file
from columnar_scan_store.__main__ import main
from columnar_scan_store.format import TAIL, canonical, crc, digest, footer as read_footer
from tools.processes import Child

SCHEMA = [{'name': 'key', 'type': 'int', 'nullable': False},
          {'name': 'p', 'type': 'int', 'nullable': False},
          {'name': 'msg', 'type': 'text', 'nullable': False}]
QUERY = {'project': ['msg'],
         'where': [{'column': 'p', 'op': 'range', 'min': 1, 'max': 1},
                   {'column': 'key', 'op': 'range', 'min': 0, 'max': 521}]}
BUDGET = 10000
ROW_COUNT = 768
# Frozen full-scan payload cost of this exact query on the healthy table.
FROZEN_PAGE_BYTES = 27318
# Predicate pages p(73) + key(297) per window; the text page alone is 8736.
TEXT_PAGE = 8736


def workload_rows():
    rng = random.Random(64109)
    rows = []
    for i in range(ROW_COUNT):
        if i < 256:
            p = 1 if i == 0 else 0
        elif i < 512:
            p = 1 if i - 256 < 200 else 0
        else:
            p = 1 if i - 512 < 128 else 0
        rows.append({'key': i, 'p': p, 'msg': f'{rng.getrandbits(128):032x}'})
    return rows


def rewrite_group(table_dir, gid, ref, mutate, schema=SCHEMA):
    """Rewrite page payloads in place, then rebuild footer, tail and catalog size.

    Page and outer checksums stay valid by construction, so the resulting damage
    is only visible when a page is decoded against its declared type.
    """
    path = table_dir / group_file(gid)
    data = bytearray(path.read_bytes())
    size = len(data)
    with path.open('rb') as handle:
        columns, _ = read_footer(handle, size, schema, ref)
    for col_idx, page_idx, new_payload in mutate(path, columns):
        first, rows, off, length, _enc, _crc = columns[col_idx][1][page_idx]
        assert len(new_payload) == length
        data[off:off + length] = new_payload
    _magic, meta_len, _tail_crc = TAIL.unpack(bytes(data[size - TAIL.size:size]))
    footer_start = size - TAIL.size - meta_len
    metadata = canonical([1, gid, digest(canonical(schema)), ref[1], columns])
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(metadata))
    rebuilt = bytes(data[:footer_start]) + metadata + locator + struct.pack('<I', crc(metadata + locator))
    path.write_bytes(rebuilt)
    catalog_path = table_dir / MANIFEST
    catalog = json.loads(catalog_path.read_bytes()[6:-4].decode('utf-8'))
    for entry in catalog[2]:
        if entry[0] == gid:
            entry[2] = len(rebuilt)
    body = b'CSCAT\x01' + canonical(catalog)
    catalog_path.write_bytes(body + struct.pack('<I', crc(body)))
    return len(rebuilt)


def damage_width_65(path, columns):
    # Column p (index 1), third page (index 2): declare a 65-bit delta width.
    first, rows, off, length, _enc, _crc = columns[1][1][2]
    payload = bytearray(path.read_bytes()[off:off + length])
    bitmap = (rows + 7) // 8
    assert payload[bitmap + 8] <= 64
    payload[bitmap + 8] = 65
    columns[1][1][2][5] = crc(payload)
    return [(1, 2, bytes(payload))]


def damage_last_text_byte(path, columns):
    # First msg page: 0xFF is never a valid standalone UTF-8 lead byte.
    first, rows, off, length, _enc, _crc = columns[2][1][0]
    payload = bytearray(path.read_bytes()[off:off + length])
    payload[-1] = 0xFF
    columns[2][1][0][5] = crc(payload)
    return [(2, 0, bytes(payload))]


def first_round_worker(peer, directory):
    peer.send(Store(directory).bounded_scan(QUERY, BUDGET))


def append_worker(peer, directory):
    peer.send(Store(directory).append([{'key': 7, 'p': 1, 'msg': 'new'}]))


def resume_worker(peer, directory, cursor):
    peer.send(Store(directory).bounded_scan(QUERY, BUDGET, cursor=cursor))


class BoundedScanTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.healthy = self.root / 'healthy'
        store = Store(self.healthy)
        store.init(SCHEMA)
        self.info = store.append(workload_rows())
        self.gid = self.info['group']
        self.ref = [self.gid, self.info['rows'],
                    (self.healthy / group_file(self.gid)).stat().st_size]
        self.strict_rows = [item['row'] for item in store.scan(QUERY) if 'row' in item]
        # Positions that satisfy both predicates on the healthy table.
        self.healthy_positions = [0] + list(range(256, 456)) + list(range(512, 522))

    def make_copy(self, name, mutate):
        target = self.root / name
        shutil.copytree(self.healthy, target)
        new_size = rewrite_group(target, self.gid, self.ref, mutate)
        # The rebuilt footer must still parse and every checksum must validate.
        with (target / group_file(self.gid)).open('rb') as handle:
            read_footer(handle, new_size, SCHEMA, [self.gid, self.ref[1], new_size])
        return target

    def test_healthy_table_matches_strict_scan_and_frozen_budget(self):
        store = Store(self.healthy)
        terminal = list(store.scan(QUERY))[-1]
        self.assertEqual(terminal['page_bytes'], FROZEN_PAGE_BYTES)
        result = store.bounded_scan(QUERY, FROZEN_PAGE_BYTES)
        self.assertTrue(result['ok'])
        self.assertEqual(result['generation'], 1)
        self.assertEqual([row['row'] for row in result['confirmed']], self.strict_rows)
        self.assertEqual([row['position'] for row in result['confirmed']], self.healthy_positions)
        self.assertEqual(result['corrupt'], [])
        self.assertEqual(result['unconfirmed'], [])
        self.assertIsNone(result['cursor'])
        self.assertEqual(result['page_bytes'], FROZEN_PAGE_BYTES)

    def test_strict_scan_and_recover_remain_strict_on_bad_page(self):
        corrupt = self.make_copy('corrupt', damage_width_65)
        store = Store(corrupt)
        emitted = 0
        with self.assertRaises(StoreError):
            for item in store.scan(QUERY):
                if 'row' in item:
                    emitted += 1
        self.assertEqual(emitted, 201)  # windows 0 and 1 only
        with self.assertRaises(StoreError):
            store.recover()

    def test_first_round_delivery_gaps_and_byte_cap(self):
        corrupt = self.make_copy('corrupt', damage_width_65)
        result = Store(corrupt).bounded_scan(QUERY, BUDGET)
        # Window 0 delivered in full; its single match is position 0.
        self.assertEqual([row['position'] for row in result['confirmed']], [0])
        self.assertEqual(result['confirmed'][0]['row'], self.strict_rows[0])
        self.assertEqual(result['matched_rows'], 1)
        self.assertLessEqual(result['page_bytes'], BUDGET)
        self.assertLess(result['page_bytes'], BUDGET + TEXT_PAGE)
        # Only the predicate page of segment 3 is corrupt; key excludes 522..767.
        self.assertEqual([gap['position'] for gap in result['corrupt']], list(range(512, 522)))
        self.assertTrue(all(gap['reason'] == 'corrupt' for gap in result['corrupt']))
        # Every still-healthy match the budget could not deliver, precisely.
        self.assertEqual([gap['position'] for gap in result['unconfirmed']], list(range(256, 456)))
        self.assertTrue(all(gap['reason'] == 'budget' for gap in result['unconfirmed']))
        self.assertIsNotNone(result['cursor'])
        self.assertEqual(result['generation'], 1)
        # Metadata accounting is kept separate from source-page payload bytes.
        self.assertGreater(result['metadata_bytes'], 0)

    def test_resume_after_append_pins_generation_and_pages(self):
        corrupt = self.make_copy('corrupt-append', damage_width_65)
        first = Store(corrupt).bounded_scan(QUERY, BUDGET)
        cursor = first['cursor']
        self.assertIsNotNone(cursor)
        # A separate ordinary writer client appends one row before the resume.
        append_info = Store(corrupt).append([{'key': 7, 'p': 1, 'msg': 'new'}])
        self.assertEqual(append_info['generation'], 2)
        # Reopen the same table directory and resume with the first-round cursor.
        second = Store(corrupt).bounded_scan(QUERY, BUDGET, cursor=cursor)
        self.assertEqual(second['generation'], 1)  # pinned to the first generation
        self.assertEqual([row['position'] for row in second['confirmed']], list(range(256, 456)))
        self.assertEqual(len(second['confirmed']), 200)
        self.assertLessEqual(second['page_bytes'], BUDGET)
        # The only page charged to this round is the segment-1 text page; predicate
        # pages are re-opened to re-evaluate the WHERE clause but were settled in the
        # first round and are not re-charged. The segment-0 text page is never opened
        # because no carried position lives in that window.
        self.assertEqual(second['page_bytes'], TEXT_PAGE)
        self.assertEqual(second['pages_decoded'], 3)
        self.assertIsNone(second['cursor'])
        self.assertEqual(second['unconfirmed'], [])
        self.assertEqual(second['corrupt'], [])
        delivered = ([row['position'] for row in first['confirmed']]
                     + [row['position'] for row in second['confirmed']])
        self.assertEqual(sorted(delivered), self.healthy_positions[:201])
        self.assertEqual(len(delivered), 201)
        self.assertEqual(len(set(delivered)), 201)
        # A fresh query (no cursor) sees the appended row and keeps the corrupt gap.
        fresh = Store(corrupt).bounded_scan(QUERY, 30000)
        self.assertEqual(fresh['generation'], 2)
        self.assertTrue(any(row['row'] == ['new'] for row in fresh['confirmed']))
        self.assertEqual(len(fresh['confirmed']), 202)
        self.assertEqual([gap['position'] for gap in fresh['corrupt']], list(range(512, 522)))

    def test_cursor_rejects_other_table_and_changed_query(self):
        corrupt = self.make_copy('corrupt-reuse', damage_width_65)
        cursor = Store(corrupt).bounded_scan(QUERY, BUDGET)['cursor']
        other = self.root / 'other'
        Store(other).init(SCHEMA)
        Store(other).append(workload_rows()[:10])
        with self.assertRaisesRegex(StoreError, 'table history'):
            Store(other).bounded_scan(QUERY, BUDGET, cursor=cursor)
        changed = dict(QUERY, project=['key'])
        with self.assertRaisesRegex(StoreError, 'different query'):
            Store(corrupt).bounded_scan(changed, BUDGET, cursor=cursor)
        # Well-formed base64 but an invalid token body (bad generation / arity).
        bad_tokens = [
            canonical([1, 9, [], 'x', [], []]),
            canonical([1, [], 'x', []]),
        ]
        for bad in ['', 'bnd1.bogus'] + [
                'bnd1.' + base64.urlsafe_b64encode(body).decode() for body in bad_tokens]:
            with self.assertRaises(StoreError):
                Store(corrupt).bounded_scan(QUERY, BUDGET, cursor=bad)
        # A span beyond the table's row count is rejected rather than allocated.
        huge_body = canonical([1, 1, [self.ref], 'deadbeef', [[0, 10 ** 11]], []])
        with self.assertRaises(StoreError):
            Store(corrupt).bounded_scan(
                QUERY, BUDGET, cursor='bnd1.' + base64.urlsafe_b64encode(huge_body).decode())
        # Passing no cursor is a valid first round, never a resume.
        self.assertIn('confirmed', Store(corrupt).bounded_scan(QUERY, BUDGET))

    def test_corrupt_text_page_reports_position_without_value(self):
        damaged = self.make_copy('utf8', damage_last_text_byte)
        result = Store(damaged).bounded_scan(QUERY, 30000)
        self.assertEqual(result['corrupt'], [{'position': 0, 'reason': 'corrupt'}])
        # No value is ever delivered from the partially undecodable text page.
        self.assertEqual([row['position'] for row in result['confirmed']],
                         list(range(256, 456)) + list(range(512, 522)))
        self.assertEqual(len(result['confirmed']), 210)
        self.assertIsNone(result['cursor'])
        self.assertLessEqual(result['page_bytes'], 30000)

    def test_catalog_and_footer_failures_are_hard(self):
        corrupt = self.make_copy('hard', damage_width_65)
        # A corrupt catalog cannot produce any usable, resumable result.
        catalog = corrupt / MANIFEST
        raw = bytearray(catalog.read_bytes())
        raw[10] ^= 0x01
        catalog.write_bytes(raw)
        with self.assertRaises(StoreError):
            Store(corrupt).bounded_scan(QUERY, BUDGET)
        # A corrupt group footer is likewise a hard failure, not a per-row gap.
        damaged = self.make_copy('hard-footer', damage_width_65)
        group_path = damaged / group_file(self.gid)
        blob = bytearray(group_path.read_bytes())
        blob[-TAIL.size - 1] ^= 0x01
        group_path.write_bytes(blob)
        with self.assertRaises(StoreError):
            Store(damaged).bounded_scan(QUERY, BUDGET)

    def test_three_measured_rounds_on_independent_copies(self):
        # One warm-up plus three measured rounds; each round uses a fresh copy and
        # hands off between one query client and one ordinary writer client.
        for round_index in range(4):
            target = self.make_copy(f'round-{round_index}', damage_width_65)
            with Child(first_round_worker, target) as reader:
                first = reader.channel.recv()
                self.assertEqual(reader.wait(time.monotonic() + 30)[0], 0)
            self.assertLessEqual(first['page_bytes'], BUDGET)
            self.assertEqual([gap['position'] for gap in first['corrupt']], list(range(512, 522)))
            self.assertEqual([gap['position'] for gap in first['unconfirmed']], list(range(256, 456)))
            with Child(append_worker, target) as writer:
                appended = writer.channel.recv()
                self.assertEqual(writer.wait(time.monotonic() + 30)[0], 0)
            self.assertEqual(appended['generation'], 2)
            with Child(resume_worker, target, first['cursor']) as reader:
                second = reader.channel.recv()
                self.assertEqual(reader.wait(time.monotonic() + 30)[0], 0)
            self.assertLessEqual(second['page_bytes'], BUDGET)
            self.assertEqual(len(second['confirmed']), 200)
            self.assertEqual(second['page_bytes'], TEXT_PAGE)
            delivered = ([r['position'] for r in first['confirmed']]
                         + [r['position'] for r in second['confirmed']])
            self.assertEqual(sorted(delivered), self.healthy_positions[:201])

    def test_healthy_predicate_excludes_rows_behind_corrupt_predicate_page(self):
        small_schema = [{'name': 'a', 'type': 'int', 'nullable': False},
                        {'name': 'b', 'type': 'int', 'nullable': False}]
        target = self.root / 'predicate'
        store = Store(target)
        store.init(small_schema)
        gid = store.append([{'a': i, 'b': 1 if i < 10 else 0} for i in range(256)])['group']
        ref = [gid, 256, (target / group_file(gid)).stat().st_size]

        def damage_b_page(path, columns):
            first, rows, off, length, _enc, _crc = columns[1][1][0]
            payload = bytearray(path.read_bytes()[off:off + length])
            bitmap = (rows + 7) // 8
            payload[bitmap + 8] = 65
            bad_length = length
            columns[1][1][0][5] = crc(payload)
            return [(1, 0, bytes(payload))], bad_length

        # rewrite_group rebuilds footer/tail and keeps the catalog size in sync.
        captured = {}

        def mutate(path, columns):
            changed, captured['length'] = damage_b_page(path, columns)
            return changed

        rewrite_group(target, gid, ref, mutate, schema=small_schema)
        bad_page_length = captured['length']
        # The b predicate page is corrupt for the whole page, but the healthy a
        # predicate must still exclude every position outside [100, 200].
        for order in ((('b', 1, 1), ('a', 100, 200)), (('a', 100, 200), ('b', 1, 1))):
            query = {'project': ['a'],
                     'where': [{'column': col, 'op': 'range', 'min': low, 'max': high}
                               for col, low, high in order]}
            result = Store(target).bounded_scan(query, 100000)
            self.assertEqual([gap['position'] for gap in result['corrupt']], list(range(100, 201)))
            self.assertEqual(result['confirmed'], [])
            self.assertEqual(result['unconfirmed'], [])
            # The undecodable page is still read once and fully charged.
            self.assertGreaterEqual(result['page_bytes'], bad_page_length)
            self.assertEqual(result['pages_read'], 2)
            self.assertEqual(result['pages_decoded'], 1)

    def test_resume_reports_corrupt_when_gated_projection_page_is_bad(self):
        small_schema = [{'name': 'a', 'type': 'int', 'nullable': False},
                        {'name': 'b', 'type': 'int', 'nullable': False}]
        target = self.root / 'gated-bad'
        store = Store(target)
        store.init(small_schema)
        gid = store.append([{'a': i, 'b': i} for i in range(8)])['group']
        ref = [gid, 8, (target / group_file(gid)).stat().st_size]

        def mutate(path, columns):
            first, rows, off, length, _enc, _crc = columns[1][1][0]
            payload = bytearray(path.read_bytes()[off:off + length])
            bitmap = (rows + 7) // 8
            payload[bitmap + 8] = 65
            columns[1][1][0][5] = crc(payload)
            return [(1, 0, bytes(payload))]

        rewrite_group(target, gid, ref, mutate, schema=small_schema)
        query = {'project': ['b']}
        first = Store(target).bounded_scan(query, 5)
        self.assertEqual(first['confirmed'], [])
        self.assertEqual([gap['position'] for gap in first['unconfirmed']], list(range(8)))
        second = Store(target).bounded_scan(query, 100000, cursor=first['cursor'])
        self.assertEqual(second['confirmed'], [])
        self.assertEqual([gap['position'] for gap in second['corrupt']], list(range(8)))
        self.assertEqual(second['unconfirmed'], [])
        self.assertIsNone(second['cursor'])

    def test_resume_reevaluates_predicates_and_dedupes_repeated_columns(self):
        small_schema = [{'name': 'a', 'type': 'int', 'nullable': False},
                        {'name': 'b', 'type': 'int', 'nullable': False}]
        target = self.root / 'resume-predicate'
        store = Store(target)
        store.init(small_schema)
        store.append([{'a': i, 'b': 1 if i == 0 else 0} for i in range(8)])
        # A first round whose budget cannot read the b predicate page marks every
        # position budget-pending. The resume must re-run b == 1 and only confirm the
        # single matching row, never deliver the rows that fail the WHERE clause.
        query = {'project': ['a'],
                 'where': [{'column': 'b', 'op': 'range', 'min': 1, 'max': 1}]}
        first = store.bounded_scan(query, 5)
        self.assertEqual(first['confirmed'], [])
        self.assertEqual([gap['position'] for gap in first['unconfirmed']], list(range(8)))
        second = store.bounded_scan(query, 100000, cursor=first['cursor'])
        self.assertEqual([row['position'] for row in second['confirmed']], [0])
        self.assertIsNone(second['cursor'])

        # A repeated projection column is one physical page: it is read and charged
        # once, while both projected values are still returned.
        repeated = {'project': ['a', 'a']}
        full = store.bounded_scan(repeated, 100000)
        one_page_cost = full['page_bytes']
        tiny = store.bounded_scan(repeated, 10)
        resumed = store.bounded_scan(repeated, 100000, cursor=tiny['cursor'])
        self.assertEqual(resumed['page_bytes'], one_page_cost)
        self.assertTrue(all(row['row'] == [row['row'][0], row['row'][0]]
                            for row in full['confirmed']))

    def test_multi_round_resume_charges_each_physical_page_once(self):
        small_schema = [{'name': 'k', 'type': 'int', 'nullable': False},
                        {'name': 'v', 'type': 'text', 'nullable': False}]
        target = self.root / 'multi-round'
        store = Store(target)
        store.init(small_schema)
        for group in range(5):
            store.append([{'k': group * 100 + i, 'v': f'g{group}-v{i}'} for i in range(100)])
        query = {'project': ['v']}
        one_shot = store.bounded_scan(query, 1 << 30)
        cursor = None
        rounds = 0
        positions = []
        charged = 0
        while True:
            result = store.bounded_scan(query, 1200, cursor=cursor)
            rounds += 1
            charged += result['page_bytes']
            self.assertLessEqual(result['page_bytes'], 1200)
            positions.extend(row['position'] for row in result['confirmed'])
            cursor = result['cursor']
            if cursor is None:
                break
            self.assertLess(rounds, 30)
        self.assertGreater(rounds, 1)
        self.assertEqual(positions, list(range(500)))
        # Across every round, each physical page is paid for exactly once.
        self.assertEqual(charged, one_shot['page_bytes'])

    def test_multi_group_positions_and_stagnation_guard(self):
        small_schema = [{'name': 'k', 'type': 'int', 'nullable': False},
                        {'name': 'v', 'type': 'text', 'nullable': False}]
        target = self.root / 'multigroup'
        store = Store(target)
        store.init(small_schema)
        store.append([{'k': i, 'v': f'a{i}'} for i in range(300)])
        store.append([{'k': i, 'v': f'b{i}'} for i in range(300, 500)])
        # Positions are table-global and contiguous across groups.
        full = store.bounded_scan({'project': ['v']}, 100000)
        values = {row['position']: row['row'][0] for row in full['confirmed']}
        self.assertEqual(sorted(values), list(range(500)))
        self.assertEqual((values[0], values[299], values[300], values[499]),
                         ('a0', 'a299', 'b300', 'b499'))
        # A budget below the smallest needed page cannot advance a resume and must
        # fail loudly instead of returning a cursor that loops forever.
        tiny = store.bounded_scan({'project': ['v']}, 10)
        self.assertEqual(tiny['confirmed'], [])
        self.assertIsNotNone(tiny['cursor'])
        with self.assertRaisesRegex(StoreError, 'too small'):
            store.bounded_scan({'project': ['v']}, 10, cursor=tiny['cursor'])
        # Invalid budgets and aggregate queries are rejected.
        for bad in (0, -1, 1 << 63, '100', 1.5):
            with self.assertRaises(StoreError):
                store.bounded_scan({'project': ['v']}, bad)
        with self.assertRaises(StoreError):
            store.bounded_scan({'aggregate': [{'op': 'count'}]}, 1000)

    def test_cli_bounded_emits_one_terminated_record(self):
        corrupt = self.make_copy('cli', damage_width_65)
        query_path = self.root / 'query.json'
        query_path.write_text(json.dumps(QUERY), encoding='utf-8')
        stdout = io.TextIOWrapper(io.BytesIO(), encoding='utf-8')
        argv = ['columnar_scan_store', '--dir', str(corrupt), 'bounded',
                '--query', str(query_path), '--budget', str(BUDGET)]
        with patch.object(sys, 'argv', argv), contextlib.redirect_stdout(stdout):
            code = main()
        self.assertEqual(code, 0)
        records = [json.loads(line) for line in stdout.buffer.getvalue().decode('utf-8').splitlines()]
        self.assertEqual(len(records), 1)
        self.assertTrue(records[0]['ok'])
        self.assertEqual([row['position'] for row in records[0]['confirmed']], [0])
        self.assertEqual([gap['position'] for gap in records[0]['corrupt']], list(range(512, 522)))


if __name__ == '__main__':
    unittest.main()
