"""Offline regression for lock-free recovery validation under a stalled page read.

Implements the seed-64109 acceptance interleaving from the task statement:

* batches 0..23 (1024 rows each) are published with the ordinary append path;
* a regular file named like a row group but unreferenced by the catalog is
  left as the interrupt residue;
* a plain ``recover`` starts validating the old groups and one old column page
  read is paused (the worker blocks inside the page-read choke point);
* while recovery is paused, an ordinary ``append`` of batch 24 confirms
  generation 25 and a follow-up ``scan`` of ``key``/``t0`` returns all 25600
  rows in order, matching the generator row by row and ending at generation 25;
* the residue stays in place throughout the pause;
* after release the same recover reports generation 25, removes exactly the
  residue and keeps every published group; the recover's logical column-page
  payload reads stay at/below the 2_260_000-byte gate (each page exactly once).

Two independent copies repeat the interleaving with checksum-valid but
content-illegal batch-24 groups: key first delta page width 65, and key minimum
statistic 24575.  The same recover must reject the batch with an error naming
both group and column, leaving catalog/group/residue bytes and directory
entries untouched.  Restoring the healthy group bytes lets a fresh plain
recover finish the cleanup; appending batch 25 and reopening the directory
then yields all 26624 ``key``/``t0`` rows at generation 26.

Run via the repository discovery mechanism::

    python3 -B -m unittest discover -v

or directly::

    python3 -B tests/test_recover_interleave.py
"""
import hashlib
import os
from pathlib import Path
import struct
import sys
import tempfile
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from columnar_scan_store import Store, canonical, crc  # noqa: E402
from columnar_scan_store.format import TAIL, parse  # noqa: E402
from tools.generate import SEED, SCHEMA, batch  # noqa: E402
from tools.processes import Child  # noqa: E402

INITIAL_GROUPS = 24
ROWS_PER_GROUP = 1024
BATCH24 = INITIAL_GROUPS
BATCH25 = INITIAL_GROUPS + 1
HEALTHY_TOTAL_ROWS = (INITIAL_GROUPS + 1) * ROWS_PER_GROUP      # 25600
CONTINUED_TOTAL_ROWS = (INITIAL_GROUPS + 2) * ROWS_PER_GROUP    # 26624
PROJECTION = ['key', 't0']
PAGE_BUDGET_BYTES = 2_260_000
# 16 schema columns * 4 pages per 1024-row group; the 65th _page call is the
# first key page of the second old group (group index 1).
PAGES_PER_GROUP = len(SCHEMA) * (ROWS_PER_GROUP // 256)
STALL_CALL = PAGES_PER_GROUP + 1
DEADLINE_SECONDS = 120


def deadline(seconds=DEADLINE_SECONDS):
    return time.monotonic() + seconds


def expected_rows(group_count):
    """Independent oracle straight from the repository workload generator."""
    return [[row[name] for name in PROJECTION]
            for group in range(group_count) for row in batch(group, SEED)]


def sha256_lines(rows):
    digest = hashlib.sha256()
    for row in rows:
        digest.update(canonical(row) + b'\n')
    return digest.hexdigest()


def directory_snapshot(directory):
    """Name -> sha256 of every regular file; directory entries as a set."""
    directory = Path(directory)
    files = {}
    for path in sorted(directory.iterdir()):
        if path.is_file():
            files[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {'entries': sorted(p.name for p in directory.iterdir()), 'files': files}


def fsync_directory(directory):
    fd = os.open(Path(directory), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ---------------------------------------------------------------------------
# Mutation craft: length-preserving in-place faults with every integrity layer
# re-signed (page CRC, footer JSON CRC and tail CRC).
# ---------------------------------------------------------------------------

def mutate_width65_direct(raw):
    tail = raw[-TAIL.size:]
    _magic, meta_len, _crc = TAIL.unpack(tail)
    meta_start = len(raw) - TAIL.size - meta_len
    meta = parse(raw[meta_start:meta_start + meta_len])
    page = meta[4][0][1][0]
    first, count, offset, length, encoding, _checksum = page
    assert encoding == 'delta' and first == 0 and count == 256
    bitmap_bytes = (count + 7) // 8
    width_position = offset + bitmap_bytes + 8
    buf = bytearray(raw)
    assert buf[width_position] == 8
    buf[width_position] = 65
    meta[4][0][1][0][5] = crc(bytes(buf[offset:offset + length]))
    new_meta = canonical(meta)
    assert len(new_meta) == meta_len
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(new_meta))
    return bytes(buf[:meta_start]) + new_meta + locator + struct.pack('<I', crc(new_meta + locator))


def mutate_key_min_stats(raw, minimum):
    """Keep every page and value; lie about the key non-null minimum statistic."""
    tail = raw[-TAIL.size:]
    _magic, meta_len, _crc = TAIL.unpack(tail)
    meta_start = len(raw) - TAIL.size - meta_len
    meta = parse(raw[meta_start:meta_start + meta_len])
    stats = meta[4][0][0]
    # Batch 24 key values are 24*1024 + i, so the true minimum is 24576.
    assert stats == [0, BATCH24 * ROWS_PER_GROUP, BATCH24 * ROWS_PER_GROUP + 1023], stats
    meta[4][0][0][1] = minimum
    new_meta = canonical(meta)
    assert len(new_meta) == meta_len
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(new_meta))
    return raw[:meta_start] + new_meta + locator + struct.pack('<I', crc(new_meta + locator))


def plant_mutation(directory, kind, residual_name, backup_path):
    """Called from the append ``before_replace`` hook: fault before visibility."""
    directory = Path(directory)
    store = Store(directory)
    schema, refs, _ = store._read_catalog()  # active catalog still lists 24 groups
    referenced = {ref[0] for ref in refs}
    candidates = [path for path in directory.glob('group-*.csg')
                  if path.name != residual_name and path.stem[len('group-'):] not in referenced]
    require_one = candidates
    assert len(require_one) == 1, f'expected exactly the new group file, got {[p.name for p in candidates]}'
    group_path = candidates[0]
    healthy = group_path.read_bytes()
    Path(backup_path).write_bytes(healthy)
    if kind == 'width65':
        mutated = mutate_width65_direct(healthy)
    elif kind == 'stats_min':
        mutated = mutate_key_min_stats(healthy, 24575)
    else:
        raise ValueError(f'unknown mutation {kind!r}')
    assert len(mutated) == len(healthy), 'mutation must preserve file length'
    with open(group_path, 'wb') as handle:
        handle.write(mutated)
        handle.flush()
        os.fsync(handle.fileno())
    fsync_directory(directory)
    return group_path.name


# ---------------------------------------------------------------------------
# Forked process workers (module level so Child/fork targets are explicit).
# ---------------------------------------------------------------------------

def recover_paused_worker(peer, directory, stall_call):
    """Run recover with a stall inside the page-read choke point."""
    from columnar_scan_store import Store as ActiveStore

    stats = {'calls': 0, 'bytes': 0}
    original_page = ActiveStore._page  # staticmethod -> plain function

    def counting_page(file, page, col, metrics):
        stats['calls'] += 1
        stats['bytes'] += page[3]  # logical column-page payload length
        call = stats['calls']
        if call == stall_call:
            peer.send({'event': 'paused', 'call': call, 'bytes': stats['bytes'],
                       'column': col['name'], 'page_first': page[0]})
            if not peer.poll(60) or peer.recv() != 'go':
                raise TimeoutError('recover pause was not released')
        return original_page(file, page, col, metrics)

    ActiveStore._page = staticmethod(counting_page)
    store = ActiveStore(directory)
    try:
        result = store.recover()
        peer.send({'event': 'done', 'result': result, 'stats': stats})
    except BaseException as exc:  # expected rejection is reported, not crashed on
        peer.send({'event': 'error', 'error_type': type(exc).__name__, 'error': str(exc),
                   'stats': stats})


def plain_recover_worker(peer, directory):
    try:
        peer.send({'event': 'done', 'result': Store(directory).recover()})
    except BaseException as exc:
        peer.send({'event': 'error', 'error_type': type(exc).__name__, 'error': str(exc)})
        raise


def append_worker(peer, directory, group_index, mutation=None, residual_name=None,
                  backup_path=None):
    rows = list(batch(group_index, SEED))
    if mutation is None:
        store = Store(directory)
    else:
        def hook(phase):
            if phase == 'before_replace':
                plant_mutation(directory, mutation, residual_name, backup_path)
        store = Store(directory, _test_hook=hook)
    try:
        result = store.append(rows)
        peer.send({'event': 'append', 'result': result})
    except BaseException as exc:
        peer.send({'event': 'append_error', 'error': str(exc)})
        raise


def scan_key_t0_worker(peer, directory, group_count):
    query = {'project': PROJECTION}
    store = Store(directory)
    try:
        records = list(store.scan(query))
        actual = [item['row'] for item in records[:-1]]
        done = records[-1]
        expected = expected_rows(group_count)
        ok = (actual == expected and done.get('ok') is True
              and done.get('generation') == group_count
              and len(actual) == group_count * ROWS_PER_GROUP)
        peer.send({'event': 'scan_result', 'ok': ok, 'count': len(actual),
                   'generation': done.get('generation'),
                   'sha256': sha256_lines(actual),
                   'expected_sha256': sha256_lines(expected),
                   'metrics': {k: done.get(k) for k in
                                ('pages_read', 'pages_decoded', 'page_bytes',
                                 'metadata_bytes', 'candidate_groups', 'matched_rows')},
                   'detail': None if ok else 'row/generation mismatch'})
    except BaseException as exc:
        peer.send({'event': 'scan_failed', 'error_type': type(exc).__name__, 'error': str(exc)})


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

class RecoverInterleaveTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='recover-interleave-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.table = self.root / 'table'
        Store(self.table).init(SCHEMA)
        # Batches 0..23 with the ordinary production append path.
        for group in range(INITIAL_GROUPS):
            ack = Store(self.table).append(list(batch(group, SEED)))
            self.assertEqual(ack['generation'], group + 1)
        self.residual_id = uuid.uuid4().hex
        self.residual_name = f'group-{self.residual_id}.csg'
        self.residual = self.table / self.residual_name
        self.residual.write_bytes(b'UNREFERENCED-RESIDUE-' + self.residual_id.encode() + b'\n')
        self.residual_bytes = self.residual.read_bytes()
        self.preload_snapshot = directory_snapshot(self.table)

    def _catalog_page_total(self):
        """Sum of every referenced page payload length in the current catalog."""
        store = Store(self.table)
        schema, refs, _ = store._read_catalog()
        total_bytes = total_pages = 0
        for ref in refs:
            with store._group(schema, ref) as (_, columns, _):
                for _stats, pages in columns:
                    for page in pages:
                        total_bytes += page[3]
                        total_pages += 1
        return len(refs), total_pages, total_bytes

    def _start_paused_recover(self):
        child = Child(recover_paused_worker, self.table, STALL_CALL)
        msg = child.receive('recover paused at old-group page', deadline())
        self.assertEqual(msg['event'], 'paused', msg)
        self.assertEqual(msg['column'], 'key')
        self.assertEqual(msg['page_first'], 0)
        self.assertLess(msg['call'], PAGES_PER_GROUP * INITIAL_GROUPS)
        return child, msg

    def _append_batch24(self, mutation=None):
        backup = self.root / f'healthy-group24-{mutation or "healthy"}.csg'
        child = Child(append_worker, self.table, BATCH24, mutation,
                      self.residual_name if mutation else None,
                      str(backup) if mutation else None)
        msg = child.receive('batch 24 append acknowledgement', deadline())
        self.assertEqual(msg['event'], 'append', msg)
        result = msg['result']
        self.assertEqual(result['generation'], 25)
        self.assertEqual(result['rows'], ROWS_PER_GROUP)
        status, _usage = child.wait(deadline())
        self.assertEqual(status, 0, 'append worker failed')
        return child, result, backup

    def _scan_key_t0(self, group_count):
        child = Child(scan_key_t0_worker, self.table, group_count)
        msg = child.receive('key/t0 scan result while recover paused', deadline())
        status, _usage = child.wait(deadline())
        return child, msg, status

    def _assert_residual_present(self):
        self.assertTrue(self.residual.exists())
        self.assertEqual(self.residual.read_bytes(), self.residual_bytes)

    def test_healthy_interleave_completes_during_slow_recovery_and_cleans(self):
        recover_child, paused = self._start_paused_recover()
        t_paused = time.monotonic()
        t_release = None
        try:
            _append_child, append_result, _backup = self._append_batch24()
            t_append = time.monotonic()
            self.assertEqual(append_result['generation'], 25)
            self._assert_residual_present()

            scan_child, scan_msg, scan_status = self._scan_key_t0(INITIAL_GROUPS + 1)
            t_scan = time.monotonic()
            self.assertEqual(scan_status, 0, scan_msg)
            self.assertEqual(scan_msg['event'], 'scan_result', scan_msg)
            self.assertTrue(scan_msg['ok'], scan_msg)
            self.assertEqual(scan_msg['count'], HEALTHY_TOTAL_ROWS)
            self.assertEqual(scan_msg['generation'], 25)
            self.assertEqual(scan_msg['sha256'], scan_msg['expected_sha256'])
            self._assert_residual_present()

            # Event ordering: append and the full scan both finish while the
            # recover page read is still stalled.
            self.assertGreater(t_append, t_paused)
            recover_child.send('go')
            t_release = time.monotonic()
            self.assertLess(t_scan, t_release)

            done = recover_child.receive('recover final result', deadline())
            rec_status, _usage = recover_child.wait(deadline())
            self.assertEqual(rec_status, 0, done)
            self.assertEqual(done['event'], 'done', done)
            result = done['result']
            self.assertEqual(result['generation'], 25)
            self.assertEqual(result['groups'], 25)
            self.assertEqual(result['removed'], [self.residual_name])

            # Byte gate: every catalog page read exactly once, no repeats/discards.
            _groups, expected_pages, expected_bytes = self._catalog_page_total()
            stats = done['stats']
            self.assertEqual(stats['calls'], expected_pages)
            self.assertEqual(stats['bytes'], expected_bytes)
            self.assertLessEqual(stats['bytes'], PAGE_BUDGET_BYTES,
                                 f'recover read {stats["bytes"]} page payload bytes > {PAGE_BUDGET_BYTES}')
            self.assertEqual(expected_bytes, 2_256_180)  # seed-64109 fixed workload

            # Residue gone; all 25 published row groups retained.  The 24
            # preloaded group files must remain byte-identical (the catalog is
            # expected to change via the batch-24 append).
            self.assertFalse(self.residual.exists())
            group_files = sorted(self.table.glob('group-*.csg'))
            self.assertEqual(len(group_files), 25)
            after = directory_snapshot(self.table)
            for name, digest in self.preload_snapshot['files'].items():
                if name.startswith('group-') and name != self.residual_name:
                    self.assertEqual(after['files'].get(name), digest,
                                     f'published preload group changed: {name}')
            self.assertNotIn(self.residual_name, after['files'])
        except BaseException:
            if recover_child.pid is not None:
                try:
                    recover_child.send('go')
                except OSError:
                    pass
                try:
                    recover_child.wait(deadline(30))
                except Exception:
                    recover_child.kill()
            raise

    def _run_malformed_interleave(self, kind):
        """Shared protocol for the two checksum-valid malformed batch-24 copies."""
        recover_child, paused = self._start_paused_recover()
        try:
            _append_child, append_result, backup = self._append_batch24(mutation=kind)
            gid24 = append_result['group']
            self._assert_residual_present()

            # The same three-process interleaving as the healthy round: a scan
            # is launched after the append acknowledgement while recovery is
            # still paused.  The width fault is content-detected by full decode;
            # the statistic lie is invisible to a no-predicate projection scan.
            scan_child, scan_msg, scan_status = self._scan_key_t0(INITIAL_GROUPS + 1)
            self.assertEqual(scan_status, 0, scan_msg)
            if kind == 'width65':
                self.assertEqual(scan_msg['event'], 'scan_failed', scan_msg)
                self.assertIn(gid24, scan_msg['error'])
                self.assertIn('key', scan_msg['error'])
            else:
                self.assertEqual(scan_msg['event'], 'scan_result', scan_msg)
                self.assertTrue(scan_msg['ok'], scan_msg)
                self.assertEqual(scan_msg['count'], HEALTHY_TOTAL_ROWS)
                self.assertEqual(scan_msg['generation'], 25)

            before_failed_recover = directory_snapshot(self.table)
            recover_child.send('go')
        except BaseException:
            recover_child.kill()
            raise

        failure = recover_child.receive('recover rejection', deadline())
        rec_status, _usage = recover_child.wait(deadline())
        self.assertEqual(rec_status, 0, failure)
        self.assertEqual(failure['event'], 'error', failure)
        error = failure['error']
        # The rejection must locate both the row group and the column.
        self.assertIn(gid24, error, f'error does not name group {gid24}: {error}')
        self.assertIn('key', error, f'error does not name column key: {error}')
        if kind == 'width65':
            self.assertIn('invalid delta', error)
        else:
            self.assertIn('statistics mismatch', error)

        # Failure preserves the scene: catalog, every published group (including
        # the malformed one) and the original residue bytes and directory entries.
        after_failed_recover = directory_snapshot(self.table)
        self.assertEqual(after_failed_recover, before_failed_recover)
        self._assert_residual_present()
        malformed_group = self.table / f'group-{gid24}.csg'
        self.assertTrue(malformed_group.exists())

        # Restore the healthy bytes of batch 24's group, reopen the directory
        # in a fresh process and run an ordinary recover: it completes cleanup.
        healthy_bytes = Path(backup).read_bytes()
        with open(malformed_group, 'wb') as handle:
            handle.write(healthy_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        fsync_directory(self.table)
        self.assertEqual(malformed_group.read_bytes(), healthy_bytes)

        clean_child = Child(plain_recover_worker, self.table)
        clean_msg = clean_child.receive('post-repair recover', deadline())
        clean_status, _usage = clean_child.wait(deadline())
        self.assertEqual(clean_status, 0, clean_msg)
        self.assertEqual(clean_msg['event'], 'done', clean_msg)
        self.assertEqual(clean_msg['result']['generation'], 25)
        self.assertEqual(clean_msg['result']['groups'], 25)
        self.assertEqual(clean_msg['result']['removed'], [self.residual_name])
        self.assertFalse(self.residual.exists())

        # Ordinary append of batch 25 -> generation 26; reopened projection
        # reads all 26624 rows in original order.
        append25 = Child(append_worker, self.table, BATCH25)
        a25_msg = append25.receive('batch 25 append', deadline())
        a25_status, _ = append25.wait(deadline())
        self.assertEqual(a25_status, 0, a25_msg)
        self.assertEqual(a25_msg['event'], 'append', a25_msg)
        self.assertEqual(a25_msg['result']['generation'], 26)
        self.assertEqual(a25_msg['result']['rows'], ROWS_PER_GROUP)

        final_scan = Child(scan_key_t0_worker, self.table, INITIAL_GROUPS + 2)
        final_msg = final_scan.receive('final 26624-row scan', deadline())
        final_status, _ = final_scan.wait(deadline())
        self.assertEqual(final_status, 0, final_msg)
        self.assertEqual(final_msg['event'], 'scan_result', final_msg)
        self.assertTrue(final_msg['ok'], final_msg)
        self.assertEqual(final_msg['count'], CONTINUED_TOTAL_ROWS)
        self.assertEqual(final_msg['generation'], 26)
        self.assertEqual(final_msg['sha256'], final_msg['expected_sha256'])
        self.assertEqual(len(list(self.table.glob('group-*.csg'))), 26)

    def test_malformed_width65_rejected_preserved_repaired_and_continues(self):
        self._run_malformed_interleave('width65')

    def test_malformed_stats_min_rejected_preserved_repaired_and_continues(self):
        self._run_malformed_interleave('stats_min')


if __name__ == '__main__':
    unittest.main(verbosity=2)
