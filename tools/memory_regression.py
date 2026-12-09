"""Offline regression for the streaming, low-memory scan/recover optimization.

Implements the acceptance protocol from the task statement end to end:

1. Build the v1 test table with the *frozen* baseline package using ordinary
   ``append`` (two batches, one shared ``random.Random(64109)``, exact spec).
2. Correctness: full eight-column projection matches every original value in
   order and reports generation 2; null-predicate projections and counts match.
3. Memory A/B: frozen vs changed package, each with one warmup + three measured
   rounds per operation (full projection scan, normal recover).  Every round
   gets an independent directory copy and runs in a fresh worker process;
   ``tracemalloc`` peak bytes are measured exactly over the prescribed window;
   a sampler sums logical lengths of new temporary files (including
   unlinked-but-open fds).  Gate: every changed measured peak <= 50 % of the
   frozen operation's three-round median; scan page reads/bytes <= frozen;
   temp peak <= 4 MiB; resources released on success/error/close.
4. Corruption copies (bad UTF-8 byte with recomputed checksums, out-of-range
   dictionary index with recomputed checksums, decodable pages with wrong group
   statistics): full scan fails before the first row for the page corruptions,
   narrow selective queries still work, recover rejects all three, and active
   data plus the interrupt residue are preserved.
5. Restore the corrupted referenced group to its original bytes; ordinary
   recover cleans the residue; ordinary append of batch one's first row;
   reopened full scan returns 2049 rows in order with generation 3.

Run:  ``python3 -B tools/memory_regression.py``
"""
import argparse
import hashlib
import json
import os
import platform
import shutil
import stat as fsstat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import memworkload as mw  # noqa: E402

SCRIPT = Path(__file__).resolve()
TAIL = struct.Struct('<8sII')
FOOTER_MAGIC = b'CSFOOT\x01\x00'
CATALOG_MAGIC = b'CSCAT\x01'
TEMP_LIMIT = 4 << 20
RATIO_LIMIT = 0.5
WARMUP = 1
MEASURED = 3
SAMPLER_INTERVAL = 0.002

CHECKS = []


def check(name, passed, detail=''):
    CHECKS.append({'name': name, 'passed': bool(passed), 'detail': str(detail)})
    print(f'  [{"PASS" if passed else "FAIL"}] {name}' + (f' -- {detail}' if detail and not passed else ''))
    return bool(passed)


# ---------------------------------------------------------------------------
# Environment / process helpers
# ---------------------------------------------------------------------------

def cgroup_limits():
    out = {}
    for name in ('cpu.max', 'memory.max', 'pids.max'):
        try:
            out[name] = Path('/sys/fs/cgroup', name).read_text().strip()
        except OSError:
            out[name] = 'unknown'
    return out


def environment_info(frozen_root):
    return {
        'python_executable': sys.executable,
        'python_version': platform.python_version(),
        'platform': platform.platform(),
        'machine': platform.machine(),
        'cpu_count': os.cpu_count(),
        'cgroup': cgroup_limits(),
        'root': str(ROOT),
        'frozen_root': str(frozen_root),
    }


FROZEN_ROOT = ROOT / 'frozen'


def run_worker(spec, timeout=600):
    """Spawn a fresh isolated worker process executing one operation."""
    spec_path = Path(spec['_spec_path'])
    spec_path.write_text(json.dumps(spec), encoding='utf-8')
    cmd = [sys.executable, '-B', '-I', str(SCRIPT), 'worker', '--spec', str(spec_path)]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    out_path = Path(spec['out'])
    if out_path.exists():
        result = json.loads(out_path.read_text(encoding='utf-8'))
    else:
        result = {'ok': False, 'error': f'worker exited {proc.returncode} without result',
                  'stderr': proc.stderr[-4000:], 'stdout': proc.stdout[-2000:]}
    result['_returncode'] = proc.returncode
    if proc.returncode != 0 and result.get('error') is None:
        result['error'] = f'worker crash rc={proc.returncode}: {proc.stderr[-2000:]}'
    return result


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def dir_hashes(directory):
    directory = Path(directory)
    return {p.name: sha256_file(p) for p in sorted(directory.iterdir()) if p.is_file()}


def copy_table(src, dst):
    dst = Path(dst)
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


# ---------------------------------------------------------------------------
# Worker side (runs in a fresh process; only stdlib + the selected version)
# ---------------------------------------------------------------------------

class TempSampler(threading.Thread):
    """Sum logical sizes of operation-new regular files plus deleted-open fds."""

    def __init__(self, table_dir):
        super().__init__(daemon=True)
        self.table = Path(table_dir)
        before = {}
        if self.table.exists():
            for p in self.table.iterdir():
                try:
                    st = p.lstat()
                except OSError:
                    continue
                if fsstat.S_ISREG(st.st_mode):
                    before[p.name] = st.st_size
        self.before = before
        self.peak = 0
        self.samples = 0
        self._stop_event = threading.Event()

    def run(self):
        fd_dir = Path('/proc/self/fd')
        while not self._stop_event.is_set():
            total = 0
            try:
                for path in self.table.iterdir():
                    try:
                        st = path.lstat()
                    except OSError:
                        continue
                    if fsstat.S_ISREG(st.st_mode) and path.name not in self.before:
                        total += st.st_size
            except OSError:
                pass
            try:
                for fd_name in os.listdir(fd_dir):
                    try:
                        target = os.readlink(fd_dir / fd_name)
                    except OSError:
                        continue
                    if '(deleted)' in target:
                        try:
                            st = os.fstat(int(fd_name))
                        except OSError:
                            continue
                        if fsstat.S_ISREG(st.st_mode):
                            total += st.st_size
            except OSError:
                pass
            if total > self.peak:
                self.peak = total
            self.samples += 1
            self._stop_event.wait(SAMPLER_INTERVAL)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=2)


def open_table_fds(table):
    table = str(Path(table).resolve())
    found = []
    fd_dir = Path('/proc/self/fd')
    for fd_name in os.listdir(fd_dir):
        try:
            target = os.readlink(fd_dir / fd_name)
        except OSError:
            continue
        if target.startswith(table):
            found.append({'fd': int(fd_name), 'target': target})
    return found


def _load_expected(path):
    if not path:
        return None
    rows = []
    with open(path, encoding='utf-8') as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def worker_main(spec_path):
    spec = json.loads(Path(spec_path).read_text(encoding='utf-8'))
    out_path = Path(spec['out'])
    version_root = spec['version_root']
    sys.path.insert(0, version_root)
    from columnar_scan_store import Store, read_batch, read_json  # noqa: E402

    mode = spec['mode']
    table = Path(spec['table'])
    result = {'mode': mode, 'version_root': version_root, 'pid': os.getpid(),
              'peak_bytes': 0, 'temp_peak_bytes': 0, 'temp_samples': 0,
              'rows': 0, 'delivered_before_error': 0, 'ok': False,
              'error': None, 'open_table_fds': []}
    sampler = TempSampler(table)
    expected = _load_expected(spec.get('expected'))
    sampler.start()
    tracemalloc.start(25)
    try:
        store = Store(table)
        if mode in ('scan', 'scan-expect-error', 'query-check', 'scan-close'):
            query = spec['query']
            gen = store.scan(query)
            delivered = 0
            done = None
            error = None
            try:
                if mode == 'scan-close':
                    close_after = int(spec.get('close_after', 3))
                    for _ in range(close_after):
                        item = next(gen)
                        if 'row' in item:
                            delivered += 1
                    gen.close()
                    result['closed_early'] = True
                else:
                    index = 0
                    while True:
                        item = next(gen)
                        if 'row' in item:
                            if expected is not None:
                                assert item['row'] == expected[index], (
                                    f'row {index} mismatch: '
                                    f'{item["row"]!r} != {expected[index]!r}')
                            index += 1
                            delivered += 1
                            del item
                        else:
                            done = item
                            _, result['peak_bytes'] = tracemalloc.get_traced_memory()
                            break
                    gen.close()
                    if spec.get('expected_aggregate') is not None:
                        assert done['aggregate'] == spec['expected_aggregate'], (
                            f'aggregate mismatch: {done["aggregate"]} != '
                            f'{spec["expected_aggregate"]}')
            except BaseException as exc:  # expected corruption or unexpected failure
                error = f'{type(exc).__name__}: {exc}'
                try:
                    gen.close()
                except Exception:
                    pass
            result['rows'] = delivered
            result['delivered_before_error'] = delivered if error else 0
            if done is not None:
                result['generation'] = done.get('generation')
                result['matched_rows'] = done.get('matched_rows')
                result['metrics'] = {k: done.get(k) for k in
                                     ('candidate_groups', 'skipped_groups', 'pages_read',
                                      'pages_decoded', 'page_bytes', 'metadata_bytes')}
                result['aggregate'] = done.get('aggregate')
            if mode == 'scan-expect-error':
                marker = spec.get('expect_error_marker')
                result['ok'] = bool(error) and (marker is None or marker in error) and delivered == 0
                result['error'] = error
                if not result['ok'] and error is None:
                    result['error'] = 'expected an error but scan succeeded'
            elif mode == 'scan-close':
                result['ok'] = error is None
                result['error'] = error
            else:
                result['ok'] = error is None
                result['error'] = error
        elif mode in ('recover', 'recover-expect-error'):
            error = None
            rec = None
            try:
                rec = store.recover()
                _, result['peak_bytes'] = tracemalloc.get_traced_memory()
            except BaseException as exc:
                error = f'{type(exc).__name__}: {exc}'
            result['recover'] = rec
            if mode == 'recover-expect-error':
                marker = spec.get('expect_error_marker')
                result['ok'] = bool(error) and (marker is None or marker in error)
                result['error'] = error
            else:
                result['ok'] = error is None
                result['error'] = error
                if rec is not None:
                    result['removed'] = rec.get('removed')
                    result['generation'] = rec.get('generation')
        elif mode == 'continue-flow':
            row = json.loads(Path(spec['first_row_json']).read_text(encoding='utf-8'))
            app = store.append([row])
            reopened = Store(table)
            final_expected = _load_expected(spec['final_expected'])
            gen = reopened.scan({'project': mw.COLUMNS})
            got = []
            done = None
            for item in gen:
                if 'row' in item:
                    got.append(item['row'])
                else:
                    done = item
            gen.close()
            assert got == final_expected, 'final 2049-row scan mismatch'
            assert done['generation'] == 3, f'generation {done["generation"]} != 3'
            result['append'] = app
            result['rows'] = len(got)
            result['generation'] = done['generation']
            result['csg_files'] = len(list(table.glob('group-*.csg')))
            result['ok'] = True
        elif mode == 'build-master':
            schema = read_json(spec['schema'])
            store.init(schema)
            appended = []
            for batch_path in spec['batches']:
                appended.append(store.append(read_batch(batch_path)))
            _, refs, _ = store._read_catalog()
            result['refs'] = refs
            result['appended'] = appended
            result['files'] = sorted(p.name for p in table.iterdir())
            result['ok'] = True
        else:
            result['error'] = f'unknown mode {mode}'
    finally:
        try:
            tracemalloc.stop()
        except Exception:
            pass
        sampler.stop()
        result['temp_peak_bytes'] = sampler.peak
        result['temp_samples'] = sampler.samples
        result['open_table_fds'] = open_table_fds(table)
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    return 0 if result['ok'] else 2


# ---------------------------------------------------------------------------
# Corruption surgery (length-aware v1 group/catalog rewriting)
# ---------------------------------------------------------------------------

def read_group(path):
    raw = Path(path).read_bytes()
    size = len(raw)
    magic, footer_len, footer_crc = TAIL.unpack(raw[-16:])
    if magic != FOOTER_MAGIC:
        raise RuntimeError(f'{path}: bad footer magic')
    start = size - 16 - footer_len
    meta_bytes = raw[start:start + footer_len]
    if (zlib.crc32(meta_bytes + raw[-16:-4]) & 0xffffffff) != footer_crc:
        raise RuntimeError(f'{path}: footer crc already invalid')
    meta = json.loads(meta_bytes.decode('utf-8'))
    return {'raw': raw, 'start': start, 'footer_len': footer_len,
            'meta_bytes': meta_bytes, 'meta': meta}


def rebuild_group(path, mutate_page=None, mutate_meta=None):
    """Rewrite a group with mutations; re-serialize footer and recompute CRCs.

    ``mutate_page(raw_bytearray, meta)`` edits page bytes at absolute offsets
    and may update page checksum entries.  Returns the new file length.
    """
    from columnar_scan_store.format import canonical
    group = read_group(path)
    raw = bytearray(group['raw'])
    meta = group['meta']
    if mutate_page is not None:
        mutate_page(raw, meta)
    if mutate_meta is not None:
        mutate_meta(meta)
    new_meta_bytes = canonical(meta)
    locator_prefix = TAIL.pack(FOOTER_MAGIC, len(new_meta_bytes), 0)[:12]
    crc = zlib.crc32(new_meta_bytes + locator_prefix) & 0xffffffff
    tail = TAIL.pack(FOOTER_MAGIC, len(new_meta_bytes), crc)
    new_raw = bytes(raw[:group['start']]) + new_meta_bytes + tail
    Path(path).write_bytes(new_raw)
    return len(new_raw)


def patch_catalog_size(table, group_id, new_size):
    catalog = Path(table) / 'catalog.csc'
    data = catalog.read_bytes()
    obj = json.loads(data[len(CATALOG_MAGIC):-4].decode('utf-8'))
    generation, schema, refs = obj
    for ref in refs:
        if ref[0] == group_id:
            ref[2] = new_size
    body = CATALOG_MAGIC + json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    catalog.write_bytes(body + struct.pack('<I', zlib.crc32(body) & 0xffffffff))


RESIDUE_NAME = '.group-' + ('b' * 32) + '.pending'


def inject_residue(table):
    residue = Path(table) / RESIDUE_NAME
    residue.write_bytes(b'INTERRUPTED-APPEND-RESIDUE-' + (b'x' * 4096))
    unknown = Path(table) / 'unknown-file'
    unknown.write_bytes(b'unknown preserved file')
    return residue.name


def corrupt_bad_utf8(table, group_id):
    path = Path(table) / f'group-{group_id}.csg'

    def mutate(raw, meta):
        page = meta[4][7][1][0]  # t7, first (only) page of group one
        first, count, offset, length, encoding, checksum = page
        assert encoding == 'raw', f'expected t7 raw page, got {encoding}'
        target = offset + length - 1
        assert raw[target] == 0x80, f'expected final emoji byte 0x80, got {raw[target]:#x}'
        raw[target] = 0xff
        page[5] = zlib.crc32(bytes(raw[offset:offset + length])) & 0xffffffff

    new_size = rebuild_group(path, mutate_page=mutate)
    patch_catalog_size(table, group_id, new_size)


def corrupt_dict_index(table, group_id):
    path = Path(table) / f'group-{group_id}.csg'

    def mutate(raw, meta):
        chosen = None
        for col_index in (0, 2, 4, 6):  # even columns carry the crafted duplicate
            page = meta[4][col_index][1][0]
            if page[4] == 'dict':
                chosen = (col_index, page)
                break
        assert chosen is not None, 'no dictionary page found in group one'
        col_index, page = chosen
        first, count, offset, length, encoding, checksum = page
        assert encoding == 'dict'
        index_pos = offset + length - 1  # trailing index bytes; last index
        raw[index_pos] = 0xff             # 255 >= dictionary entry count
        page[5] = zlib.crc32(bytes(raw[offset:offset + length])) & 0xffffffff

    new_size = rebuild_group(path, mutate_page=mutate)
    patch_catalog_size(table, group_id, new_size)


def corrupt_stats(table, group_id):
    """Length-preserving edit of t7's stored high statistic + footer CRC."""
    path = Path(table) / f'group-{group_id}.csg'
    group = read_group(path)
    meta = group['meta']
    stats = meta[4][7][0]
    nulls, low, high = stats
    new_high = 'f' * 16 + high[16:]
    assert new_high != high
    old_bytes = high.encode('utf-8')
    new_bytes = new_high.encode('utf-8')
    assert len(old_bytes) == len(new_bytes)
    meta_bytes = group['meta_bytes']
    assert meta_bytes.count(old_bytes) == 1, 'stats extremum not uniquely located'
    new_meta_bytes = meta_bytes.replace(old_bytes, new_bytes, 1)
    assert len(new_meta_bytes) == len(meta_bytes)
    tail_prefix = group['raw'][-16:-4]
    crc = zlib.crc32(new_meta_bytes + tail_prefix) & 0xffffffff
    new_raw = (group['raw'][:group['start']] + new_meta_bytes
               + TAIL.pack(FOOTER_MAGIC, group['footer_len'], crc))
    path.write_bytes(new_raw)


# ---------------------------------------------------------------------------
# Phase orchestration
# ---------------------------------------------------------------------------

def worker_spec(work, tag, version_root, mode, table, **extra):
    spec_dir = Path(work) / 'specs'
    spec_dir.mkdir(parents=True, exist_ok=True)
    spec = {'mode': mode, 'version_root': str(version_root), 'table': str(table),
            'out': str(Path(work) / 'results' / f'{tag}.json'), **extra}
    Path(spec['out']).parent.mkdir(parents=True, exist_ok=True)
    spec['_spec_path'] = str(spec_dir / f'{tag}.json')
    return spec


def phase_build_and_expectations(work, frozen_root):
    print('\n== Phase 1: build v1 fixture with frozen append ==')
    data_dir = Path(work) / 'data'
    data_dir.mkdir(parents=True, exist_ok=True)
    b1, b2 = mw.generate_batches()
    schema_path = data_dir / 'schema.json'
    schema_path.write_text(json.dumps(mw.SCHEMA, ensure_ascii=False), encoding='utf-8')
    batch1_path = data_dir / 'batch1.jsonl'
    batch2_path = data_dir / 'batch2.jsonl'
    mw.write_rows_jsonl(batch1_path, b1)
    mw.write_rows_jsonl(batch2_path, b2)
    print(f'  batch1 jsonl {batch1_path.stat().st_size} bytes, batch2 {batch2_path.stat().st_size} bytes')
    expected_all = data_dir / 'expected-all.jsonl'
    mw.write_projected_jsonl(expected_all, mw.project_rows(b1 + b2))
    exp = mw.null_expectations(b1, b2)
    mw.write_projected_jsonl(data_dir / 'expected-t7-null.jsonl', exp['t7_is_null_projection'])
    mw.write_projected_jsonl(data_dir / 'expected-t7-present.jsonl', exp['t7_is_not_null_projection'])
    t0_present = mw.project_rows([r for r in b1 + b2 if r['t0'] is not None], ['t0'])
    mw.write_projected_jsonl(data_dir / 'expected-t0-present.jsonl', t0_present)
    (data_dir / 'first-row.json').write_text(
        json.dumps(b1[0], ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    mw.write_projected_jsonl(data_dir / 'expected-final-2049.jsonl',
                             mw.project_rows(b1 + b2 + [b1[0]]))
    (data_dir / 'expectations.json').write_text(json.dumps(exp, indent=2), encoding='utf-8')

    master = Path(work) / 'master-table'
    if master.exists():
        shutil.rmtree(master)
    spec = worker_spec(work, 'build-master', frozen_root, 'build-master', master,
                       schema=str(schema_path), batches=[str(batch1_path), str(batch2_path)])
    result = run_worker(spec)
    check('frozen append created two groups (generation 2)',
          result.get('ok') and result['appended'][-1]['generation'] == 2
          and [a['rows'] for a in result['appended']] == [256, 1792],
          json.dumps(result.get('appended', result), ensure_ascii=False))
    refs = result['refs']
    group_ids = [ref[0] for ref in refs]
    print(f'  groups: {group_ids}')
    return {'master': master, 'group_ids': group_ids, 'expectations': exp, 'data_dir': data_dir}


def run_query_worker(work, tag, version_root, table, query, expected_path=None,
                      expected_aggregate=None, mode='query-check'):
    extra = {'query': query}
    if expected_path:
        extra['expected'] = str(expected_path)
    if expected_aggregate is not None:
        extra['expected_aggregate'] = expected_aggregate
    spec = worker_spec(work, tag, version_root, mode, table, **extra)
    return run_worker(spec)


def phase_correctness(work, ctx, changed_root):
    print('\n== Phase 2: old-table query correctness (changed version) ==')
    master = ctx['master']
    data_dir = ctx['data_dir']
    exp = ctx['expectations']
    q_all = {'project': mw.COLUMNS}
    r = run_query_worker(work, 'correct-all', changed_root, master, q_all,
                         expected_path=data_dir / 'expected-all.jsonl')
    ok = check('full projection matches 2048 rows value-by-value and reports generation 2',
               r.get('ok') and r.get('rows') == 2048 and r.get('generation') == 2
               and r.get('matched_rows') == 2048, r.get('error', ''))
    ctx['scan_metrics'] = r.get('metrics')

    r = run_query_worker(work, 'correct-t7-null', changed_root, master,
                         {'project': ['t0', 't7'], 'where': [{'column': 't7', 'op': 'is_null'}]},
                         expected_path=data_dir / 'expected-t7-null.jsonl')
    check('t7 is_null projection matches original (1800 rows)',
          r.get('ok') and r.get('rows') == exp['t7_is_null_count'] == 1800, r.get('error', ''))

    r = run_query_worker(work, 'correct-t7-present', changed_root, master,
                         {'project': ['t7'], 'where': [{'column': 't7', 'op': 'is_not_null'}]},
                         expected_path=data_dir / 'expected-t7-present.jsonl')
    check('t7 is_not_null projection matches original (248 rows)',
          r.get('ok') and r.get('rows') == exp['t7_is_not_null_count'] == 248, r.get('error', ''))

    r = run_query_worker(work, 'correct-count-t0-null', changed_root, master,
                         {'aggregate': [{'op': 'count'}],
                          'where': [{'column': 't0', 'op': 'is_null'}]},
                         expected_aggregate=[exp['t0_is_null_count']])
    check('count(*) with t0 is_null == 9', r.get('ok') and r.get('aggregate') == [9],
          f"{r.get('aggregate')} {r.get('error','')}")

    r = run_query_worker(work, 'correct-count-t0-present', changed_root, master,
                         {'aggregate': [{'op': 'count', 'column': 't0'}],
                          'where': [{'column': 't0', 'op': 'is_not_null'}]},
                         expected_aggregate=[exp['t0_is_not_null_count']])
    check('count(t0) with t0 is_not_null == 2039',
          r.get('ok') and r.get('aggregate') == [2039], f"{r.get('aggregate')} {r.get('error','')}")

    r = run_query_worker(work, 'correct-count-all', changed_root, master,
                         {'aggregate': [{'op': 'count'}, {'op': 'count', 'column': 't7'}]},
                         expected_aggregate=[2048, 248])
    check('aggregate counts over all rows == [2048, 248]',
          r.get('ok') and r.get('aggregate') == [2048, 248], f"{r.get('aggregate')} {r.get('error','')}")

    # Iterator close must release file descriptors / temp resources.
    close_copy = copy_table(master, Path(work) / 'close-table')
    spec = worker_spec(work, 'close-scan', changed_root, 'scan-close', close_copy,
                       query=q_all, close_after=5)
    r = run_worker(spec)
    check('closing scan iterator after 5 rows succeeds and leaks no table fds',
          r.get('ok') and r.get('open_table_fds') == []
          and not (close_copy / RESIDUE_NAME).exists(),
          f"ok={r.get('ok')} fds={r.get('open_table_fds')} error={r.get('error')}")
    return ok


def phase_memory_ab(work, ctx, frozen_root, changed_root):
    print('\n== Phase 3: tracemalloc A/B (1 warmup + 3 measured each) ==')
    master = ctx['master']
    data_dir = ctx['data_dir']
    q_all = {'project': mw.COLUMNS}
    report = {}
    all_temp_ok = True
    temp_peaks = []
    for version_name, version_root in (('frozen', frozen_root), ('changed', changed_root)):
        report[version_name] = {}
        for op in ('scan', 'recover'):
            tag_prefix = f'ab-{version_name}-{op}'
            peaks = {'warmup': None, 'measured': []}
            page_info = None
            for round_index in range(WARMUP + MEASURED):
                kind = 'warmup' if round_index == 0 else f'measured-{round_index}'
                table = copy_table(master, Path(work) / 'rounds' / f'{tag_prefix}-{kind}' / 'table')
                tag = f'{tag_prefix}-{kind}'
                if op == 'scan':
                    spec = worker_spec(work, tag, version_root, 'scan', table,
                                       query=q_all, expected=str(data_dir / 'expected-all.jsonl'))
                else:
                    spec = worker_spec(work, tag, version_root, 'recover', table)
                result = run_worker(spec)
                temp_peaks.append({'tag': tag, 'temp_peak_bytes': result.get('temp_peak_bytes'),
                                   'peak_bytes': result.get('peak_bytes')})
                if not result.get('ok'):
                    check(f'{tag} worker succeeded', False, result.get('error', ''))
                    peaks['measured'].append(None)
                    continue
                if result.get('temp_peak_bytes', 0) > TEMP_LIMIT:
                    all_temp_ok = False
                if op == 'scan':
                    page_info = result.get('metrics')
                    if result.get('open_table_fds'):
                        check(f'{tag} no leaked fds', False, str(result['open_table_fds']))
                if round_index == 0:
                    peaks['warmup'] = result['peak_bytes']
                else:
                    peaks['measured'].append(result['peak_bytes'])
                print(f'  {tag}: tracemalloc peak={result["peak_bytes"] / 1048576:.3f} MiB '
                      f'temp={result["temp_peak_bytes"]} B'
                      + (f' pages={page_info["pages_read"]} bytes={page_info["page_bytes"]}'
                         if op == 'scan' else f' removed={result.get("removed")}'))
            measured = [p for p in peaks['measured'] if p is not None]
            median = sorted(measured)[len(measured) // 2] if measured else None
            peaks['median'] = median
            report[version_name][op] = peaks
            if op == 'scan':
                report[version_name]['scan_pages'] = page_info
    frozen_scan_median = report['frozen']['scan']['median']
    frozen_rec_median = report['frozen']['recover']['median']
    scan_ratios = [p / frozen_scan_median for p in report['changed']['scan']['measured']]
    rec_ratios = [p / frozen_rec_median for p in report['changed']['recover']['measured']]
    scan_gate = all(p <= RATIO_LIMIT * frozen_scan_median for p in report['changed']['scan']['measured'])
    rec_gate = all(p <= RATIO_LIMIT * frozen_rec_median for p in report['changed']['recover']['measured'])
    frozen_pages = report['frozen'].get('scan_pages') or {}
    changed_pages = report['changed'].get('scan_pages') or {}
    page_gate = (changed_pages.get('pages_read', 1 << 60) <= frozen_pages.get('pages_read', 0)
                 and changed_pages.get('page_bytes', 1 << 60) <= frozen_pages.get('page_bytes', 0))
    check('scan: every changed peak <= 50% of frozen median '
          f'(frozen median {frozen_scan_median} B; ratios {[round(r, 3) for r in scan_ratios]})',
          scan_gate and len(report['changed']['scan']['measured']) == MEASURED)
    check('recover: every changed peak <= 50% of frozen median '
          f'(frozen median {frozen_rec_median} B; ratios {[round(r, 3) for r in rec_ratios]})',
          rec_gate and len(report['changed']['recover']['measured']) == MEASURED)
    check('full projection source page reads/bytes not higher than frozen '
          f'(frozen {frozen_pages.get("pages_read")} pages/{frozen_pages.get("page_bytes")} B; '
          f'changed {changed_pages.get("pages_read")}/{changed_pages.get("page_bytes")})', page_gate)
    check('all A/B runs keep new temporary file peak <= 4 MiB '
          f'(max {max(t["temp_peak_bytes"] or 0 for t in temp_peaks)} B)', all_temp_ok)
    report['gates'] = {'scan_ratios': scan_ratios, 'recover_ratios': rec_ratios,
                       'scan_gate': scan_gate, 'recover_gate': rec_gate, 'page_gate': page_gate,
                       'temp_gate': all_temp_ok, 'temp_peaks': temp_peaks}
    return report


def phase_corruption(work, ctx, changed_root):
    print('\n== Phase 4: bad page rejection and evidence retention ==')
    master = ctx['master']
    g1 = ctx['group_ids'][0]
    results = {}
    scenarios = [
        # name, corruptor, error marker, narrow query touching only intact pages
        ('bad-utf8', corrupt_bad_utf8, "'utf-8' codec",
         {'project': ['t0'], 'where': [{'column': 't0', 'op': 'is_not_null'}]},
         'expected-t0-present.jsonl', 2039),
        ('dict-index', corrupt_dict_index, 'invalid dictionary index',
         {'project': ['t7'], 'where': [{'column': 't7', 'op': 'is_not_null'}]},
         'expected-t7-present.jsonl', 248),
        ('stats-mismatch', corrupt_stats, 'statistics mismatch', None, None, None),
    ]
    for name, corruptor, marker, narrow_query, narrow_file, narrow_rows in scenarios:
        table = copy_table(master, Path(work) / 'corrupt' / name / 'table')
        inject_residue(table)
        corruptor(table, g1)
        before = dir_hashes(table)
        residue_exists_before = (table / RESIDUE_NAME).exists()

        if name in ('bad-utf8', 'dict-index'):
            spec = worker_spec(work, f'corrupt-{name}-scan', changed_root,
                               'scan-expect-error', table,
                               query={'project': mw.COLUMNS}, expect_error_marker=marker)
            sr = run_worker(spec)
            check(f'{name}: full scan errors before first row (marker {marker!r})',
                  sr.get('ok') and sr.get('delivered_before_error') == 0,
                  sr.get('error', ''))
            # Narrow selective query that never touches the damaged page still works.
            nr = run_query_worker(work, f'corrupt-{name}-narrow', changed_root, table,
                                 narrow_query, expected_path=ctx['data_dir'] / narrow_file)
            check(f'{name}: narrow selective query on an intact column returns {narrow_rows} rows',
                  nr.get('ok') and nr.get('rows') == narrow_rows, nr.get('error', ''))
            results[name + '_scan'] = {'error': sr.get('error')}

        spec = worker_spec(work, f'corrupt-{name}-recover', changed_root,
                           'recover-expect-error', table, expect_error_marker=marker)
        rr = run_worker(spec)
        check(f'{name}: recover rejects the damaged group', rr.get('ok'), rr.get('error', ''))
        after = dir_hashes(table)
        check(f'{name}: failed recover preserves active data and interrupt residue',
              (table / RESIDUE_NAME).exists() and residue_exists_before and before == after
              and (table / 'catalog.csc').exists()
              and len(list(table.glob('group-*.csg'))) == 2,
              f'residue={(table / RESIDUE_NAME).exists()} hashes_changed={before != after}')
        results[name] = {'scan_error': results.get(name + '_scan', {}).get('error'),
                         'recover_error': rr.get('error'),
                         'residue_retained': (table / RESIDUE_NAME).exists()}
    return results


def phase_continuation(work, ctx, changed_root, frozen_root):
    print('\n== Phase 5: repair, residue cleanup, append and generation-3 rescan ==')
    master = ctx['master']
    g1 = ctx['group_ids'][0]
    data_dir = ctx['data_dir']
    table = copy_table(master, Path(work) / 'continue' / 'table')
    residue = inject_residue(table)
    corrupt_stats(table, g1)
    before = dir_hashes(table)

    spec = worker_spec(work, 'continue-recover-fail', changed_root,
                       'recover-expect-error', table, expect_error_marker='statistics mismatch')
    rr = run_worker(spec)
    check('continued copy: recover rejects corrupted stats and keeps residue',
          rr.get('ok') and (table / residue).exists() and dir_hashes(table) == before,
          rr.get('error', ''))

    # Restore the damaged referenced group to its original bytes (catalog untouched
    # because the stats corruption was length-preserving).
    shutil.copyfile(master / f'group-{g1}.csg', table / f'group-{g1}.csg')
    check('restored group bytes match pristine frozen-created group',
          sha256_file(table / f'group-{g1}.csg') == sha256_file(master / f'group-{g1}.csg'))

    spec = worker_spec(work, 'continue-recover-ok', changed_root, 'recover', table)
    rec = run_worker(spec)
    check('ordinary recover after repair succeeds and removes the interrupt residue',
          rec.get('ok') and residue in (rec.get('removed') or [])
          and not (table / residue).exists() and rec.get('generation') == 2,
          json.dumps(rec.get('recover', rec), ensure_ascii=False))

    spec = worker_spec(work, 'continue-append-scan', changed_root, 'continue-flow', table,
                       first_row_json=str(data_dir / 'first-row.json'),
                       final_expected=str(data_dir / 'expected-final-2049.jsonl'))
    flow = run_worker(spec)
    check('append batch-one first row then reopen full scan returns 2049 rows, generation 3',
          flow.get('ok') and flow.get('rows') == 2049 and flow.get('generation') == 3
          and flow.get('csg_files') == 3
          and flow.get('append', {}).get('generation') == 3,
          flow.get('error', ''))

    # Cross-version readability: the frozen reader must also see generation 3.
    r = run_query_worker(work, 'continue-frozen-rescan', frozen_root, table,
                        {'project': mw.COLUMNS},
                        expected_path=data_dir / 'expected-final-2049.jsonl')
    check('frozen version can read the changed-appended generation-3 table (2049 rows)',
          r.get('ok') and r.get('rows') == 2049 and r.get('generation') == 3, r.get('error', ''))
    return {'recover': rec.get('recover'), 'flow': {k: flow.get(k) for k in
            ('append', 'rows', 'generation', 'csg_files')},
            'frozen_rescan_ok': r.get('ok')}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', nargs='?', default='all', choices=['all', 'worker'])
    parser.add_argument('--spec')
    parser.add_argument('--work', default=os.environ.get('CSC_MEM_WORK', '/tmp/csc-memory-regression'))
    parser.add_argument('--frozen-root', default=str(FROZEN_ROOT))
    parser.add_argument('--keep', action='store_true')
    args = parser.parse_args(argv)

    if args.command == 'worker':
        return worker_main(args.spec)

    frozen_root = Path(args.frozen_root)
    work = Path(args.work)
    if work.exists() and not args.keep:
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)
    started = time.time()
    print(f'Work directory: {work}')
    print(f'Python: {sys.executable} ({platform.python_version()})')
    print(f'cgroup: {cgroup_limits()}')
    print(f'Frozen root: {frozen_root}')
    if not (frozen_root / 'columnar_scan_store' / '__init__.py').exists():
        print(f'FATAL: frozen package not found under {frozen_root}', file=sys.stderr)
        return 2

    report = {'kind': 'csc-streaming-memory-regression-v1',
              'started_at': time.strftime('%Y-%m-%dT%H:%M:%S'),
              'environment': environment_info(frozen_root),
              'parameters': {'seed': mw.SEED, 'batch1_rows': mw.BATCH1_ROWS,
                             'batch2_rows': mw.BATCH2_ROWS, 'warmup': WARMUP,
                             'measured': MEASURED, 'ratio_limit': RATIO_LIMIT,
                             'temp_limit_bytes': TEMP_LIMIT},
              'checks': CHECKS}
    changed_root = ROOT
    try:
        ctx = phase_build_and_expectations(work, frozen_root)
        phase_correctness(work, ctx, changed_root)
        report['ab'] = phase_memory_ab(work, ctx, frozen_root, changed_root)
        report['corruption'] = phase_corruption(work, ctx, changed_root)
        report['continuation'] = phase_continuation(work, ctx, changed_root, frozen_root)
    except Exception as exc:
        import traceback
        traceback.print_exc()
        report['fatal'] = str(exc)
        check('regression execution', False, str(exc))

    report['checks'] = CHECKS
    report['all_passed'] = all(c['passed'] for c in CHECKS)
    report['elapsed_seconds'] = round(time.time() - started, 2)
    report_path = work / 'report.json'
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'\n== Summary: {sum(c["passed"] for c in CHECKS)}/{len(CHECKS)} checks passed '
          f'({report["elapsed_seconds"]}s) ==')
    print(f'Report: {report_path}')
    return 0 if report['all_passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
