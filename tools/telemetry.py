"""Exact device-telemetry workload and shared upgrade-regression helpers.

The load in the task is generated exactly once with a single
``random.Random(61729)`` generator and the mandated call order:

* batch b, interval 1 (rows 0..255): four 64-row blocks cycling the four
  state values, starting at state ``b % 4``;
* interval 2 (rows 256..511): one ``rng.randrange(4)`` per row choosing a
  state index;
* interval 3 (rows 512..767): same deterministic cycle and start as
  interval 1;
* interval 4 (rows 768..1023): one full-int64
  ``rng.randrange(-2**63, 2**63)`` per row;
* afterwards ``reading`` is forced to ``None`` wherever ``seq % 31 == 0``
  (including ``seq == 0``).

Reproducing this recipe with the frozen v1 writer totals exactly 234917
logical directory bytes for 24 batches, matching the task statement.
"""
from __future__ import annotations

import importlib
import json
import os
import random
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SCHEMA = [
    {'name': 'seq', 'type': 'int', 'nullable': False},
    {'name': 'reading', 'type': 'int', 'nullable': True},
]
STATE_VALUES = [-9223372036854775808, 9223372036854775807,
                3141592653589793, -2718281828459045]
SEED = 61729
BATCHES = 24
ROWS_PER_BATCH = 1024
WINDOW = 256
STATE_BLOCK = 64
BYTE_BUDGET_LIMIT = 110_000
PAGE_READ_LIMIT = 4_000
FROZEN_BASELINE_BYTES = 234_917
# Golden aggregate for batch 2 (seq 1024..2047) after the seq%31 null rule,
# produced by the independent frozen v1 run of this exact recipe.
BATCH2_NONNULL_ROWS = 991
BATCH2_SUM = -299534478854059599937


def build_workload():
    """Materialize all 24 batches with one shared RNG, in mandated order."""
    rng = random.Random(SEED)
    batches = []
    for batch in range(BATCHES):
        readings = [0] * ROWS_PER_BATCH
        start_state = batch % 4
        for i in range(0, WINDOW):
            readings[i] = STATE_VALUES[(start_state + i // STATE_BLOCK) % 4]
        for i in range(WINDOW, 2 * WINDOW):
            readings[i] = STATE_VALUES[rng.randrange(4)]
        for i in range(2 * WINDOW, 3 * WINDOW):
            local = i - 2 * WINDOW
            readings[i] = STATE_VALUES[(start_state + local // STATE_BLOCK) % 4]
        for i in range(3 * WINDOW, 4 * WINDOW):
            readings[i] = rng.randrange(-(1 << 63), 1 << 63)
        rows = []
        for i, value in enumerate(readings):
            seq = batch * ROWS_PER_BATCH + i
            if seq % 31 == 0:
                value = None
            rows.append({'seq': seq, 'reading': value})
        batches.append(rows)
    return batches


def expected_all_rows(workload):
    return [row for batch in workload for row in batch]


def batch2_readings(workload):
    return [row['reading'] for row in workload[1]]


def batch2_filtered(workload):
    """Batch-2 rows satisfying seq in [1024, 2047] and reading non-null."""
    return [row for row in workload[1] if row['reading'] is not None]


def batch2_aggregate(workload):
    filtered = batch2_filtered(workload)
    values = [row['reading'] for row in filtered]
    return len(filtered), len(values), sum(values)


_frozen = None


def frozen_store():
    """Import the verbatim frozen v1 snapshot under its own package name."""
    global _frozen
    if _frozen is None:
        import frozen_css  # noqa: F401  (ROOT on sys.path)
        _frozen = importlib.import_module('frozen_css')
    return _frozen


def modified_store():
    return importlib.import_module('columnar_scan_store')


def logical_bytes(directory):
    """Sum logical lengths of every regular file in the table directory."""
    total = 0
    parts = {}
    for path in sorted(Path(directory).iterdir()):
        if path.is_file() and not path.is_symlink():
            size = path.stat().st_size
            parts[path.name] = size
            total += size
    return total, parts


def _group_evidence(directory, group):
    """Hash the just-published first-batch group so upgrade can prove its bytes never change."""
    import hashlib
    path = Path(directory) / f'group-{group}.csg'
    return {'batch0_group': group, 'batch0_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
            'batch0_size': path.stat().st_size}


def build_round(directory, workload, *, version):
    """Write one protocol round.

    ``version='frozen'``: frozen v1 writes all 24 batches.
    ``version='upgraded'``: frozen v1 writes batch 1; the upgraded build
    appends batches 2..24 onto that untouched old group.

    Returns ``(package, reopened_store, evidence)`` where evidence records
    the frozen batch-1 group hash immediately after its publication.
    """
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    frozen = frozen_store()
    if version == 'frozen':
        store = frozen.Store(directory)
        store.init(SCHEMA)
        first = store.append(workload[0])
        assert first['generation'] == 1
        evidence = _group_evidence(directory, first['group'])
        for index in range(1, BATCHES):
            info = store.append(workload[index])
            assert info['generation'] == index + 1
        return frozen, frozen.Store(directory), evidence
    if version == 'upgraded':
        old = frozen.Store(directory)
        old.init(SCHEMA)
        first = old.append(workload[0])
        assert first['generation'] == 1
        evidence = _group_evidence(directory, first['group'])
        upgraded = modified_store()
        store = upgraded.Store(directory)
        for index in range(1, BATCHES):
            info = store.append(workload[index])
            assert info['generation'] == index + 1
        return upgraded, upgraded.Store(directory), evidence
    raise ValueError(version)


def collect(store, query):
    rows = []
    done = None
    for record in store.scan(query):
        if 'row' in record:
            rows.append(record['row'])
        else:
            done = record
    return rows, done


def full_projection_query():
    return {'project': ['seq', 'reading']}


def batch2_reading_query():
    return {'project': ['reading'],
            'where': [{'column': 'seq', 'op': 'range', 'min': 1024, 'max': 2047}]}


def batch2_notnull_query():
    return {'project': ['seq', 'reading'],
            'where': [{'column': 'seq', 'op': 'range', 'min': 1024, 'max': 2047},
                      {'column': 'reading', 'op': 'is_not_null'}]}


def batch2_aggregate_query():
    return {'aggregate': [{'op': 'count'},
                          {'op': 'count', 'column': 'reading'},
                          {'op': 'sum', 'column': 'reading'}],
            'where': [{'column': 'seq', 'op': 'range', 'min': 1024, 'max': 2047},
                      {'column': 'reading', 'op': 'is_not_null'}]}


def make_work_root(prefix='telemetry-regression-'):
    return Path(tempfile.mkdtemp(prefix=prefix))


def remove_work_root(root):
    shutil.rmtree(root, ignore_errors=True)


def cgroup_limits():
    limits = {}
    for name in ('cpu.max', 'memory.max'):
        try:
            limits[name] = Path('/sys/fs/cgroup', name).read_text().strip()
        except OSError:
            try:
                limits[name] = Path('/sys/fs', 'cgroup', name).read_text().strip()
            except OSError:
                limits[name] = 'unknown'
    return limits


def fs_kind(directory):
    try:
        stat = os.statvfs(directory)
        return f'fstype-id=0x{stat.f_flag & 0xFFFF:x}'
    except OSError:
        return 'unknown'


def json_line(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
