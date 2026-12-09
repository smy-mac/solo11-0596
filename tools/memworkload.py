"""Exact deterministic workload for the streaming-memory regression.

The data shape is fixed by the task specification:

* schema is eight nullable text columns ``t0``..``t7``;
* a single ``random.Random(64109)`` instance produces both batches;
* every non-null value is a zero-padded 16 lowercase hex digits (one 64-bit
  draw) + 880 lowercase ``a`` + one ``😀`` (900 UTF-8 bytes total);
* batch one has 256 rows generated row-major / column-major; cell ``(i, j)``
  is null exactly when ``(i + j) % 31 == 0`` and then no random number is
  drawn; afterwards the last row's ``t0,t2,t4,t6`` are copied from row 254;
* batch two has 1792 rows with only ``t0`` populated, continuing the same
  generator (one draw per row).

This module only prepares Python objects / JSONL files; it never touches the
measurement window of the memory harness.
"""
import json
import random
from pathlib import Path

SEED = 64109
COLUMNS = [f't{i}' for i in range(8)]
SCHEMA = [{'name': name, 'type': 'text', 'nullable': True} for name in COLUMNS]
BATCH1_ROWS = 256
BATCH2_ROWS = 1792
TAIL_A = 'a' * 880
EMOJI = '😀'
VALUE_UTF8_LEN = 16 + len(TAIL_A.encode('utf-8')) + len(EMOJI.encode('utf-8'))  # 900


def make_value(rng):
    """One specified non-null text value; consumes exactly one 64-bit draw."""
    return f'{rng.getrandbits(64):016x}' + TAIL_A + EMOJI


def generate_batches(seed=SEED):
    """Return ``(batch1, batch2)`` built from one shared Random instance."""
    rng = random.Random(seed)
    batch1 = []
    for i in range(BATCH1_ROWS):
        row = {}
        for j, name in enumerate(COLUMNS):
            if (i + j) % 31 == 0:
                row[name] = None
            else:
                row[name] = make_value(rng)
        batch1.append(row)
    # Crafted duplicate values in the final row (even columns only).
    for name in ('t0', 't2', 't4', 't6'):
        batch1[-1][name] = batch1[-2][name]
    batch2 = []
    for _ in range(BATCH2_ROWS):
        row = {name: None for name in COLUMNS}
        row['t0'] = make_value(rng)
        batch2.append(row)
    return batch1, batch2


def all_rows(batch1, batch2):
    return batch1 + batch2


def project_rows(rows, columns=COLUMNS):
    return [[row[name] for name in columns] for row in rows]


def write_jsonl(path, rows, columns=COLUMNS):
    """Write dict rows as compact JSONL, projecting ``columns`` per line."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='\n') as out:
        for row in rows:
            out.write(json.dumps([row[name] for name in columns],
                                 ensure_ascii=False, separators=(',', ':')) + '\n')
    return path


def write_projected_jsonl(path, projected_rows):
    """Write already-projected rows (lists of values) as compact JSONL arrays."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='\n') as out:
        for row in projected_rows:
            out.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')
    return path


def write_rows_jsonl(path, rows):
    """Write full row dicts as compact JSONL suitable for ``Store.append``."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='\n') as out:
        for row in rows:
            out.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')
    return path


def null_expectations(batch1, batch2):
    """Expected projected/count results for the null-predicate checks."""
    rows = all_rows(batch1, batch2)
    t7_null = [[r['t0'], r['t7']] for r in rows if r['t7'] is None]
    t7_present = [[r['t7']] for r in batch1 if r['t7'] is not None]
    t0_null_count = sum(1 for r in rows if r['t0'] is None)
    t0_present_count = sum(1 for r in rows if r['t0'] is not None)
    t7_null_count = len(t7_null)
    t7_present_count = len(t7_present)
    return {
        't7_is_null_projection': t7_null,
        't7_is_not_null_projection': t7_present,
        't0_is_null_count': t0_null_count,
        't0_is_not_null_count': t0_present_count,
        't7_is_null_count': t7_null_count,
        't7_is_not_null_count': t7_present_count,
        'total_rows': len(rows),
        'batch1_t0_nulls': sum(1 for r in batch1 if r['t0'] is None),
        'batch1_t7_nulls': sum(1 for r in batch1 if r['t7'] is None),
    }


if __name__ == '__main__':
    b1, b2 = generate_batches()
    print(f'batch1={len(b1)} batch2={len(b2)} value_utf8_len={VALUE_UTF8_LEN}')
    print('row0:', {k: (v[:20] + '...' if isinstance(v, str) else v) for k, v in b1[0].items()})
    print('row255 t0 == row254 t0:', b1[255]['t0'] == b1[254]['t0'])
    print('expectations:', null_expectations(b1, b2))
