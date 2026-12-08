"""Fixtures and framed-stream builders for the v1 import regression.

Everything here uses the repository's own deterministic workload
(``tools.generate``, seed 64109) and the production v1 format constants.
The helpers can build groups with a chosen page encoding (so the headline
batch-0 ``key`` first window is sent as a legal raw page even though the
writer would normally choose delta) and can re-seal outer integrity checksums
around a mutated page payload or altered statistics.
"""
import json
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from columnar_scan_store.format import (  # noqa: E402
    HEADER, META, TAIL, WINDOW, canonical, crc, digest, encode, parse, require,
    stat,
)
from tools.generate import SCHEMA, SEED, SIZE, batch  # noqa: E402

SCENARIO_SEED = SEED
SCENARIO_GROUPS = 24
IMPORT_CAP_BYTES = 2359296


def group_id(index):
    """Deterministic 32-lowercase-hex group identity for stream record ``index``."""
    return f'{index:032x}'


def frame(record):
    return struct.pack('<I', len(record)) + record


def end_marker():
    return struct.pack('<I', 0)


def build_stream(groups, *, with_end=True):
    return b''.join(frame(group) for group in groups) + (end_marker() if with_end else b'')


def write_batch_jsonl(path, group, seed=SCENARIO_SEED):
    path = Path(path)
    with path.open('w', encoding='utf-8') as handle:
        for row in batch(group, seed):
            handle.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')
    return path


def _bitmap_and_present(values):
    bitmap = bytearray((len(values) + 7) // 8)
    present = []
    for i, value in enumerate(values):
        if value is not None:
            bitmap[i // 8] |= 1 << (i % 8)
            present.append(value)
    return bytes(bitmap), present


def pack_text_value(value):
    data = value.encode('utf-8')
    return struct.pack('<H', len(data)) + data


def force_payload(window, col, encoding):
    """Encode one 256-row window with an explicitly requested legal encoding."""
    bitmap, present = _bitmap_and_present(window)
    if encoding == 'empty':
        require(not present, 'empty encoding requires an all-null page')
        return bitmap
    if col['type'] == 'int':
        if encoding == 'raw':
            return bitmap + struct.pack(f'<{len(present)}q', *present)
        if encoding == 'delta':
            base = min(present)
            width = (max(present) - base).bit_length()
            size = (len(present) * width + 7) // 8
            bits = sum((value - base) << (i * width) for i, value in enumerate(present))
            return bitmap + struct.pack('<qB', base, width) + bits.to_bytes(size, 'little')
        raise ValueError(f'unsupported int encoding {encoding}')
    if encoding == 'raw':
        return bitmap + b''.join(pack_text_value(value) for value in present)
    if encoding == 'dict':
        keys = list(dict.fromkeys(present))
        index = {value: i for i, value in enumerate(keys)}
        encoded = (struct.pack('<H', len(keys))
                   + b''.join(pack_text_value(key) for key in keys)
                   + bytes(index[value] for value in present))
        return bitmap + encoded
    raise ValueError(f'unsupported text encoding {encoding}')


def build_group_bytes(schema, rows, gid, force=None):
    """Build a complete v1 group, optionally forcing ``(column, start)`` pages."""
    force = force or {}
    result = bytearray(HEADER)
    columns = []
    for col in schema:
        values = [row[col['name']] for row in rows]
        pages = []
        for start in range(0, len(rows), WINDOW):
            window = values[start:start + WINDOW]
            forced = force.get((col['name'], start))
            if forced is None:
                encoding, payload = encode(window, col['type'])
            else:
                encoding = forced
                payload = force_payload(window, col, forced)
            pages.append([start, len(window), len(result), len(payload),
                          encoding, crc(payload)])
            result.extend(payload)
        columns.append([stat(values), pages])
    metadata = canonical([1, gid, digest(canonical(schema)), len(rows), columns])
    result.extend(metadata)
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(metadata))
    result.extend(locator + struct.pack('<I', crc(metadata + locator)))
    require(len(metadata) <= META and len(result) <= 8 << 20, 'fixture group exceeds limits')
    return bytes(result)


def scenario_group_bytes(count=SCENARIO_GROUPS, seed=SCENARIO_SEED, raw_key_first=True):
    """The exact acceptance stream records: batches 0..count-1, one group each.

    Batch 0's ``key`` first 256-row window is emitted as a legal raw int page
    with identical logical values (the production encoder would choose delta).
    """
    groups = []
    for g in range(count):
        rows = list(batch(g, seed))
        force = {('key', 0): 'raw'} if raw_key_first and g == 0 else None
        groups.append(build_group_bytes(SCHEMA, rows, group_id(g), force=force))
    return groups


def reseal(data, *, page_mutator=None, stats_mutator=None):
    """Rebuild a group's footer/tail after in-place payload or stat changes.

    Page payload lengths must stay unchanged when a page is mutated (offsets
    and lengths in the footer are preserved); page CRCs and the footer CRC are
    recomputed so that every outer integrity check remains valid.
    """
    size = len(data)
    magic, metadata_length, _old_checksum = TAIL.unpack(data[-TAIL.size:])
    require(magic == b'CSFOOT\x01\x00', 'not a v1 group')
    start = size - TAIL.size - metadata_length
    meta = parse(data[start:start + metadata_length])
    require(isinstance(meta, list) and len(meta) == 5, 'invalid footer')
    columns = meta[4]
    payloads = []
    for ci, (stats, pages) in enumerate(columns):
        if stats_mutator is not None:
            columns[ci][0] = stats_mutator(ci, list(stats))
        for pi, page in enumerate(pages):
            _first, count, offset, length, encoding, _checksum = page
            payload = bytearray(data[offset:offset + length])
            if page_mutator is not None:
                payload = bytearray(page_mutator(ci, pi, page, bytes(payload)))
                require(len(payload) == length, 'page mutation changed payload length')
            page[5] = crc(bytes(payload))
            payloads.append(bytes(payload))
    metadata = canonical(meta)
    result = bytearray(HEADER)
    result.extend(b''.join(payloads))
    result.extend(metadata)
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(metadata))
    result.extend(locator + struct.pack('<I', crc(metadata + locator)))
    return bytes(result)


def illegal_page_group(data, *, col_index=0, page_index=0, width=65):
    """Return a re-sealed group whose target delta page has an illegal width.

    The frame length, header, page CRC and footer CRC all stay correct; only
    the encoded page data is illegal (delta width outside 0..64 / length rule).
    """
    def mutate(ci, pi, page, payload):
        if ci == col_index and pi == page_index and page[4] == 'delta':
            bitmap_size = (page[1] + 7) // 8
            corrupted = bytearray(payload)
            corrupted[bitmap_size + 8] = width  # byte after int64 base
            return bytes(corrupted)
        return payload

    return reseal(data, page_mutator=mutate)


def stats_mismatch_group(data, *, col_index=0, amount=1000):
    """Return a re-sealed group that decodes fully but lies about its max."""
    def mutate_stats(ci, stats):
        if ci == col_index and stats[2] is not None:
            return [stats[0], stats[1], stats[2] + amount]
        return stats

    return reseal(data, stats_mutator=mutate_stats)


def expected_rows(normal_groups=(), import_count=SCENARIO_GROUPS, seed=SCENARIO_SEED):
    """Logical row order after the acceptance commit: normal appends first."""
    rows = []
    for group in normal_groups:
        rows.extend(batch(group, seed))
    for group in range(import_count):
        rows.extend(batch(group, seed))
    return rows


def row_fingerprint(row, names):
    return json.dumps([row[name] for name in names], ensure_ascii=False,
                      separators=(',', ':')).encode('utf-8') + b'\n'
