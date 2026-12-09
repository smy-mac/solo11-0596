"""Craft checksum-valid but byte-illegal pages on independent table copies.

Every mutation re-signs the page CRC, the group footer CRC/tail and the
catalog CRC (and updates declared lengths/offsets/sizes), so the outer
directory stays readable and every integrity check verifies. The point is
to exercise the decoder's content validation and row-bounded expansion.
"""
from __future__ import annotations

import os
import shutil
import struct
import uuid
from pathlib import Path

from .telemetry import STATE_VALUES, modified_store


def batch2_ref(store):
    """Batch 2 is refs[1] in the 24-batch upgrade protocol (seq 1024..2047)."""
    schema, refs, _ = store._read_catalog()
    return schema, refs[1]


def batch2_group_path(directory, ref):
    return Path(directory) / f'group-{ref[0]}.csg'


def load_group_layout(store, schema, ref):
    path = batch2_group_path(store.directory, ref)
    with store._group(schema, ref) as (file, columns, _metadata):
        size = os.fstat(file.fileno()).st_size
        file.seek(0)
        raw = file.read(size)
    pages = {}
    for ci, (_stats, entries) in enumerate(columns):
        for pi, page in enumerate(entries):
            first, count, offset, length, encoding, checksum = page
            pages[(ci, pi)] = raw[offset:offset + length]
    return path, raw, columns, pages


def atomic_write(path, data):
    path = Path(path)
    tmp = path.with_name(f'.{path.name}.mut-{uuid.uuid4().hex[:8]}.tmp')
    with open(tmp, 'wb') as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def rewrite_group(path, schema, ref, columns, pages, *, stats_override=None):
    """Rebuild a group file from (possibly mutated) page payloads."""
    css = modified_store()
    group_id, rows, _size = ref
    result = bytearray(css.format.HEADER)
    position = len(css.format.HEADER)
    new_columns = []
    for ci, (stats, entries) in enumerate(columns):
        if stats_override is not None and ci == 1:
            stats = stats_override
        new_entries = []
        for pi, page in enumerate(entries):
            first, count, _offset, _length, encoding, _checksum = page
            payload = pages[(ci, pi)]
            offset = position
            length = len(payload)
            checksum = css.crc(payload)
            result.extend(payload)
            position += length
            new_entries.append([first, count, offset, length, encoding, checksum])
        new_columns.append([list(stats), new_entries])
    metadata = css.canonical([1, group_id, css.format.digest(css.canonical(schema)), rows, new_columns])
    result.extend(metadata)
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(metadata))
    result.extend(locator)
    result.extend(struct.pack('<I', css.crc(metadata + locator)))
    atomic_write(path, bytes(result))
    return bytes(result), new_columns


def rewrite_catalog(directory, schema, refs):
    css = modified_store()
    data = css.catalog_bytes(schema, refs)
    atomic_write(Path(directory) / css.MANIFEST, data)
    return data


def updated_refs_with_size(refs, group_id, new_size):
    return [[group, rows, new_size if group == group_id else size]
            for group, rows, size in refs]


def mutate_reading_window0(copy_dir, kind):
    """Mutate batch-2 reading page 0 (the optimized 'rle' state-cycle page).

    Returns a dict describing the mutation for the regression report.
    """
    copy_dir = Path(copy_dir)
    store = modified_store().Store(copy_dir)
    schema, ref = batch2_ref(store)
    path, raw, columns, pages = load_group_layout(store, schema, ref)
    target_key = (1, 0)
    original = pages[target_key]
    entry = columns[1][1][0]
    encoding = entry[4]
    assert encoding in ('rle', 'pdict', 'seq'), f'unexpected optimized encoding {encoding}'
    assert len(original) < 512, f'target page was not shrunk: {len(original)}'

    if kind == 'truncate':
        mutated = original[:max(8, len(original) // 2)]
        detail = f'truncated {len(original)} -> {len(mutated)} payload bytes'
    elif kind == 'extra':
        mutated = original + b'\x00' * 16
        detail = f'appended 16 extra bytes ({len(original)} -> {len(mutated)})'
    elif kind == 'overclaim':
        # Keep the original validity bitmap but declare one run of 1000
        # values although the page entry declares only 256 rows.
        bitmap = original[:(entry[1] + 7) // 8]
        body = (struct.pack('<H', 1)
                + struct.pack('<q', STATE_VALUES[0])
                + struct.pack('<H', 1)
                + struct.pack('<HH', 0, 1000))
        mutated = bitmap + body
        detail = f'crafted run claiming 1000 values over {entry[1]} page rows ({len(mutated)} bytes)'
    else:
        raise ValueError(kind)

    pages[target_key] = mutated
    new_raw, _new_columns = rewrite_group(path, schema, ref, columns, pages)
    refs = store._read_catalog()[1]
    new_refs = updated_refs_with_size(refs, ref[0], len(new_raw))
    rewrite_catalog(copy_dir, schema, new_refs)
    return {'kind': kind, 'group': ref[0], 'page': 'reading/window0',
            'encoding': encoding, 'original_length': len(original),
            'mutated_length': len(mutated), 'detail': detail,
            'group_file': path.name}


def mutate_stats(copy_dir):
    """Fully decodable pages, but reading column null statistic is wrong."""
    copy_dir = Path(copy_dir)
    store = modified_store().Store(copy_dir)
    schema, ref = batch2_ref(store)
    path, _raw, columns, pages = load_group_layout(store, schema, ref)
    stats = columns[1][0]
    original_nulls = stats[0]
    assert original_nulls == 33, f'expected batch2 reading nulls=33, got {original_nulls}'
    # 33 -> 34 keeps the canonical JSON byte length identical.
    new_stats = [original_nulls + 1, stats[1], stats[2]]
    new_raw, _ = rewrite_group(path, schema, ref, columns, pages, stats_override=new_stats)
    # File length is unchanged (same digit count); catalog ref stays valid.
    assert len(new_raw) == ref[2]
    return {'kind': 'stats-mismatch', 'group': ref[0],
            'original_nulls': original_nulls, 'tampered_nulls': new_stats[0]}


def add_pending_residue(copy_dir, hex_id=None):
    hex_id = hex_id or uuid.uuid4().hex
    name = f'.group-{hex_id}.pending'
    path = Path(copy_dir) / name
    with open(path, 'xb') as handle:
        handle.write(b'interrupted-write residue from a killed append\n')
        handle.flush()
        os.fsync(handle.fileno())
    return name


def copy_table(source, destination):
    destination = Path(destination)
    shutil.copytree(source, destination)
    return destination


def restore_group_and_catalog(master_dir, copy_dir, group_id):
    """Restore healthy group bytes and catalog from the pristine master copy."""
    master_dir, copy_dir = Path(master_dir), Path(copy_dir)
    for name in ('catalog.csc', f'group-{group_id}.csg'):
        shutil.copyfile(master_dir / name, copy_dir / name)
    fd = os.open(copy_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
