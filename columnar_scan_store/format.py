"""Version 1 row-group serialization and validation."""
import hashlib
import json
import re
import struct
import zlib

WINDOW = 256
ROWS = 4096
INPUT = 2 << 20
META = 2 << 20
FILE = 8 << 20
PAGE = WINDOW * 4102 + 32
HEADER = b'CSGROUP\x01'
TAIL = struct.Struct('<8sII')
GROUP_ID_RE = re.compile(r'[0-9a-f]{32}\Z')


class StoreError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise StoreError(message)


def canonical(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def parse(data):
    def pairs(items):
        result = dict(items)
        require(len(result) == len(items), 'duplicate JSON field')
        return result

    def constant(value):
        raise StoreError(f'invalid JSON constant {value}')

    return json.loads(data.decode('utf-8'), object_pairs_hook=pairs, parse_constant=constant)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def crc(data):
    return zlib.crc32(data)


def integer(value):
    return type(value) is int and -(1 << 63) <= value < 1 << 63


def text(value):
    if not isinstance(value, str):
        return False
    try:
        return len(value.encode('utf-8')) <= 4096
    except UnicodeError:
        return False


def schema_check(schema):
    require(isinstance(schema, list) and 1 <= len(schema) <= 32, 'invalid schema size')
    names = set()
    for col in schema:
        require(isinstance(col, dict) and col.keys() == {'name', 'type', 'nullable'}, 'invalid column declaration')
        name = col['name']
        require(text(name) and name and name not in names, 'invalid or duplicate column name')
        require(col['type'] in ('int', 'text') and type(col['nullable']) is bool, 'invalid type or nullability')
        names.add(name)
    return [{'name': c['name'], 'type': c['type'], 'nullable': c['nullable']} for c in schema]


def valid(value, col):
    if value is None:
        return col['nullable']
    return integer(value) if col['type'] == 'int' else text(value)


def stat(values):
    present = [v for v in values if v is not None]
    return [len(values) - len(present), min(present) if present else None, max(present) if present else None]


def pack_text(value):
    data = value.encode('utf-8')
    return struct.pack('<H', len(data)) + data


def encode(values, kind):
    bitmap = bytearray((len(values) + 7) // 8)
    present = []
    for i, value in enumerate(values):
        if value is not None:
            bitmap[i // 8] |= 1 << (i % 8)
            present.append(value)
    if not present:
        return 'empty', bytes(bitmap)
    if kind == 'int':
        raw = struct.pack(f'<{len(present)}q', *present)
        base = min(present)
        width = (max(present) - base).bit_length()
        size = (len(present) * width + 7) // 8
        if 9 + size < len(raw):
            bits = sum((v - base) << (i * width) for i, v in enumerate(present))
            return 'delta', bytes(bitmap) + struct.pack('<qB', base, width) + bits.to_bytes(size, 'little')
    else:
        raw = b''.join(map(pack_text, present))
        keys = dict.fromkeys(present)
        keys = {value: i for i, value in enumerate(keys)}
        encoded = struct.pack('<H', len(keys)) + b''.join(map(pack_text, keys)) + bytes(keys[v] for v in present)
        if len(encoded) < len(raw):
            return 'dict', bytes(bitmap) + encoded
    return 'raw', bytes(bitmap) + raw


def decode(payload, encoding, rows, col):
    size = (rows + 7) // 8
    require(len(payload) >= size, 'short bitmap')
    mask = int.from_bytes(payload[:size], 'little')
    require(mask >> rows == 0, 'nonzero bitmap padding')
    count = mask.bit_count()
    require(col['nullable'] or count == rows, 'null in nonnullable column')
    data = payload[size:]
    if encoding == 'empty':
        require(not count and not data, 'invalid empty page')
        return [None] * rows
    require(count > 0, 'missing nonnull value')
    if col['type'] == 'int':
        if encoding == 'raw':
            require(len(data) == count * 8, 'invalid integer length')
            values = struct.unpack(f'<{count}q', data)
        else:
            require(len(data) >= 9, 'short delta header')
            base, width = struct.unpack_from('<qB', data)
            require(width <= 64 and len(data) == 9 + (count * width + 7) // 8, 'invalid delta length')
            bits = int.from_bytes(data[9:], 'little')
            require(bits >> (count * width) == 0, 'nonzero delta padding')
            limit = (1 << width) - 1
            values = [base + ((bits >> (i * width)) & limit) for i in range(count)]
            require(all(map(integer, values)), 'delta overflow')
    else:
        offset = 0
        entries = count
        if encoding == 'dict':
            require(len(data) >= 2, 'short dictionary header')
            entries, = struct.unpack_from('<H', data)
            require(1 <= entries <= count, 'invalid dictionary size')
            offset = 2
        values = []
        for _ in range(entries):
            require(offset + 2 <= len(data), 'short text length')
            length, = struct.unpack_from('<H', data, offset)
            offset += 2
            require(length <= 4096 and offset + length <= len(data), 'invalid text length')
            values.append(data[offset:offset + length].decode('utf-8'))
            offset += length
        if encoding == 'dict':
            indices = data[offset:]
            require(len(set(values)) == entries, 'duplicate dictionary value')
            require(len(indices) == count and max(indices) < entries, 'invalid dictionary index')
            values = [values[i] for i in indices]
        else:
            require(offset == len(data), 'extra text bytes')
    items = iter(values)
    return [next(items) if mask & (1 << i) else None for i in range(rows)]


def build(schema, rows, group):
    result = bytearray(HEADER)
    columns = []
    for col in schema:
        values = [row[col['name']] for row in rows]
        pages = []
        for start in range(0, len(rows), WINDOW):
            window = values[start:start + WINDOW]
            encoding, payload = encode(window, col['type'])
            pages.append([start, len(window), len(result), len(payload), encoding, crc(payload)])
            result.extend(payload)
        columns.append([stat(values), pages])
    metadata = canonical([1, group, digest(canonical(schema)), len(rows), columns])
    result.extend(metadata)
    locator = struct.pack('<8sI', b'CSFOOT\x01\x00', len(metadata))
    result.extend(locator + struct.pack('<I', crc(metadata + locator)))
    require(len(metadata) <= META and len(result) <= FILE, 'row group exceeds format limits')
    return result


def read_at(file, offset, length):
    file.seek(offset)
    data = file.read(length)
    require(len(data) == length, 'short read')
    return data


def footer(file, size, schema, ref):
    group, rows, expected_size = ref
    require(size == expected_size and len(HEADER) + TAIL.size < size <= FILE, 'invalid row group size')
    require(read_at(file, 0, len(HEADER)) == HEADER, 'invalid row group header')
    tail = read_at(file, size - TAIL.size, TAIL.size)
    magic, length, checksum = TAIL.unpack(tail)
    start = size - TAIL.size - length
    require(magic == b'CSFOOT\x01\x00' and 0 < length <= META and start >= len(HEADER), 'invalid footer locator')
    data = read_at(file, start, length)
    require(crc(data + tail[:12]) == checksum, 'footer checksum mismatch')
    meta = parse(data)
    require(isinstance(meta, list) and len(meta) == 5 and meta[:4] == [1, group, digest(canonical(schema)), rows]
            and type(meta[0]) is int and type(meta[3]) is int, 'invalid footer identity')
    columns = meta[4]
    require(isinstance(columns, list) and len(columns) == len(schema), 'invalid footer column count')
    position = len(HEADER)
    for col, entry in zip(schema, columns):
        require(isinstance(entry, list) and len(entry) == 2, 'invalid footer column')
        stats, pages = entry
        require(isinstance(stats, list) and len(stats) == 3, 'invalid column statistics')
        nulls, low, high = stats
        require(type(nulls) is int and 0 <= nulls <= rows and (col['nullable'] or not nulls), 'invalid null count')
        if nulls == rows:
            require(low is None and high is None, 'invalid all-null statistics')
        else:
            require(low is not None and high is not None and valid(low, col) and valid(high, col) and low <= high, 'invalid statistics interval')
        require(isinstance(pages, list) and len(pages) == (rows + WINDOW - 1) // WINDOW, 'invalid page count')
        for i, page in enumerate(pages):
            require(isinstance(page, list) and len(page) == 6, 'invalid page entry')
            first, count, offset, length, encoding, checksum = page
            encodings = ('empty', 'raw', 'delta' if col['type'] == 'int' else 'dict')
            require(all(type(x) is int for x in (first, count, offset, length, checksum))
                    and first == i * WINDOW and count == min(WINDOW, rows - first)
                    and offset == position and (count + 7) // 8 <= length <= PAGE
                    and offset + length <= start and encoding in encodings and 0 <= checksum < 1 << 32,
                    f'invalid page range or encoding in {col["name"]} page {i}')
            position += length
    require(position == start, 'unexpected bytes before footer')
    return columns, len(HEADER) + TAIL.size + len(data)


def validate_group_bytes(data, schema):
    """Validate one complete framed v1 group byte string against ``schema``.

    Unlike :func:`footer`, which only checks the footer structure against a
    catalog reference, this verifies the embedded identity and schema
    fingerprint, checks every page CRC, decodes every page (so illegal page
    encodings are rejected), and recomputes column statistics from the decoded
    values.  Returns ``(group_id, rows, columns)`` where ``columns`` is the
    validated footer column description list.
    """
    size = len(data)
    require(len(HEADER) + TAIL.size < size <= FILE, 'invalid row group size')
    require(data[:len(HEADER)] == HEADER, 'invalid row group header')
    tail = data[size - TAIL.size:]
    magic, length, checksum = TAIL.unpack(tail)
    start = size - TAIL.size - length
    require(magic == b'CSFOOT\x01\x00' and 0 < length <= META and start >= len(HEADER),
            'invalid footer locator')
    footer_data = data[start:start + length]
    require(crc(footer_data + tail[:12]) == checksum, 'footer checksum mismatch')
    meta = parse(footer_data)
    require(isinstance(meta, list) and len(meta) == 5, 'invalid footer')
    version, group, schema_digest, rows, columns = meta
    require(type(version) is int and version == 1, 'invalid group version')
    require(isinstance(group, str) and GROUP_ID_RE.fullmatch(group), 'invalid group identity')
    require(schema_digest == digest(canonical(schema)), 'row group schema does not match target table')
    require(type(rows) is int and 1 <= rows <= ROWS, 'invalid row count')
    require(isinstance(columns, list) and len(columns) == len(schema), 'invalid footer column count')
    position = len(HEADER)
    for col, entry in zip(schema, columns):
        require(isinstance(entry, list) and len(entry) == 2, 'invalid footer column')
        stats, pages = entry
        require(isinstance(stats, list) and len(stats) == 3, 'invalid column statistics')
        nulls, low, high = stats
        require(type(nulls) is int and 0 <= nulls <= rows and (col['nullable'] or not nulls),
                'invalid null count')
        if nulls == rows:
            require(low is None and high is None, 'invalid all-null statistics')
        else:
            require(low is not None and high is not None and valid(low, col) and valid(high, col)
                    and low <= high, 'invalid statistics interval')
        require(isinstance(pages, list) and len(pages) == (rows + WINDOW - 1) // WINDOW,
                'invalid page count')
        decoded = []
        for i, page in enumerate(pages):
            require(isinstance(page, list) and len(page) == 6, 'invalid page entry')
            first, count, offset, length, encoding, page_checksum = page
            encodings = ('empty', 'raw', 'delta' if col['type'] == 'int' else 'dict')
            require(all(type(x) is int for x in (first, count, offset, length, page_checksum))
                    and first == i * WINDOW and count == min(WINDOW, rows - first)
                    and offset == position and (count + 7) // 8 <= length <= PAGE
                    and offset + length <= start and encoding in encodings
                    and 0 <= page_checksum < 1 << 32,
                    f'invalid page range or encoding in {col["name"]} page {i}')
            payload = data[offset:offset + length]
            require(len(payload) == length, 'short page payload')
            require(crc(payload) == page_checksum,
                    f'column {col["name"]} page {i}: page checksum mismatch')
            try:
                decoded.extend(decode(payload, encoding, count, col))
            except StoreError as exc:
                raise StoreError(f'column {col["name"]} page {i}: {exc}') from exc
            position += length
        require(len(decoded) == rows, f'column {col["name"]}: decoded row count mismatch')
        require(stat(decoded) == stats,
                f'column {col["name"]}: group statistics do not match decoded values')
    require(position == start, 'unexpected bytes before footer')
    return group, rows, columns
