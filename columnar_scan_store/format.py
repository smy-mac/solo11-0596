"""Version 1 row-group serialization and validation."""
import hashlib
import json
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
    return PageCursor(payload, encoding, rows, col).all_values()


class PageCursor:
    """Validated random-access view of one page payload.

    The complete page is validated while the cursor is constructed (bitmap
    padding and counts, length chains, strict UTF-8, dictionary uniqueness and
    index bounds, delta arithmetic).  Values are then decoded one at a time on
    demand, so a wide scan or a full recovery never materializes a whole page
    of Python strings at once.  Because validation finishes before
    ``value_at`` is ever called, a corrupt page surfaces before the first row
    of the window is delivered.

    All offsets stored here are absolute inside ``payload`` (the exact bytes
    read from the source page), so the payload is retained exactly once.
    """

    __slots__ = ('payload', 'encoding', 'rows', 'col', 'bitmap_size', 'mask',
                 'count', 'records', 'dict_entries', 'indices_start',
                 'indices_count', 'base', 'width', 'bits')

    def __init__(self, payload, encoding, rows, col):
        self.payload = payload
        self.encoding = encoding
        self.rows = rows
        self.col = col
        size = (rows + 7) // 8
        require(len(payload) >= size, 'short bitmap')
        mask = int.from_bytes(payload[:size], 'little')
        require(mask >> rows == 0, 'nonzero bitmap padding')
        count = mask.bit_count()
        require(col['nullable'] or count == rows, 'null in nonnullable column')
        self.bitmap_size = size
        self.mask = mask
        self.count = count
        self.records = None          # text raw: (start, length) per present value
        self.dict_entries = None     # text dict: (start, length) per dictionary item
        self.indices_start = 0      # text dict: start of the per-present indices
        self.indices_count = 0
        self.base = 0
        self.width = 0
        self.bits = 0
        if encoding == 'empty':
            require(not count and len(payload) == size, 'invalid empty page')
            return
        require(count > 0, 'missing nonnull value')
        if col['type'] == 'int':
            self._init_int(encoding, count)
        elif col['type'] == 'text':
            self._init_text(encoding, count)
        else:  # pragma: no cover - schema_check rejects other types
            raise StoreError('invalid column type')

    def _read_text_chain(self, offset, entries):
        """Parse ``entries`` length-prefixed texts starting at ``offset``.

        Every value is strict-UTF-8 decoded once for validation and the
        returned offsets stay valid for lazy re-decoding during row emission.
        """
        payload = self.payload
        records = []
        for _ in range(entries):
            require(offset + 2 <= len(payload), 'short text length')
            length, = struct.unpack_from('<H', payload, offset)
            offset += 2
            require(length <= 4096 and offset + length <= len(payload), 'invalid text length')
            payload[offset:offset + length].decode('utf-8')
            records.append((offset, length))
            offset += length
        return records, offset

    def _init_text(self, encoding, count):
        if encoding == 'raw':
            records, offset = self._read_text_chain(self.bitmap_size, count)
            require(offset == len(self.payload), 'extra text bytes')
            self.records = records
        elif encoding == 'dict':
            start = self.bitmap_size
            require(len(self.payload) >= start + 2, 'short dictionary header')
            entries, = struct.unpack_from('<H', self.payload, start)
            require(1 <= entries <= count, 'invalid dictionary size')
            records, offset = self._read_text_chain(start + 2, entries)
            # UTF-8 is a bijection over valid text, so byte slices compare
            # exactly like the decoded dictionary strings would.
            unique = {bytes(self.payload[off:off + length]) for off, length in records}
            require(len(unique) == entries, 'duplicate dictionary value')
            self.indices_start = offset
            self.indices_count = count
            require(len(self.payload) - offset == count, 'invalid dictionary index length')
            max_index = max(self.payload[offset:offset + count])
            require(max_index < entries, 'invalid dictionary index')
            self.dict_entries = records
        else:
            raise StoreError('invalid text page encoding')

    def _init_int(self, encoding, count):
        start = self.bitmap_size
        if encoding == 'raw':
            require(len(self.payload) == start + count * 8, 'invalid integer length')
        elif encoding == 'delta':
            require(len(self.payload) >= start + 9, 'short delta header')
            base, width = struct.unpack_from('<qB', self.payload, start)
            data_size = (count * width + 7) // 8
            require(width <= 64 and len(self.payload) == start + 9 + data_size,
                    'invalid delta length')
            bits = int.from_bytes(self.payload[start + 9:], 'little')
            require(bits >> (count * width) == 0, 'nonzero delta padding')
            limit = (1 << width) - 1
            for ordinal in range(count):
                value = base + ((bits >> (ordinal * width)) & limit)
                require(integer(value), 'delta overflow')
            self.base = base
            self.width = width
            self.bits = bits
        else:
            raise StoreError('invalid integer page encoding')

    def _ordinal(self, row):
        """Index of ``row`` among the non-null entries (rows are 0-based)."""
        return (self.mask & ((1 << row) - 1)).bit_count()

    def value_at(self, row):
        if ((self.mask >> row) & 1) == 0:
            return None
        ordinal = self._ordinal(row)
        if self.col['type'] == 'int':
            if self.encoding == 'raw':
                return struct.unpack_from('<q', self.payload,
                                          self.bitmap_size + ordinal * 8)[0]
            limit = (1 << self.width) - 1
            return self.base + ((self.bits >> (ordinal * self.width)) & limit)
        if self.encoding == 'dict':
            index = self.payload[self.indices_start + ordinal]
            start, length = self.dict_entries[index]
        else:
            start, length = self.records[ordinal]
        return self.payload[start:start + length].decode('utf-8')

    def all_values(self):
        return [self.value_at(i) for i in range(self.rows)]

    def statistics(self):
        """Recompute ``[null_count, min, max]`` while streaming the page."""
        nulls = 0
        low = None
        high = None
        for row in range(self.rows):
            value = self.value_at(row)
            if value is None:
                nulls += 1
            elif low is None:
                low = high = value
            elif value < low:
                low = value
            elif value > high:
                high = value
        return [nulls, low, high]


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
