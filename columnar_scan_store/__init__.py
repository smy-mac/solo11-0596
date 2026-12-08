"""Public API for a directory-backed append-only columnar table."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import stat as fsstat
import struct
import time
import uuid

from .format import (FILE, INPUT, META, ROWS, StoreError, build, canonical, crc,
                     decode, footer, integer, parse, read_at, require, schema_check,
                     stat, valid, validate_group_bytes)

BUDGET = 128 << 20
GROUPS = 256
MANIFEST = 'catalog.csc'
MANIFEST_STAGE = '.catalog.pending'
LOCK = '.columnar.lock'
ID = re.compile(r'[0-9a-f]{32}')
GROUP_FILE = re.compile(r'(?:group-[0-9a-f]{32}\.csg|\.group-[0-9a-f]{32}\.pending)')


def group_file(group):
    return f'group-{group}.csg'


def read_json(path, limit=INPUT):
    with open(path, 'rb') as file:
        data = file.read(limit + 1)
    require(len(data) <= limit, 'JSON input exceeds limit')
    return parse(data)


def read_batch(path):
    with open(path, 'rb') as file:
        data = file.read(INPUT + 1)
    require(len(data) <= INPUT, 'batch input exceeds 2 MiB')
    lines = data.split(b'\n', ROWS + 1)
    if lines[-1] == b'':
        lines.pop()
    require(1 <= len(lines) <= ROWS, 'batch requires 1 to 4096 rows')
    return [parse(line) for line in lines]


def read_exact(stream, size):
    """Read exactly ``size`` bytes from a binary stream, tolerating short reads."""
    chunks = []
    remaining = size
    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            raise StoreError('truncated import record')
        chunks.append(chunk)
        remaining -= len(chunk)
    return b''.join(chunks)


def read_frame_length(stream):
    """Read the 4-byte little-endian frame length.

    Returns ``None`` on a clean EOF at a frame boundary, which the caller
    treats as a missing zero-length end marker.
    """
    data = b''
    while len(data) < 4:
        chunk = stream.read(4 - len(data))
        if not chunk:
            if not data:
                return None
            raise StoreError('truncated 4-byte frame length prefix')
        data += chunk
    return struct.unpack('<I', data)[0]


def catalog_bytes(schema, groups):
    data = b'CSCAT\x01' + canonical([len(groups), schema, groups])
    require(len(data) + 4 <= META, 'catalog exceeds format limit')
    return data + struct.pack('<I', crc(data))


def checked_query(query, schema):
    require(isinstance(query, dict) and set(query) <= {'project', 'where', 'aggregate'}
            and ('project' in query) != ('aggregate' in query), 'query requires exactly one output mode')
    names = {col['name']: i for i, col in enumerate(schema)}

    def column(name):
        require(isinstance(name, str) and name in names, 'unknown query column')
        return names[name]

    predicates = []
    where = query.get('where', [])
    require(isinstance(where, list) and len(where) <= 128, 'invalid predicate list')
    for predicate in where:
        require(isinstance(predicate, dict) and 'column' in predicate, 'invalid predicate')
        index = column(predicate['column'])
        op = predicate.get('op')
        if op == 'range':
            require(predicate.keys() == {'column', 'op', 'min', 'max'} and schema[index]['type'] == 'int'
                    and integer(predicate['min']) and integer(predicate['max']) and predicate['min'] <= predicate['max'],
                    'invalid range predicate')
            predicates.append((index, op, predicate['min'], predicate['max']))
        else:
            require(op in ('is_null', 'is_not_null') and predicate.keys() == {'column', 'op'}, 'invalid null predicate')
            predicates.append((index, op, None, None))
    output = query.get('project', query.get('aggregate'))
    require(isinstance(output, list) and 1 <= len(output) <= 32, 'invalid output list')
    if 'project' in query:
        return predicates, [('project', column(name)) for name in output]
    aggregates = []
    for item in output:
        require(isinstance(item, dict) and set(item) <= {'op', 'column'}, 'invalid aggregate')
        op = item.get('op')
        if op == 'count' and 'column' not in item:
            aggregates.append((op, None))
        else:
            require(op in ('count', 'sum') and 'column' in item, 'invalid aggregate operation')
            index = column(item['column'])
            require(op != 'sum' or schema[index]['type'] == 'int', 'sum requires an integer column')
            aggregates.append((op, index))
    return predicates, aggregates


def impossible(stats, rows, op, low, high):
    nulls, minimum, maximum = stats
    if op == 'is_null':
        return nulls == 0
    if op == 'is_not_null':
        return nulls == rows
    return nulls == rows or maximum < low or minimum > high


def matches(value, op, low, high):
    if op == 'is_null':
        return value is None
    if op == 'is_not_null':
        return value is not None
    return value is not None and low <= value <= high


class Store:
    def __init__(self, directory, *, lock_timeout=10, _test_hook=None):
        self.directory = Path(directory)
        self.lock_timeout = lock_timeout
        self._test_hook = _test_hook

    def _phase(self, name):
        if self._test_hook is not None:
            self._test_hook(name)

    @contextmanager
    def _lock(self, mode, *, create=False):
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        if create:
            flags |= os.O_CREAT
        with os.fdopen(os.open(self.directory / LOCK, flags, 0o600), 'rb') as file:
            require(fsstat.S_ISREG(os.fstat(file.fileno()).st_mode), 'lock must be a regular file')
            deadline = time.monotonic() + self.lock_timeout
            while True:
                try:
                    fcntl.flock(file, mode | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    require(time.monotonic() < deadline, 'directory lock deadline exceeded')
                    time.sleep(0.01)
            yield

    def _sync(self):
        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _read_catalog(self):
        try:
            with self._open(MANIFEST) as file:
                data = file.read(META + 1)
            require(10 <= len(data) <= META and data.startswith(b'CSCAT\x01'), 'invalid catalog header or length')
            require(crc(data[:-4]) == struct.unpack('<I', data[-4:])[0], 'catalog checksum mismatch')
            obj = parse(data[6:-4])
            require(isinstance(obj, list) and len(obj) == 3, 'invalid catalog fields')
            generation, schema, refs = obj
            schema = schema_check(schema)
            require(type(generation) is int and isinstance(refs, list) and generation == len(refs) <= GROUPS,
                    'invalid catalog generation')
            ids = set()
            for ref in refs:
                require(isinstance(ref, list) and len(ref) == 3, 'invalid row group reference')
                group, rows, size = ref
                require(isinstance(group, str) and ID.fullmatch(group) and group not in ids
                        and type(rows) is int and 1 <= rows <= ROWS and type(size) is int and 0 < size <= FILE,
                        'invalid row group reference values')
                ids.add(group)
            require(sum(ref[2] for ref in refs) + len(data) <= BUDGET, 'catalog exceeds data budget')
            return schema, refs, len(data)
        except (OSError, ValueError, RecursionError) as exc:
            raise StoreError(f'catalog {MANIFEST}: {exc}') from exc

    def _open(self, name):
        fd = os.open(self.directory / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            require(fsstat.S_ISREG(os.fstat(fd).st_mode), f'{name}: expected a regular file')
            return os.fdopen(fd, 'rb', buffering=0)
        except BaseException:
            os.close(fd)
            raise

    def _managed(self):
        for path in self.directory.iterdir():
            if path.name in (LOCK, MANIFEST, MANIFEST_STAGE) or GROUP_FILE.fullmatch(path.name):
                yield path

    def _budget(self, pending):
        require(sum(path.lstat().st_size for path in self._managed()) + pending <= BUDGET, 'managed file budget exceeded')

    def _write(self, name, data):
        with open(self.directory / name, 'xb', buffering=0) as file:
            remaining = memoryview(data)
            while remaining:
                count = file.write(remaining)
                require(count is not None and count > 0, f'{name}: short write')
                remaining = remaining[count:]
            os.fsync(file.fileno())

    def init(self, schema):
        schema = schema_check(schema)
        self.directory.mkdir(exist_ok=True)
        with self._lock(fcntl.LOCK_EX, create=True):
            require(all(path.name == LOCK for path in self.directory.iterdir()), 'init requires an empty table directory')
            self._write(MANIFEST_STAGE, catalog_bytes(schema, []))
            os.replace(self.directory / MANIFEST_STAGE, self.directory / MANIFEST)
            self._sync()
        return {'generation': 0}

    def append(self, rows):
        with self._lock(fcntl.LOCK_EX):
            schema, refs, _ = self._read_catalog()
            require(len(refs) < GROUPS, 'committed row group limit reached')
            require(not os.path.lexists(self.directory / MANIFEST_STAGE), 'staged catalog exists; run recover')
            names = {col['name'] for col in schema}
            batch = []
            total = -1
            for row in rows:
                require(len(batch) < ROWS, 'batch requires at most 4096 rows')
                require(isinstance(row, dict) and row.keys() == names, 'row fields do not match schema')
                require(all(valid(row[col['name']], col) for col in schema), 'invalid row value')
                total += len(canonical(row)) + 1
                require(total <= INPUT, 'batch exceeds 2 MiB')
                batch.append(dict(row))
            require(batch, 'batch must contain at least one row')
            group = uuid.uuid4().hex
            candidate = f'.group-{group}.pending'
            data = build(schema, batch, group)
            final = group_file(group)
            catalog = catalog_bytes(schema, refs + [[group, len(batch), len(data)]])
            self._budget(len(data) + len(catalog))
            self._write(candidate, data)
            require(not os.path.lexists(self.directory / final), 'row group already exists')
            os.rename(self.directory / candidate, self.directory / final)
            self._sync()
            self._write(MANIFEST_STAGE, catalog)
            self._phase('before_replace')
            os.replace(self.directory / MANIFEST_STAGE, self.directory / MANIFEST)
            self._sync()
            self._phase('after_sync')
            return {'generation': len(refs) + 1, 'group': group, 'rows': len(batch)}

    def import_stream(self, stream):
        """Import a framed v1 row-group byte stream from a binary stream.

        Framing: repeated ``uint32`` little-endian length followed by that many
        complete v1 group bytes; a zero length is the end marker and the
        stream must reach EOF immediately afterwards.  Every record is fully
        validated against the table schema (identity fingerprint, page CRCs,
        all page decodes and recomputed statistics) before being buffered.
        The whole batch becomes visible through a single atomic catalog
        replacement, so readers either see every imported group or none.  The
        exclusive directory lock is only held during the short commit, never
        while reading the (possibly slow or chunked) input.
        """
        schema, refs, _ = self._read_catalog()
        require(not os.path.lexists(self.directory / MANIFEST_STAGE),
                'staged catalog exists; run recover')
        existing_ids = {ref[0] for ref in refs}
        capacity = GROUPS - len(refs)
        require(capacity > 0, 'committed row group limit reached')
        managed_start = sum(path.lstat().st_size for path in self._managed())
        imported = []
        seen = set()
        total_bytes = 0
        while True:
            length = read_frame_length(stream)
            require(length is not None,
                    'missing zero-length end marker: unexpected EOF')
            if length == 0:
                require(stream.read(1) == b'', 'unexpected bytes after end marker')
                break
            require(length <= FILE,
                    f'frame length {length} exceeds row group file limit {FILE}')
            data = read_exact(stream, length)
            group, rows, _columns = validate_group_bytes(data, schema)
            require(ID.fullmatch(group), f'invalid row group identity {group!r}')
            require(group not in seen and group not in existing_ids,
                    f'duplicate row group {group}')
            require(len(imported) < capacity, 'committed row group limit reached')
            provisional = (refs + [[g, r, len(d)] for g, r, d in imported]
                           + [[group, rows, len(data)]])
            catalog_len = len(catalog_bytes(schema, provisional))
            require(managed_start + total_bytes + len(data) + catalog_len <= BUDGET,
                    'managed file budget exceeded')
            seen.add(group)
            imported.append((group, rows, data))
            total_bytes += len(data)
            self._phase('import_record')
        require(imported, 'empty import batch')
        total_rows = sum(rows for _group, rows, _data in imported)
        with self._lock(fcntl.LOCK_EX):
            schema, refs, _ = self._read_catalog()
            require(not os.path.lexists(self.directory / MANIFEST_STAGE),
                    'staged catalog exists; run recover')
            current_ids = {ref[0] for ref in refs}
            require(len(refs) + len(imported) <= GROUPS, 'committed row group limit reached')
            for group, _rows, _data in imported:
                require(group not in current_ids, f'duplicate row group {group}')
            new_refs = refs + [[group, rows, len(data)] for group, rows, data in imported]
            catalog = catalog_bytes(schema, new_refs)
            self._budget(total_bytes + len(catalog))
            for group, _rows, data in imported:
                candidate = self.directory / f'.group-{group}.pending'
                final = self.directory / group_file(group)
                require(not os.path.lexists(final), 'row group already exists')
                self._write(candidate.name, data)
                os.rename(candidate, final)
            self._sync()
            self._write(MANIFEST_STAGE, catalog)
            self._phase('before_replace')
            os.replace(self.directory / MANIFEST_STAGE, self.directory / MANIFEST)
            self._sync()
            self._phase('after_sync')
        return {'ok': True, 'generation': len(new_refs), 'groups': len(imported),
                'rows': total_rows, 'bytes': total_bytes}

    @contextmanager
    def _group(self, schema, ref):
        try:
            with self._open(group_file(ref[0])) as file:
                columns, metadata = footer(file, os.fstat(file.fileno()).st_size, schema, ref)
                yield file, columns, metadata
        except (OSError, ValueError, RecursionError) as exc:
            raise StoreError(f'group {ref[0]}: {exc}') from exc

    @staticmethod
    def _page(file, page, col, metrics):
        first, rows, offset, length, encoding, checksum = page
        try:
            payload = read_at(file, offset, length)
            metrics['pages_read'] += 1
            metrics['page_bytes'] += length
            require(crc(payload) == checksum, 'page checksum mismatch')
            values = decode(payload, encoding, rows, col)
            metrics['pages_decoded'] += 1
            return values
        except (OSError, ValueError) as exc:
            raise StoreError(f'column {col["name"]}, page {first // 256}: {exc}') from exc

    def recover(self):
        with self._lock(fcntl.LOCK_EX):
            schema, refs, _ = self._read_catalog()
            metrics = dict(pages_read=0, page_bytes=0, pages_decoded=0)
            for ref in refs:
                with self._group(schema, ref) as (file, columns, _):
                    for col, (stats, pages) in zip(schema, columns):
                        values = []
                        for page in pages:
                            values.extend(self._page(file, page, col, metrics))
                        require(stat(values) == stats, f'column {col["name"]}: statistics mismatch')
            keep = {LOCK, MANIFEST, *(group_file(ref[0]) for ref in refs)}
            removed = []
            for path in sorted(self._managed()):
                if path.name not in keep and fsstat.S_ISREG(path.lstat().st_mode):
                    path.unlink()
                    removed.append(path.name)
            self._sync()
            return {'generation': len(refs), 'groups': len(refs), 'removed': removed}

    def scan(self, query):
        """Yield row records and one success record, or a single aggregate success record."""
        with self._lock(fcntl.LOCK_SH):
            schema, refs, metadata = self._read_catalog()
        predicates, output = checked_query(query, schema)
        self._phase('snapshot')
        metrics = dict(generation=len(refs), candidate_groups=len(refs), skipped_groups=0,
                       pages_read=0, pages_decoded=0, page_bytes=0, metadata_bytes=metadata, matched_rows=0)
        projecting = output[0][0] == 'project'
        aggregates = [None if op == 'sum' else 0 for op, _ in output]
        for ref in refs:
            with self._group(schema, ref) as (file, columns, metadata):
                metrics['metadata_bytes'] += metadata
                if any(impossible(columns[index][0], ref[1], op, low, high) for index, op, low, high in predicates):
                    metrics['skipped_groups'] += 1
                    continue
                for window, entry in enumerate(columns[0][1]):
                    cache = {}

                    def values(index):
                        if index not in cache:
                            cache[index] = self._page(file, columns[index][1][window], schema[index], metrics)
                        return cache[index]

                    selected = range(entry[1])
                    for index, op, low, high in predicates:
                        if not selected:
                            break
                        column = values(index)
                        selected = [i for i in selected if matches(column[i], op, low, high)]
                    if not selected:
                        continue
                    metrics['matched_rows'] += len(selected)
                    inputs = [values(index) if index is not None else None for _, index in output]
                    if projecting:
                        for i in selected:
                            yield {'row': [column[i] for column in inputs]}
                    else:
                        for j, (op, index) in enumerate(output):
                            if index is None:
                                aggregates[j] += len(selected)
                            else:
                                column = inputs[j]
                                for i in selected:
                                    if column[i] is not None:
                                        aggregates[j] = (aggregates[j] or 0) + (1 if op == 'count' else column[i])
        result = {'ok': True, **metrics}
        if not projecting:
            result['aggregate'] = aggregates
        yield result
