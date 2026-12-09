"""Public API for a directory-backed append-only columnar table."""
import base64
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import re
import stat as fsstat
import struct
import time
import uuid

from .format import (FILE, INPUT, META, ROWS, StoreError, build, canonical, crc,
                     decode, footer, integer, parse, read_at, require, schema_check,
                     stat, valid)

BUDGET = 128 << 20
GROUPS = 256
MANIFEST = 'catalog.csc'
MANIFEST_STAGE = '.catalog.pending'
LOCK = '.columnar.lock'
ID = re.compile(r'[0-9a-f]{32}')
GROUP_FILE = re.compile(r'(?:group-[0-9a-f]{32}\.csg|\.group-[0-9a-f]{32}\.pending)')
CURSOR_PREFIX = 'bnd1.'
# Soft page state for budgeted projection scans: a page whose checksum or
# declared-type decoding fails. Reads are gated before this helper is called.
BAD_PAGE = object()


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

    # ------------------------------------------------------------------
    # Budgeted projection scan with soft corruption handling and resumes.
    # ------------------------------------------------------------------
    @staticmethod
    def _query_digest(predicates, outputs):
        return hashlib.sha256(canonical([predicates, outputs])).hexdigest()

    def _encode_cursor(self, refs, predicates, outputs, pending, settled_pages):
        # Pinning the captured references rejects other tables and changed history
        # while still permitting later appends. settled_pages are physical pages
        # already read and paid for in earlier rounds; a resume neither re-reads nor
        # re-charges them.
        payload = canonical([1, len(refs), refs, self._query_digest(predicates, outputs),
                             pending, sorted(settled_pages)])
        return CURSOR_PREFIX + base64.urlsafe_b64encode(payload).decode('ascii')

    def _decode_cursor(self, cursor):
        require(isinstance(cursor, str) and cursor.startswith(CURSOR_PREFIX), 'invalid resume cursor')
        try:
            payload = base64.urlsafe_b64decode(cursor[len(CURSOR_PREFIX):].encode('ascii'))
            token = parse(payload)
        except (ValueError, RecursionError) as exc:
            raise StoreError(f'invalid resume cursor: {exc}') from exc
        require(isinstance(token, list) and len(token) == 6 and token[0] == 1, 'invalid resume cursor')
        generation, refs, query_digest, pending, settled = token[1:]
        require(type(generation) is int and 1 <= generation <= GROUPS and isinstance(refs, list)
                and len(refs) == generation and isinstance(query_digest, str)
                and isinstance(pending, list) and isinstance(settled, list), 'invalid resume cursor')
        for ref in refs:
            require(isinstance(ref, list) and len(ref) == 3 and isinstance(ref[0], str)
                    and ID.fullmatch(ref[0]) and type(ref[1]) is int and 1 <= ref[1] <= ROWS
                    and type(ref[2]) is int and 0 < ref[2] <= FILE, 'invalid resume cursor')
        settled_pages = set()
        for key in settled:
            require(isinstance(key, str) and key.count(':') == 2, 'invalid resume cursor')
            group_id, window_text, column_text = key.split(':')
            require(ID.fullmatch(group_id) and window_text.isdigit() and column_text.isdigit(),
                    'invalid resume cursor')
            settled_pages.add(key)
        spans = []
        cursor_rows = sum(ref[1] for ref in refs)
        previous_end = 0
        for span in pending:
            require(isinstance(span, list) and len(span) == 2
                    and type(span[0]) is int and type(span[1]) is int
                    and 0 <= span[0] < span[1] <= cursor_rows, 'invalid resume cursor')
            require(span[0] >= previous_end, 'resume cursor spans must be sorted and disjoint')
            previous_end = span[1]
            spans.append((span[0], span[1]))
        return generation, refs, query_digest, spans, settled_pages

    def _fits(self, length, spent, budget):
        return spent[0] + length <= budget

    def _charge_page(self, file, page, col, metrics, spent, charge=True):
        """Read an already budget-gated page.

        OSError stays hard (it propagates); a checksum mismatch or any failure to
        decode the payload as its declared type is a soft BAD_PAGE result, so the
        caller can report per-position corruption instead of aborting. A fresh page
        charges its full payload length; a page settled by an earlier round is
        re-opened for predicate re-evaluation but never re-charged.
        """
        first, rows, offset, length, encoding, checksum = page
        payload = read_at(file, offset, length)
        metrics['pages_read'] += 1
        if charge:
            metrics['page_bytes'] += length
            spent[0] += length
        try:
            if crc(payload) != checksum:
                raise StoreError('page checksum mismatch')
            values = decode(payload, encoding, rows, col)
        except (ValueError, RecursionError):
            return BAD_PAGE
        metrics['pages_decoded'] += 1
        return values

    @staticmethod
    def _spans(positions):
        result = []
        for position in sorted(positions):
            if result and result[-1][1] == position:
                result[-1][1] = position + 1
            else:
                result.append([position, position + 1])
        return result

    def bounded_scan(self, query, budget, *, cursor=None):
        """Run a projection query capped at ``budget`` logical source-page payload bytes.

        Returns one terminated record with confirmed rows, corrupt and budget gaps
        identified by table-row positions inside the captured generation, and an
        opaque ``cursor`` for resuming budget gaps. Corrupt pages are reported per
        position instead of aborting; catalog or group-directory failures remain hard.

        A resume cursor pins its original generation: later appended groups stay
        invisible, while a different table or changed history is rejected.
        """
        require(type(budget) is int and 0 < budget < 1 << 63, 'invalid read budget')
        with self._lock(fcntl.LOCK_SH):
            schema, current_refs, metadata = self._read_catalog()
        predicates, outputs = checked_query(query, schema)
        require(outputs and outputs[0][0] == 'project', 'bounded scan requires projection output')
        query_digest = self._query_digest(predicates, outputs)
        settled_pages = set()
        if cursor is None:
            refs = current_refs
            wanted = None
        else:
            generation, refs, saved_digest, spans, settled_pages = self._decode_cursor(cursor)
            require(len(current_refs) >= generation and current_refs[:generation] == refs,
                    'cursor does not match this table history')
            require(saved_digest == query_digest, 'cursor was created for a different query')
            wanted = set()
            for start, end in spans:
                wanted.update(range(start, end))
        metrics = dict(generation=len(refs), candidate_groups=len(refs), skipped_groups=0,
                       pages_read=0, pages_decoded=0, page_bytes=0, metadata_bytes=metadata, matched_rows=0)
        confirmed, corrupt_gaps, budget_gaps = [], [], []
        pending = self._bounded_windows(schema, refs, predicates, outputs, metrics, budget,
                                        confirmed, corrupt_gaps, budget_gaps, wanted,
                                        settled_pages)
        if cursor is not None:
            # A resume that resolves none of its carried positions cannot make
            # progress with this budget (even the smallest required page is too
            # large); returning another cursor would loop forever.
            require(confirmed or corrupt_gaps or not spans,
                    'read budget is too small to resume the smallest required page')
        result = {'ok': True, **metrics,
                  'confirmed': confirmed, 'corrupt': corrupt_gaps, 'unconfirmed': budget_gaps}
        if pending:
            result['cursor'] = self._encode_cursor(refs, predicates, outputs, pending, settled_pages)
        else:
            result['cursor'] = None
        return result

    def _bounded_windows(self, schema, refs, predicates, outputs, metrics, budget,
                         confirmed, corrupt_gaps, budget_gaps, wanted, settled_pages):
        """Evaluate every window under the byte budget.

        First round and resume share this engine, so a resume always re-evaluates
        the full predicate set: positions carried by a cursor are only confirmed
        when they still satisfy every healthy predicate. ``wanted`` is ``None`` for
        a first round (all rows are in scope) and a set of positions for a resume.
        Physical pages recorded in ``settled_pages`` were read and paid for in an
        earlier round, so a resume neither opens nor re-charges them.
        """
        # Physical columns are read once even when a query repeats a column.
        project_indexes = list(dict.fromkeys(index for _, index in outputs))
        spent = [0]
        pending = []
        base = 0
        for ref in refs:
            group_id = ref[0]
            with self._group(schema, ref) as (file, columns, group_meta):
                metrics['metadata_bytes'] += group_meta
                if any(impossible(columns[index][0], ref[1], op, low, high)
                       for index, op, low, high in predicates):
                    metrics['skipped_groups'] += 1
                    base += ref[1]
                    continue
                for window, entry in enumerate(columns[0][1]):
                    count = entry[1]
                    in_scope = set(range(count)) if wanted is None else {
                        i for i in range(count) if base + i in wanted}
                    if not in_scope:
                        base += count
                        continue
                    cache = {}

                    def page_key(index):
                        return f'{group_id}:{window}:{index}'

                    def load(index, window=window, cache=cache):
                        key = page_key(index)
                        if index not in cache:
                            if key in settled_pages:
                                # Already read and paid for in an earlier round: the
                                # page may be re-opened to re-evaluate predicates, but
                                # its bytes never count against this round's budget.
                                cache[index] = self._charge_page(
                                    file, columns[index][1][window], schema[index],
                                    metrics, spent, charge=False)
                            else:
                                cache[index] = self._charge_page(
                                    file, columns[index][1][window], schema[index], metrics, spent)
                                settled_pages.add(key)
                        return cache[index]

                    candidates = set(in_scope)
                    blocked = {}
                    # Phase 1: predicates in order. Each not-yet-resident, not-yet-
                    # settled page is gated individually; an unaffordable page marks a
                    # tentative budget gap but never stops later affordable predicates.
                    for index, op, low, high in predicates:
                        if not candidates:
                            break
                        length = columns[index][1][window][3]
                        if index not in cache and page_key(index) not in settled_pages \
                                and not self._fits(length, spent, budget):
                            for i in candidates:
                                blocked.setdefault(i, 'budget')
                            continue
                        column = load(index)
                        if column is BAD_PAGE:
                            # Tentative: a later healthy predicate may exclude rows.
                            for i in candidates:
                                blocked[i] = 'corrupt'
                        else:
                            candidates = {i for i in candidates
                                          if matches(column[i], op, low, high)}
                    for i in list(blocked):
                        if i not in candidates:
                            del blocked[i]
                    if not candidates:
                        base += count
                        continue
                    deliverable = sorted(i for i in candidates if i not in blocked)
                    # Phase 2: projection. A window with no row still to deliver
                    # spends nothing on projection pages. Remaining distinct pages
                    # are gated atomically, so a row is delivered with every
                    # projected value or withheld whole as a budget gap.
                    needed = [index for index in project_indexes
                              if index not in cache and page_key(index) not in settled_pages]
                    need_bytes = sum(columns[index][1][window][3] for index in needed)
                    if deliverable and not self._fits(need_bytes, spent, budget):
                        for i in deliverable:
                            blocked[i] = 'budget'
                        deliverable = []
                    elif deliverable:
                        for index in needed:
                            if load(index) is BAD_PAGE:
                                for i in deliverable:
                                    blocked[i] = 'corrupt'
                                deliverable = []
                    for i in deliverable:
                        confirmed.append({'position': base + i,
                                          'row': [cache[index][i] for _, index in outputs]})
                    metrics['matched_rows'] += len(deliverable)
                    for i, reason in blocked.items():
                        entry = {'position': base + i, 'reason': reason}
                        (corrupt_gaps if reason == 'corrupt' else budget_gaps).append(entry)
                        if reason == 'budget':
                            pending.append(base + i)
                    base += count
        pending.sort()
        return self._spans(pending)
