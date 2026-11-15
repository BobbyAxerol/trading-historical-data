"""Pinned, streaming inventory for a STOPPED V06 journal; not a scan grant.

Never construct VenueJournal/NativeMinuteJournal, checkpoint a WAL, acquire
the writer lock or create a source file. Actual terminal/pin/accounting and
finite scan admission belong to the caller, not an injected fixture callback.
SQLite reads must also be charged by the caller's process-rchar meter; the
explicit read callback here charges the original DB hash, not all SQL IO.
"""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

from .venue_bars import require
from .venue_current_acceptance import reconcile_page_current
from .venue_journal import Request, encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import _identity, header, request_binding
from .venue_window_acceptance import GAP_SHAPES, STATE_COLUMNS, audit_window

MIB = 1024**2
MAX_PAGES = 150000  # structural bound, NOT an additional request/scan quota
MAX_WINDOWS = 16039
HEX = re.compile('[a-f0-9]{64}')
TABLES = {
    'windows': ('binding', 'request', 'series', 'cursor', 'pages', 'status'),
    'pages': ('binding', 'ordinal', 'raw_path', 'raw_sha', 'part_path', 'part_sha',
              'selected', 'written', 'unchanged', 'revisions', 'min_ms', 'max_ms'),
    'current_events': ('series', 'event_key', 'digest', 'binding', 'page', 'row_no'),
    'revisions': ('series', 'event_key', 'old_digest', 'new_digest', 'old_binding',
                  'old_page', 'new_binding', 'new_page'),
    'pending': ('binding', 'ordinal', 'raw_sha'),
    'capture_scopes': ('binding', 'capture_id', 'request_sha'),
}
PRIMARY_KEYS = {
    'windows': ('binding',), 'pages': ('binding', 'ordinal'),
    'current_events': ('series', 'event_key'),
    'revisions': ('new_binding', 'new_page', 'event_key'),
    'pending': ('binding',), 'capture_scopes': ('binding',),
}
SIDECARS = ('journal.sqlite-wal', 'journal.sqlite-shm', 'journal.sqlite-journal')


def _pin(value):
    return isinstance(value, str) and HEX.fullmatch(value) is not None


def _state(value, kind):
    require(isinstance(value, dict) and set(value) == STATE_COLUMNS
        and isinstance(value['request'], str) and len(value['request']) <= 16384,
        'V06_INVENTORY_EXACT_WINDOW_COLUMNS')
    document = json.loads(value['request'])
    request = (MinuteRequest if kind == 'minute' else Request)(**document)
    binding, _ = request_binding(request)
    require((request.kind == 'minute') == (kind == 'minute')
        and binding == value['binding']
        and encoded(document).decode() == value['request']
        and value['series'] == encoded([request.kind, request.instrument['inst_id']]).decode()
        and type(value['pages']) is int and 0 <= value['pages'] <= MAX_PAGES
        and value['status'] in {'IN_PROGRESS', 'PAGE_COMMITTED_NOT_COMPLETE',
                               'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}
        and (value['cursor'] is None or isinstance(value['cursor'], str)
             and 1 <= len(value['cursor']) <= 19 and value['cursor'].isdigit()),
        'V06_INVENTORY_EXACT_WINDOW_REQUEST_BINDING')
    require((value['pages'] == 0) == (value['status'] == 'IN_PROGRESS')
        and (value['pages'] != 0 or value['cursor'] is None),
        'V06_INVENTORY_WINDOW_CHECKPOINT_SHAPE')
    if value['cursor'] is not None:
        # A boundary-reaching page can legitimately move below request.start_ms.
        require(int(value['cursor']) <= request.end_ms,
            'V06_INVENTORY_CURSOR_NOT_AFTER_WINDOW')
    return request


class _Inventory:
    def __init__(self, db, check, kind):
        self._db, self._check, self.kind = db, check, kind
        self._cursors, self._closed = set(), False

    def close(self):
        """Close suspended streams BEFORE the immutable database is closed.

        A callback exception can retain a window/page generator in its traceback.
        Its later finalizer must not try to close a cursor on an already-closed
        database or hide the original integrity/budget failure as unraisable.
        """
        self._closed = True
        while self._cursors:
            self._cursors.pop().close()

    def _rows(self, sql, args=(), *, maximum):
        require(not self._closed, 'V06_INVENTORY_STREAM_CLOSED')
        self._check()
        cursor = self._db.execute(sql, args)
        self._cursors.add(cursor)
        count = 0
        try:
            while True:
                require(not self._closed, 'V06_INVENTORY_STREAM_CLOSED')
                self._check()
                batch = cursor.fetchmany(32)
                if not batch:
                    break
                for value in batch:
                    require(not self._closed, 'V06_INVENTORY_STREAM_CLOSED')
                    count += 1
                    require(count <= maximum, 'V06_INVENTORY_QUERY_ROW_BOUND')
                    yield dict(value)
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    def windows(self):
        """Primary-key order, one <=16KiB request at a time; no fetchall."""
        for value in self._rows('SELECT * FROM windows ORDER BY binding', maximum=MAX_WINDOWS):
            request = _state(value, self.kind)
            yield value, request

    def pages(self, state, request):
        expected = _state(state, self.kind)
        require(type(request) is type(expected) and request == expected,
            'V06_INVENTORY_EXACT_PAGE_REQUEST')
        for page in self._rows('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',
                (state['binding'],), maximum=MAX_PAGES):
            header(page, request)
            yield page

    def pending(self):
        """Uncommitted evidence stays distinct from accepted page ordinals."""
        for value in self._rows('SELECT * FROM pending ORDER BY binding', maximum=MAX_WINDOWS):
            require(_pin(value['binding']) and _pin(value['raw_sha'])
                and type(value['ordinal']) is int and 0 <= value['ordinal'] <= MAX_PAGES,
                'V06_INVENTORY_EXACT_PENDING_ROW')
            windows = list(self._rows('SELECT * FROM windows WHERE binding=?',
                (value['binding'],), maximum=1))
            require(len(windows) == 1, 'V06_INVENTORY_PENDING_ORPHAN_WINDOW')
            _state(windows[0], self.kind)
            require(value['ordinal'] == windows[0]['pages'],
                'V06_INVENTORY_PENDING_NEXT_UNCOMMITTED_ORDINAL')
            require(windows[0]['status'] not in {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'},
                'V06_INVENTORY_PENDING_TERMINAL_WINDOW')
            yield value

    def counts(self):
        """Fixed six native COUNTs, never a Python materialization of events.

        COUNT IO is not covered by the explicit original-DB hash charge.
        Actual outer process-rchar/CPU/RSS/whole scan caps remain mandatory.
        No general SQL function or arbitrary table name is admitted.
        """
        limit = 300 if self.kind == 'minute' else 100
        bounds = dict(windows=MAX_WINDOWS, pages=MAX_PAGES,
            revisions=MAX_PAGES*limit, pending=MAX_WINDOWS, capture_scopes=MAX_WINDOWS,
            current_events=MAX_PAGES*limit)
        result = {}
        for name, bound in bounds.items():
            values = list(self._rows('SELECT COUNT(*) AS n FROM '+name, maximum=1))
            require(len(values) == 1 and set(values[0]) == {'n'}
                and type(values[0]['n']) is int and 0 <= values[0]['n'] <= bound,
                'V06_INVENTORY_BOUNDED_GLOBAL_COUNT')
            result[name] = values[0]['n']
        return result

    def current(self, state, request, event_ms):
        """Compatibility point lookup; acceptance should use current_batch.

        Returning a row is not a digest comparison or full-store proof. The
        batch/window connection owns source digests and committed-table
        cardinality; lifecycle/coverage/reader acceptance stays separate.
        """
        return self.current_batch(state, request, [event_ms]).get(event_ms)

    def current_batch(self, state, request, event_times):
        """One indexed SELECT for one <=300/100-key page, not one per row.

        Validate the frozen request once per page. No full-store map/scan,
        missing-row synthesis or source DB writes. The caller still owns
        actual process-rchar accounting, all digests and global cardinality.
        """
        expected = _state(state, self.kind)
        limit = 300 if self.kind == 'minute' else 100
        require(type(request) is type(expected) and request == expected
            and isinstance(event_times, (list, tuple)) and len(event_times) <= limit
            and all(type(t) is int and request.start_ms <= t < request.end_ms
                    for t in event_times) and len(set(event_times)) == len(event_times),
            'V06_INVENTORY_CURRENT_REQUEST_KEY')
        if not event_times:
            self._check()
            return {}
        keys = {str(t): t for t in event_times}
        sql = ('SELECT * FROM current_events WHERE series=? AND event_key IN ('
               + ','.join('?' for _ in keys) + ')')
        result = {}
        for value in self._rows(sql, (state['series'], *keys), maximum=len(keys)):
            key = value['event_key']
            require(value['series'] == state['series'] and key in keys
                and keys[key] not in result and _pin(value['digest']) and _pin(value['binding'])
                and type(value['page']) is int and 0 <= value['page'] < MAX_PAGES
                and type(value['row_no']) is int and 0 <= value['row_no'] < limit,
                'V06_INVENTORY_CURRENT_EVENT_POINTER')
            result[keys[key]] = value
        return result


@contextmanager
def open_inventory(root, pin, *, kind, guard, terminal_guard, charge):
    """Open only an already settled, independently pinned original DB.

    pin is exactly {sha256, identity:[dev,ino,size,mtime_ns,ctime_ns]}; keep
    nanoseconds as Python integers. Hash the pinned read-only/no-follow FD,
    then give SQLite that SAME inode via /proc/self/fd, mode=ro&immutable=1.
    No WAL may exist: immutable mode MUST NOT silently ignore an active WAL.
    All SQL is read-only with bounded cache/no mmap/no extension loading.
    """
    require(kind in {'minute', 'metrics'} and callable(guard)
        and callable(terminal_guard) and callable(charge), 'V06_INVENTORY_EXPLICIT_ADMISSION')
    terminal_guard(); guard()  # no path/file access before actual caller gate
    require(isinstance(pin, dict) and set(pin) == {'sha256', 'identity'}
        and _pin(pin['sha256']) and isinstance(pin['identity'], list)
        and len(pin['identity']) == 5
        and all(type(n) is int and n >= 0 for n in pin['identity'])
        and 0 < pin['identity'][2] <= 16*1024**3, 'V06_INVENTORY_EXACT_DB_PIN')
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir()
        and not root.is_symlink(), 'V06_INVENTORY_PHYSICAL_ROOT')
    before = _identity(root.stat(follow_symlinks=False))
    directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    file_fd = db = inventory = None
    try:
        def check():
            guard()
            require(root.resolve() == root and _identity(os.fstat(directory_fd)) == before
                == _identity(root.stat(follow_symlinks=False)), 'V06_INVENTORY_ROOT_CHANGED')
            for name in SIDECARS:
                try:
                    os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                require(False, 'V06_INVENTORY_UNSETTLED_SIDECAR_REFUSED')
            if file_fd is not None:
                require(list(_identity(os.fstat(file_fd))) == pin['identity']
                    == list(_identity(os.stat('journal.sqlite', dir_fd=directory_fd,
                                              follow_symlinks=False))), 'V06_INVENTORY_DB_CHANGED')

        check()
        file_fd = os.open('journal.sqlite', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                          dir_fd=directory_fd)
        info = os.fstat(file_fd)
        require(stat.S_ISREG(info.st_mode) and info.st_dev == before[0],
            'V06_INVENTORY_REGULAR_SAME_DEVICE_DB')
        check()
        digest = hashlib.sha256()
        offset = 0
        while offset < info.st_size:
            check()
            size = min(MIB, info.st_size-offset)
            charge('read_bytes', size)  # reserve before IO; never refund
            raw = os.pread(file_fd, size, offset)
            require(len(raw) == size, 'V06_INVENTORY_SHORT_DB_READ')
            digest.update(raw); offset += size
        require(digest.hexdigest() == pin['sha256'], 'V06_INVENTORY_DB_HASH')
        terminal_guard(); check()
        db = sqlite3.connect('file:/proc/self/fd/'+str(file_fd)+'?mode=ro&immutable=1',
                             uri=True, timeout=0, isolation_level=None)
        check()
        db.row_factory = sqlite3.Row
        db.enable_load_extension(False)
        for pragma in ('query_only=ON', 'trusted_schema=OFF', 'mmap_size=0',
                       'cache_size=-4096', 'temp_store=MEMORY'):
            db.execute('PRAGMA '+pragma)
        # Bound individual cells and SQL allocations; no history-sized result.
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 65536)
        db.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 4096)
        objects = db.execute("SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'")
        names = {}
        for item in objects:
            require(item['type'] == 'table' and item['name'] in TABLES
                and len(names) < len(TABLES), 'V06_INVENTORY_EXACT_SCHEMA_OBJECTS')
            names[item['name']] = True
        require(set(names) == set(TABLES), 'V06_INVENTORY_MISSING_TABLE')
        for name, columns in TABLES.items():
            actual = list(db.execute('PRAGMA table_info('+name+')'))
            keys = tuple(row['name'] for row in sorted(actual, key=lambda row: row['pk'])
                         if row['pk'])
            require(tuple(row['name'] for row in actual) == columns
                and keys == PRIMARY_KEYS[name], 'V06_INVENTORY_SCHEMA_COLUMNS_OR_PRIMARY_KEY')
        # Fixed native COUNT(*) is the only admitted function. No scalar/UDF,
        # extension, write, ATTACH or PRAGMA after setup; additional to kernel RO.
        db.set_authorizer(lambda action, _one, _two, database, source:
            sqlite3.SQLITE_OK if source is None and (
                action in {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ}
                and database in {None, 'main'} or action == sqlite3.SQLITE_FUNCTION
                and _one is None and _two == 'count' and database is None)
            else sqlite3.SQLITE_DENY)
        failure = []
        def progress():
            try:
                check()
                return 0
            except BaseException as exc:
                failure.append(exc)
                return 1
        db.set_progress_handler(progress, 10000)
        try:
            check()
            inventory = _Inventory(db, check, kind)
            yield inventory
            check(); terminal_guard()
        except sqlite3.OperationalError:
            if failure:
                raise failure[0]
            raise
    finally:
        if inventory is not None:
            inventory.close()
        if db is not None:
            db.close()
        if file_fd is not None:
            os.close(file_fd)
        os.close(directory_fd)


def audit_committed_windows(inventory, *, audit, consume, report, reconcile_current=False,
                            reconcile_coverage=False):
    """Wire the actual inventory to existing page/window auditors, streaming.

    audit must be the separately admitted physical page auditor. No callback,
    local cursor match or summary here certifies global source completeness,
    reader benchmark, quarantine recovery or publication. reconcile_current
    additionally checks each selected source digest and every written locator
    using one bounded indexed lookup per page, plus exact global cardinality
    and an empty revision table. No history-sized current-event collection.
    Pending source evidence stays unresolved/blocking, never discarded or
    accepted by a committed-table consistency proof. reconcile_coverage needs
    current reconciliation and counts native1m/5m grids during that SAME
    newest-first page scan. Counts are per REQUESTED window, not the deduped
    whole-plan union; missing unregistered windows/lifecycle/accepted overlap
    still require independent plan/coverage qualification.
    """
    require(isinstance(inventory, _Inventory) and all(callable(c) for c in
        (audit, consume, report)) and type(reconcile_current) is bool
        and type(reconcile_coverage) is bool and (not reconcile_coverage or reconcile_current),
        'V06_INVENTORY_EXPLICIT_STREAM_CONNECTION')
    counts = None
    pending = 0
    if reconcile_current:
        counts = inventory.counts()
        require(counts['revisions'] == 0 and counts['capture_scopes'] == 0,
            'V06_INVENTORY_GLOBAL_REVISION_OR_CAPTURE_SCOPE_BLOCKS')
        for _ in inventory.pending():
            pending += 1
        require(pending == counts['pending'], 'V06_INVENTORY_GLOBAL_PENDING_COUNT_MISMATCH')
    windows = pages = selected = written = revisions = 0
    current_rows = 0
    grid_points = grid_missing = complete_grids = 0
    gap_shape_points = dict.fromkeys(GAP_SHAPES, 0)
    gap_shape_runs = dict.fromkeys(GAP_SHAPES, 0)
    for state, request in inventory.windows():
        def audit_connected(page, bound_request):
            nonlocal current_rows
            proof = audit(page, bound_request)
            if reconcile_current:
                checked = reconcile_page_current(page, bound_request, proof,
                    lookup=lambda times: inventory.current_batch(state, bound_request, times))
                current_rows += checked['selected_source_rows_checked']
            return proof
        result = audit_window(state, request, inventory.pages(state, request), audit=audit_connected,
            consume=lambda rows: consume(state, request, rows), reconcile_grid=reconcile_coverage)
        if reconcile_coverage:
            coverage = result['grid_coverage']
            grid_points += coverage['unique_grid_points']
            grid_missing += coverage['missing_grid_points']
            complete_grids += coverage['requested_grid_complete']
            for shape in GAP_SHAPES:
                gap_shape_points[shape] += coverage['gap_shape_points'][shape]
                gap_shape_runs[shape] += coverage['gap_shape_runs'][shape]
        report(result)
        windows += 1; pages += result['pages_audited']
        selected += result['selected_source_rows']; written += result['written_rows']
        revisions += result['revision_rows']
    if reconcile_current:
        # Every written source row owns its distinct exact current locator.
        # Equality with the TOTAL current count therefore excludes extra or
        # orphan current keys, including keys from unknown/unvisited series.
        require(counts['windows'] == windows and counts['pages'] == pages
            and counts['current_events'] == written and current_rows == selected
            and revisions == 0, 'V06_INVENTORY_GLOBAL_COMMITTED_CARDINALITY_MISMATCH')
    return dict(status='READONLY_COMMITTED_WINDOW_CHAINS_AUDITED_NOT_GLOBAL_ACCEPTANCE',
        windows=windows, pages=pages, selected_source_rows=selected, written_rows=written,
        revision_rows=revisions, page_current_rows_checked=current_rows,
        page_current_reconciliation_enabled=reconcile_current,
        current_events_reconciled=reconcile_current,
        global_current_cardinality_verified=reconcile_current,
        global_revision_table_empty=reconcile_current, global_counts=counts,
        unresolved_pending_rows=pending if reconcile_current else None,
        pending_evidence_blocks_release=pending > 0 if reconcile_current else None,
        requested_window_grid_counting_enabled=reconcile_coverage,
        requested_window_unique_grid_points=grid_points if reconcile_coverage else None,
        requested_window_missing_grid_points=grid_missing if reconcile_coverage else None,
        requested_window_gap_shape_points=gap_shape_points if reconcile_coverage else None,
        requested_window_gap_shape_runs=gap_shape_runs if reconcile_coverage else None,
        requested_windows_with_complete_grid=complete_grids if reconcile_coverage else None,
        source_history_complete=False, data_accepted=False, consumer_released=False,
        runtime_writes=0, raw_deleted=0)
