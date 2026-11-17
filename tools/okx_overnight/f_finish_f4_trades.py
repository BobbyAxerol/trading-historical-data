"""Bounded native trades -> ORIGINAL HistoryJournal, not a release grant.

Use a fresh private per-cycle journal and Session.wire(native_pages=(page,),
native_authenticate=bridge.authenticate_page) from wire_factory(page). Each
step recovers the original fsynced response before any GET. Same-ms trades
keep their distinct source IDs; the continuation is an ID, never a timestamp.
This finite bridge requires the original CommissionLedger plus shared Registry.
Source audit is fresh-window only; public overlap/users/CAS and commissioning
remain independent gates. An empty/short/capped page never proves EOF.
"""
from contextlib import contextmanager
from dataclasses import asdict, replace
import fcntl
import hashlib
import os
import stat
import threading

from collectors.okx.catalog import epoch_ms, strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.core_history import HistoryRequest, PATHS, normalize
from collectors.okx.history_ingest import HistoryJournal, MAX_PAGE_BYTES, encoded, fingerprint
from collectors.okx.venue_bars import require
from collectors.okx.venue_page_acceptance import _read, _identity
from collectors.okx.venue_readonly_inventory import TABLES, PRIMARY_KEYS
from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight.n04_budget import costs, identifier
from tools.okx_overnight.n04_wire import exclusive

MIB = 1024**2


def source_rows(request, page, data, *, observed_ms):
    """Validate ALL native rows before filtering. No codec or completeness claim."""
    require(type(request) is HistoryRequest and request.kind == 'trades'
            and type(page) is NativePage and page.kind == 'trades'
            and (page.identity, page.start_ms, page.end_ms) ==
                (request.identity, request.start_ms, request.end_ms)
            and type(data) is list and len(data) <= 100 and type(observed_ms) is int
            and observed_ms >= request.end_ms, 'F4_TRADES_EXACT_BOUNDED_ORIGINAL_RESPONSE')
    page.request(); ids = []; stamps = []; rows = []
    source_sha = hashlib.sha256(encoded(data)).hexdigest()
    for value in data:
        require(type(value) is dict and type(value.get('tradeId')) is str
                and value['tradeId'].isdigit() and str(int(value['tradeId'])) == value['tradeId']
                and 0 < int(value['tradeId']) < 10**16,
                'F4_TRADES_EXACT_POSITIVE_CANONICAL_NATIVE_ID')
        row = normalize(value, request, observed_ms=observed_ms, source_sha256=source_sha)
        ids.append(int(value['tradeId'])); stamps.append(epoch_ms(value['ts']))
        if request.start_ms <= row['event_ts_ms'] < request.end_ms: rows.append(row)
    require(ids == sorted(set(ids), reverse=True) and stamps == sorted(stamps, reverse=True)
            and all(stamp < request.end_ms for stamp in stamps)
            and (page.cursor is None or all(value < page.cursor for value in ids)),
            'F4_TRADES_UNIQUE_DESCENDING_IDS_AND_EXCLUSIVE_ID_CONTINUATION')
    rows.sort(key=lambda row: (row['event_ts_ms'], int(row['trade_id'])))
    return dict(rows=rows, ids=ids, stamps=stamps,
                next_cursor=min(ids) if ids else page.cursor,
                strict_boundary=bool(stamps) and min(stamps) < request.start_ms)


class TradesBridge:
    """Original journal/first wire receipts; no second cursor or replay journal."""
    def __init__(self, journal, request, *, cycle, wire_factory, guard, charge,
                 max_pages=3, coverage_start_ms=None):
        require(type(journal) is HistoryJournal and type(request) is HistoryRequest
                and request.kind == 'trades' and request.bar == '1m' and callable(wire_factory) and callable(guard)
                and callable(charge) and type(max_pages) is int and 1 <= max_pages <= 3,
                'F4_TRADES_ORIGINAL_HISTORY_JOURNAL_AND_FINITE_FACTORY')
        require(coverage_start_ms is None or type(coverage_start_ms) is int
                and coverage_start_ms == request.start_ms,
                'F4_TRADES_NO_UNPROVED_PROJECTED_COVERAGE_FENCE')
        identifier(cycle)
        self.window = NativePage('trades', request.identity, request.start_ms, request.end_ms)
        self.window.request(); request.params()
        self.original, self.request, self.cycle = journal, request, cycle
        self.wire_factory, self.guard, self.charge, self.max_pages = wire_factory, guard, charge, max_pages
        root = journal.root
        require(root.is_absolute() and root.resolve() == root and not root.is_symlink()
                and not journal.lock.closed and not journal.db.in_transaction,
                'F4_TRADES_OWN_PHYSICAL_PRIVATE_JOURNAL')
        self.root_node = (root.stat().st_dev, root.stat().st_ino)
        lock = os.fstat(journal.lock.fileno()); self.lock_node = (lock.st_dev, lock.st_ino)
        database = (root/'journal.sqlite').stat(follow_symlinks=False)
        require(stat.S_ISREG(database.st_mode) and database.st_nlink == 1,
                'F4_TRADES_ORIGINAL_REGULAR_PRIVATE_SQLITE')
        self.db_node = (database.st_dev,database.st_ino)
        self._retained_scope = threading.local(); self.wire_identity = None
        self.check()
        self.binding = HistoryJournal.window(journal, request, capture_id=cycle)
        self._state()

    def check(self):
        self.guard(); journal = self.original
        require(journal.strict_trade_boundary is True,'F4_TRADES_STRICT_NATIVE_BOUNDARY_REQUIRED')
        HistoryJournal._boundary_policy(journal)
        require(not {'window','ingest','recover','audit','state','next_params','pending_path','_part'} & set(vars(journal)),
                'F4_TRADES_NO_INSTANCE_GREEN_JOURNAL_METHOD_OVERRIDE')
        require(not journal.lock.closed and not journal.db.in_transaction,
                'F4_TRADES_LIVE_WRITER_AND_TRANSACTION_BOUNDARY')
        root = journal.root; info = root.stat(); opened = os.fstat(journal.lock.fileno())
        named = (root/'writer.lock').stat(follow_symlinks=False)
        database = (root/'journal.sqlite').stat(follow_symlinks=False)
        require(root.resolve() == root and (info.st_dev,info.st_ino) == self.root_node
                and stat.S_ISREG(opened.st_mode) and opened.st_nlink == named.st_nlink == 1
                and (opened.st_dev,opened.st_ino) == (named.st_dev,named.st_ino) == self.lock_node,
                'F4_TRADES_ORIGINAL_PHYSICAL_ROOT_AND_WRITER_LOCK')
        require(stat.S_ISREG(database.st_mode) and database.st_nlink == 1
                and (database.st_dev,database.st_ino) == self.db_node,
                'F4_TRADES_ORIGINAL_PHYSICAL_SQLITE_NOT_REPLACED')
        fcntl.flock(journal.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _state(self):
        state = HistoryJournal.state(self.original, self.binding)
        require(state['request'] == encoded(asdict(self.request)).decode()
                and type(state['pages']) is int and 0 <= state['pages'] <= self.max_pages
                and state['status'] in {'IN_PROGRESS','PAGE_COMMITTED_NOT_COMPLETE',
                    'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'}
                and (((state['pages'] == 0 or state['status'] == 'SOURCE_EMPTY_UNRESOLVED')
                    and state['cursor'] is None) or
                    type(state['cursor']) is str and state['cursor'].isdigit()
                    and 0 < int(state['cursor']) < 10**16),
                'F4_TRADES_ORIGINAL_WINDOW_CURSOR_AND_PAGE_CAP')
        return state

    @contextmanager
    def _only_retained(self, page):
        old = getattr(self._retained_scope, 'item', None); self._retained_scope.item = page.item()
        try: yield
        finally: self._retained_scope.item = old

    def authenticate_page(self, page):
        """Session callback: exact original next ID OR internal committed replay."""
        self.check(); state = self._state()
        require(type(page) is NativePage and replace(page, cursor=None) == self.window,
                'F4_TRADES_ORIGINAL_FROZEN_WINDOW')
        page.request()
        internal = getattr(self._retained_scope, 'item', None) == page.item()
        cursor = None if state['cursor'] is None else int(state['cursor'])
        require(internal or state['status'] in {'IN_PROGRESS','PAGE_COMMITTED_NOT_COMPLETE'}
                and state['pages'] < self.max_pages and page.cursor == cursor,
                'F4_TRADES_ONLY_ORIGINAL_NEXT_ID_OR_INTERNAL_RETAINED_AUDIT')

    def _restore_revision_pause(self, wire):
        rows = [dict(row) for row in self.original.db.execute(
            'SELECT * FROM revisions WHERE new_binding=? ORDER BY new_page,event_key LIMIT 301', (self.binding,))]
        if not rows: return
        require(len(rows) <= 300, 'F4_TRADES_BOUNDED_ORIGINAL_REVISION_EVIDENCE')
        evidence = encoded(dict(schema='HMD_F4_ORIGINAL_TRADE_REVISION_STOP_V1', binding=self.binding,
                                cycle=self.cycle, revisions=rows))
        require(len(evidence) <= 65536, 'F4_TRADES_BOUNDED_SHARED_REVISION_STOP')
        path = wire.root/('f4-trade-revision-'+self.binding+'.json')
        if path.exists(): require(bounded(path) == evidence, 'F4_TRADES_IMMUTABLE_ORIGINAL_REVISION_EVIDENCE')
        else: exclusive(path,evidence)
        now = wire.clock_ms()
        wire.pauses.pause(self.window.series(),cycle=self.cycle,evidence_sha256=hashlib.sha256(evidence).hexdigest(),
            reason='NATIVE_SOURCE_REVISION',observed_ms=now,now_ms=now)
        require(False, 'F4_TRADES_ORIGINAL_REVISION_STOP_RESTORED_NO_NEW_GET')

    def _wire(self, page, *, restore_only=False):
        self.check(); wire = self.wire_factory(page)
        require(type(wire) is VenueWire and type(wire.ledger) is CommissionLedger
                and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
                and wire.cycle == self.cycle and wire.native_pages == (page,)
                and wire.native_authenticate == self.authenticate_page
                and wire.root.parent != self.original.root and wire.root.parent in self.original.root.parents,
                'F4_TRADES_EXACT_SESSION_DUAL_WIRE_AND_SAME_PRIVATE_PHASE_ROOT')
        identity = (wire.root,wire.ledger.activation,wire.ledger.token,wire.ledger.shared.binding,
                    wire.ledger.db,wire.ledger.fdb,wire.pauses.expected_binding)
        require(self.wire_identity is None or self.wire_identity == identity,
                'F4_TRADES_SAME_ORIGINAL_WIRE_BOTH_LEDGERS_ALL_PAGES')
        self.wire_identity = identity
        # Original journal commit can precede a crash at after_cursor_commit.
        # Restore its revision to the cross-cycle Registry BEFORE auth/transport.
        self._restore_revision_pause(wire)
        if not restore_only: self.authenticate_page(page)
        wire.pauses.assert_open(page.series(), now_ms=wire.clock_ms())
        return wire

    def _proof(self, wire, page, value):
        path, params = page.request(); original = retained(wire, path, params)
        require(original is not None and type(value) is dict and value['token'] == original['token']
                and value['raw'] == original['raw'] and value['receipt'] == original['receipt']
                and encoded(value['rows']) == encoded(decode_envelope(original['raw'])),
                'F4_TRADES_FIRST_ORIGINAL_FSYNCED_WIRE_NO_GET_FALLBACK')
        raw, receipt = original['raw'], original['receipt']; token = identifier(original['token'])
        require(type(raw) is bytes and 0 < len(raw) <= MAX_PAGE_BYTES and receipt.get('http_status') == 200
                and receipt.get('bytes') == len(raw) and receipt.get('response_sha256') == hashlib.sha256(raw).hexdigest()
                and type(receipt.get('observed_at_ms')) is int
                and self.request.end_ms <= receipt['observed_at_ms'] <= wire.clock_ms(),
                'F4_TRADES_EXACT_SOURCE_BYTES_AND_ORIGINAL_OBSERVATION')
        link = wire.ledger._link(token)
        shared = wire.ledger.db.execute('SELECT state,actual FROM reservations WHERE id=?', (token,)).fetchone()
        require(link['state'] == 'RESPONSE_DEBITED' and link['response_bytes'] == len(raw)
                and shared['state'] == 'SETTLED' and strict_json(shared['actual']) == costs(requests=1,response_bytes=len(raw)),
                'F4_TRADES_BOTH_ORIGINAL_FINITE_AND_SHARED_DAY_SETTLEMENTS')
        self.charge('read_bytes', 3*len(raw))
        source_rows(self.request, page, original['rows'], observed_ms=receipt['observed_at_ms'])
        return original

    def step(self):
        """ONE original page. Recover durable pending before considering GET."""
        self.check(); state = self._state()
        page = replace(self.window, cursor=None if state['cursor'] is None else int(state['cursor']))
        # Even terminal/capped windows must restore a committed revision stop.
        if state['status'] in {'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'} or state['pages'] >= self.max_pages:
            # No request is issued for the final unused cursor: construction
            # only restores any original committed stop, without claiming a
            # nonexistent committed receipt or authorizing terminal capture.
            self._wire(page,restore_only=True)
            return dict(state, bridge_status=('PAGE_CAP_UNRESOLVED' if state['status'] not in
                {'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'} else state['status']),
                consumer_released=False, accepted_frontier_advanced=False)
        wire = self._wire(page); path, params = page.request()
        pending = HistoryJournal.pending_path(self.original, self.binding)
        if pending.exists():
            self.charge('read_bytes', MAX_PAGE_BYTES); raw = bounded(pending, MAX_PAGE_BYTES); doc = strict_json(raw)
            require(type(doc) is dict and set(doc) == {'binding','cursor','observed_at_ms','data'}
                    and encoded(doc) == raw and doc['binding'] == self.binding and doc['cursor'] == state['cursor'],
                    'F4_TRADES_ORIGINAL_PENDING_BINDING_CURSOR_AND_BYTES')
            value = retained(wire, path, params)
            require(value is not None, 'F4_TRADES_PENDING_MISSING_FIRST_RECEIPT_NO_GET_FALLBACK')
            value = self._proof(wire, page, value)
            require(doc['observed_at_ms'] == value['receipt']['observed_at_ms']
                    and encoded(doc['data']) == encoded(value['rows']),
                    'F4_TRADES_PENDING_ROWS_AND_ORIGINAL_FIRST_OBSERVATION')
            operation = lambda: HistoryJournal.recover(self.original, self.binding)
        else:
            require(self.original.db.execute('SELECT count(*) FROM pending WHERE binding=?', (self.binding,)).fetchone()[0] == 0,
                    'F4_TRADES_MISSING_DURABLE_PENDING_NO_NEW_GET')
            value = retained(wire, path, params)
            if value is None: value = VenueWire.get(wire, path, params)
            value = self._proof(wire, page, value)
            operation = lambda: HistoryJournal.ingest(self.original, self.binding, value['rows'],
                observed_ms=value['receipt']['observed_at_ms'])
        try: result = operation()
        finally: self._restore_revision_pause(wire)
        return dict(result, consumer_released=False, accepted_frontier_advanced=False)

    def audit_source(self):
        """Bounded fresh-cycle native/raw/current/dual-wire read-only audit.

        Requires a STRICTLY older timestamp witness. Legacy journal stops at
        equality, which alone cannot prove all trades at start_ms were paged.
        Such data stays retained, never silently accepted or refetched here.
        """
        from tools.okx_overnight.f_finish_f4_core_acceptance import _typed
        self.check(); journal = self.original; state = self._state()
        require(state['status'] == 'REQUEST_BOUNDARY_REACHED'
                and 0 < state['pages'] <= self.max_pages
                and journal.db.execute('SELECT count(*) FROM windows').fetchone()[0] == 1
                and journal.db.execute('SELECT count(*) FROM capture_scopes').fetchone()[0] == 1
                and all(journal.db.execute('SELECT count(*) FROM '+name).fetchone()[0] == 0
                    for name in ('pending','revisions')),
                'F4_TRADES_FRESH_OWN_CYCLE_COMPLETED_NOT_EMPTY_OR_CAPPED')
        for name, columns in TABLES.items():
            info = list(journal.db.execute('PRAGMA table_info('+name+')'))
            require(tuple(v['name'] for v in info) == columns and
                    tuple(v['name'] for v in sorted(info,key=lambda v:v['pk']) if v['pk']) == PRIMARY_KEYS[name],
                    'F4_TRADES_EXACT_ORIGINAL_JOURNAL_COLUMNS')
        scope = journal.db.execute('SELECT * FROM capture_scopes').fetchone()
        require(tuple(scope) == (self.binding,self.cycle,hashlib.sha256(encoded(asdict(self.request))).hexdigest()),
                'F4_TRADES_ORIGINAL_CAPTURE_SCOPE')
        changes = journal.db.total_changes; version = journal.db.execute('PRAGMA data_version').fetchone()[0]
        pages = [dict(row) for row in journal.db.execute('SELECT * FROM pages ORDER BY ordinal LIMIT 4')]
        require(len(pages) == state['pages'], 'F4_TRADES_ALL_ORIGINAL_COMMITTED_PAGES')
        cursor = None; owned = {}; expected_current = {}; files = []; receipts = []; lineage = hashlib.sha256()
        for ordinal, committed in enumerate(pages):
            self.check(); page = replace(self.window,cursor=cursor); prefix = self.binding+f'/page-{ordinal:06d}'
            require(committed['binding'] == self.binding and committed['ordinal'] == ordinal
                    and committed['raw_path'] == prefix+'.json', 'F4_TRADES_ORIGINAL_RAW_PAGE_PATH')
            raw, proof = _read(journal.root, committed['raw_path'], committed['raw_sha'], MAX_PAGE_BYTES, self.guard, self.charge)
            files.append(proof); doc = strict_json(raw)
            require(type(doc) is dict and set(doc) == {'binding','cursor','observed_at_ms','data'}
                    and encoded(doc) == raw and doc['binding'] == self.binding
                    and doc['cursor'] == (None if cursor is None else str(cursor)),
                    'F4_TRADES_ORIGINAL_RAW_ID_CURSOR_CHAIN')
            with self._only_retained(page):
                wire = self._wire(page); value = retained(wire,*page.request())
                require(value is not None, 'F4_TRADES_AUDIT_MISSING_WIRE_NO_GET_FALLBACK')
                value = self._proof(wire,page,value)
            require(doc['observed_at_ms'] == value['receipt']['observed_at_ms']
                    and encoded(doc['data']) == encoded(value['rows']), 'F4_TRADES_RAW_FIRST_WIRE_JOIN')
            parsed = source_rows(self.request,page,doc['data'],observed_ms=doc['observed_at_ms'])
            rows = parsed['rows']; stamps = parsed['stamps']
            require(stamps and (committed['min_ms'],committed['max_ms']) == (min(stamps),max(stamps))
                    and committed['selected'] == committed['written'] == len(rows)
                    and committed['unchanged'] == committed['revisions'] == 0,
                    'F4_TRADES_EXACT_FRESH_SOURCE_COUNTS_NO_UNRESOLVED_OVERLAP')
            if rows:
                require(committed['part_path'] == prefix+'.parquet', 'F4_TRADES_ORIGINAL_TYPED_PART_PATH')
                part, proof = _read(journal.root,committed['part_path'],committed['part_sha'],16*MIB,self.guard,self.charge)
                files.append(proof); _typed(part,self.request,rows,self.charge)
            else: require(committed['part_path'] is committed['part_sha'] is None,'F4_TRADES_NO_EMPTY_TYPED_PART')
            for row_no,row in enumerate(rows):
                key = row['event_key']; require(key not in owned, 'F4_TRADES_NO_DUPLICATE_ID_ACROSS_PAGES')
                owned[key] = row; expected_current[key] = dict(series=state['series'],event_key=key,
                    digest=fingerprint(row),binding=self.binding,page=ordinal,row_no=row_no)
            cursor = parsed['next_cursor']
            require(ordinal == len(pages)-1 or min(stamps) >= self.request.start_ms,
                    'F4_TRADES_NO_CAPTURE_AFTER_ORIGINAL_BOUNDARY')
            if ordinal == len(pages)-1:
                require(parsed['strict_boundary'], 'F4_TRADES_EQUAL_START_MS_NOT_PROOF_ALL_SAME_MS_IDS_PAGED')
            receipts.append(dict(token=value['token'],observed_at_ms=doc['observed_at_ms'],
                                 response_sha256=value['receipt']['response_sha256']))
            lineage.update(encoded([committed['raw_sha'],committed['part_sha']])+b'\n')
        require(state['cursor'] == str(cursor), 'F4_TRADES_FINAL_NATIVE_ID_NOT_TIMESTAMP')
        current = [dict(row) for row in journal.db.execute('SELECT * FROM current_events LIMIT 301')]
        require(len(current) <= 300 and len(current) == len(expected_current)
                and len(current) == journal.db.execute('SELECT count(*) FROM current_events').fetchone()[0]
                and {row['event_key']:row for row in current} == expected_current,
                'F4_TRADES_ALL_CURRENT_VALUES_AND_SOURCE_LOCATORS')
        self.check()
        require(journal.db.total_changes == changes and journal.db.execute('PRAGMA data_version').fetchone()[0] == version
                and HistoryJournal.state(journal,self.binding) == state
                and all(_identity((journal.root/p['path']).stat(follow_symlinks=False)) == tuple(p['identity'])
                    and _identity((journal.root/p['path']).parent.stat(follow_symlinks=False)) == tuple(p['directory_identity'])
                    and _identity(journal.root.stat(follow_symlinks=False)) == tuple(p['root_identity']) for p in files),
                'F4_TRADES_ORIGINAL_NATIVE_FILES_AND_CURRENT_UNCHANGED')
        return dict(rows=sorted(owned.values(),key=lambda row:(row['event_ts_ms'],int(row['trade_id']))),
            report=dict(status='F4_PRIVATE_TRADES_NATIVE_RAW_CURRENT_WIRE_PASS_NOT_RELEASE',
                binding=self.binding,pages=len(pages),unique_rows=len(owned),wire_receipts=receipts,
                native_boundary_policy='STRICT_OLDER_NATIVE_TRADE_TIMESTAMP_V1',
                physical_files=files,source_page_lineage_sha256=lineage.hexdigest(),
                continuity='NATIVE_TRADE_ID_PAGES_STRICT_OLDER_TIMESTAMP_WITNESS_NOT_MINUTE_GRID',
                accepted_frontier_advanced=False,source_history_complete=False,consumer_released=False,
                updater_commissioned=False,public_overlap_and_user_gates_required=True))
