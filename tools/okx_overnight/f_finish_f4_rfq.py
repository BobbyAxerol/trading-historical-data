"""RFQ public executions -> original Store/ID allocator/native Parquet F4 bridge.

Reuse Nitro's exact lease, first-wire dual settlement, fsynced raw persistence
and physical native-part auditor. RFQ owns its bounded package/cursor protocol:
whole mixed-underlying legs stay together, distinct IDs at equal ms survive,
only strictly older cursor/boundary progress counts; overlap is explicit.
No launcher, GET on import, accepted frontier, release, timer or new ledger.
This bridge accepts only original finite CommissionLedger or explicit qualified
ongoing CycleLedger; actual host/profile and public-overlap/consumer gates remain.
"""
from dataclasses import asdict, replace
import fcntl
import hashlib
import os
import re
import stat
import threading

from collectors.okx.catalog import strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.liquidity_pilot.liquidity import (
    Store, RfqBoundary, decimal_text, digest, encoded, rfq_page_rows, timestamp)
from collectors.okx.venue_bars import require
from loaders.okx_liquidity import _path
from tools.okx_overnight.f_finish_f4_liquidity_union import (
    ALLOCATOR_KEY, IdBase, _allocator_state, _batch, append_records)
from tools.okx_overnight.f_finish_f4_provenance import wire_identity
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_nitro import Bridge as OriginalBridge, semantic
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight.n04_budget import identifier
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore
from tools.okx_overnight.n04_wire import MAX_RESPONSE
from tools.okx_overnight.f4_production18_phase import SourcePhase

SCHEMA = 'HMD_F4_PRIVATE_RFQ_PACKAGES_V2'
PREFIX = 'f4_cursor:rfq_packages:'
DATASETS = ('rfq_package', 'rfq_leg', 'rfq_cursor_anomaly')
MAX_RECORDS = 131072
MAX_EXPANDED_BYTES = 16 * 1024**2
MAX_EXPANDED_ROWS = 16384
ROW_FIXED_BYTES = 2048
ANOMALY_BYTES = 4096
# These are forward STOP fences, not extrapolated all-shape timing claims.
# The fence lasts for this original bridge's complete capture/writer/audit/
# stage lifetime. The common OLD+delta union is separately accounted.
PHASE_CPU_SECONDS = 90
PHASE_READ_BYTES = 256 * 1024**2


def _expansion_limits(byte_limit, row_limit, used_bytes, used_rows):
    require(type(byte_limit) is type(row_limit) is type(used_bytes) is type(used_rows) is int
        and 0 < byte_limit <= MAX_EXPANDED_BYTES and 0 < row_limit <= MAX_EXPANDED_ROWS
        and 0 <= used_bytes <= byte_limit and 0 <= used_rows <= row_limit,
        'F4_RFQ_EXACT_FORWARD_EXPANSION_LIMITS_NO_STAGE_CAP_INCREASE')


def _expansion_projection(source, *, byte_limit, row_limit, used_bytes=0, used_rows=0):
    """Conservative whole-source envelope BEFORE original JSON multiplication.

    Count even non-ETH, out-of-window and repeated packages: they still cost
    normalization/audit work. Serialize each original package only once. The
    JSON string containing its ASCII serialized raw needs at most 2*n+2 bytes;
    promoted metadata/IDs/trade IDs are charged separately. Fixed fields,
    bounded prices/quantities, native IDs and timestamps fit the explicit
    2048-byte envelope per row. No package or leg is truncated to fit.
    """
    _expansion_limits(byte_limit, row_limit, used_bytes, used_rows)
    rows = int(bool(source)); size = ANOMALY_BYTES if source else 0
    for item in source:
        original = encoded(item)
        block, group = item.get('blockTdId', ''), item.get('groupId', '')
        key = ('block:' + block if block else 'group-observation:' + str(group) + ':'
            + hashlib.sha256(original).hexdigest())
        promoted = sum(len(encoded(item.get(k, default))) for k, default in (
            ('groupId', ''), ('strategy', None), ('inverse', None)))
        # Two copies cover the leg's record_id and parent_id; its bounded
        # ':leg:127' suffix is included in ROW_FIXED_BYTES.
        common = ROW_FIXED_BYTES + 2*len(original) + 2 + promoted + 2*len(encoded(key))
        rows += 1 + len(item['legs'])
        size += common * (1 + len(item['legs']))
        size += sum(len(encoded(leg.get('tradeId', ''))) for leg in item['legs'])
        require(used_rows + rows <= row_limit and used_bytes + size <= byte_limit,
            'F4_RFQ_FORWARD_EXPANSION_BUDGET_STOP_RETAINED_BEFORE_ROWS_OR_CURSOR')
    return dict(expanded_source_rows=rows, expanded_source_bytes=size)


def normalize(page, raw, receipt, *, ingested_ms,
              expansion_limit_bytes=MAX_EXPANDED_BYTES, expansion_limit_rows=MAX_EXPANDED_ROWS,
              expanded_used_bytes=0, expanded_used_rows=0):
    """Original normalizer; ALL native timestamps/legs checked before filtering.

    An empty page is unresolved, never EOF. Strict lower-time witness avoids
    losing packages sharing the boundary millisecond. Native endId is opaque
    text, not row_id or ms+1. Overlap anomaly is retained, never silently fixed.
    """
    page.request()
    _expansion_limits(expansion_limit_bytes, expansion_limit_rows, expanded_used_bytes, expanded_used_rows)
    require(page.kind == 'rfq_packages' and type(raw) is bytes and 0 < len(raw) <= MAX_RESPONSE,
        'F4_RFQ_EXACT_BOUNDED_NATIVE_PUBLIC_PACKAGE_BODY')
    require(type(ingested_ms) is int and 0 < ingested_ms <= 2**63-1
        and type(receipt) is dict and receipt.get('http_status') == 200
        and receipt.get('bytes') == len(raw)
        and receipt.get('response_sha256') == hashlib.sha256(raw).hexdigest()
        and type(receipt.get('observed_at_ms')) is int
        and 0 < receipt['observed_at_ms'] <= ingested_ms,
        'F4_RFQ_ORIGINAL_FIRST_RECEIPT_AND_INGEST_CLOCK')
    source = decode_envelope(raw)
    require(type(source) is list and len(source) <= 100, 'F4_RFQ_NATIVE_100_PACKAGE_PAGE_CAP')
    if not source:
        return dict(rows=[], source_rows=0, selected_rows=0, excluded_rows=0,
            next_cursor=page.cursor, source_empty=True, boundary_reached=False, source_overlap=False,
            expanded_source_rows=0, expanded_source_bytes=0)
    stamps = []
    for item in source:
        require(type(item) is dict and type(item.get('legs')) is list
            and 1 <= len(item['legs']) <= 128, 'F4_RFQ_ALL_RAW_PACKAGES_AND_COMPLETE_LEGS')
        block, group = item.get('blockTdId', ''), item.get('groupId', '')
        require((not block or type(block) is str and re.fullmatch(r'\d{1,30}', block))
            and bool(block or group), 'F4_RFQ_ALL_RAW_PACKAGE_IDENTITIES_BEFORE_EXPANSION')
        stamps.append(timestamp(item['cTime']))
        for leg in item['legs']:
            require(type(leg) is dict and type(leg.get('instId')) is str
                and re.fullmatch(r'[A-Z0-9_.-]{3,80}', leg['instId']) and leg.get('side') in {'buy','sell'},
                'F4_RFQ_ALL_RAW_NATIVE_LEG_IDENTITY_AND_SIDE')
            decimal_text(leg['px']);decimal_text(leg['sz'], nonnegative=True)
    require(stamps == sorted(stamps, reverse=True) and max(stamps) <= receipt['observed_at_ms'],
        'F4_RFQ_ORIGINAL_DESCENDING_TIMESTAMPS_NOT_FUTURE')
    projection = _expansion_projection(source, byte_limit=expansion_limit_bytes,
        row_limit=expansion_limit_rows, used_bytes=expanded_used_bytes, used_rows=expanded_used_rows)
    rows, boundary = rfq_page_rows(source, receipt['observed_at_ms'], receipt['response_sha256'],
        page.cursor, route='f4_incremental')
    selected = []
    for row in rows:
        row['ingested_ts_ms'] = ingested_ms
        if row['dataset'] == 'rfq_cursor_anomaly' or page.start_ms <= row['event_ts_ms'] < page.end_ms:
            selected.append(row)
    if selected:_batch(selected)
    require(len(rows) <= projection['expanded_source_rows']
        and sum(len(encoded(row)) for row in rows) <= projection['expanded_source_bytes'],
        'F4_RFQ_ORIGINAL_NORMALIZER_MUST_STAY_WITHIN_FORWARD_ENVELOPE')
    require(len(selected) <= 16384, 'F4_RFQ_BOUNDED_WHOLE_PAGE_NOT_SPLIT_LEGS')
    return dict(rows=selected, source_rows=len(source), selected_rows=len(selected),
        excluded_rows=len(rows)-len(selected), next_cursor=boundary['next_cursor'], source_empty=False,
        boundary_reached=min(stamps) < page.start_ms,
        source_overlap=bool(boundary['equal_ids'] or boundary['newer_ids']), **projection)


class Bridge(OriginalBridge):
    """Shared original lease/raw/native auditor, distinct RFQ checkpoint profile.

    Page state holds <=64 small receipts, not a growing list of every leg.
    Audit re-derives all record locators from original raw and the Store's exact
    unique identity/revision index. Atomic append+cursor uses original allocator;
    only the FIRST original observation can qualify a repeated financial row.
    """
    RAW_KIND = 'f4_rfq_packages'

    def __init__(self, store, window, *, base, cycle, wire_factory, guard, charge,
                 max_pages=64, fault=lambda point: None,
                 expansion_limit_bytes=MAX_EXPANDED_BYTES, expansion_limit_rows=MAX_EXPANDED_ROWS):
        require(type(store) is IncrementalLiquidityStore and type(window) is NativePage
            and window.kind == 'rfq_packages' and window.cursor is None and type(base) is IdBase
            and callable(wire_factory) and callable(guard) and callable(charge) and callable(fault)
            and type(max_pages) is int and 1 <= max_pages <= 64,
            'F4_RFQ_ORIGINAL_STORE_EXACT_WINDOW_AND_FINITE_64_PAGES')
        _expansion_limits(expansion_limit_bytes, expansion_limit_rows, 0, 0)
        self.expansion_limit_bytes, self.expansion_limit_rows = expansion_limit_bytes, expansion_limit_rows
        window.request();base.validate();identifier(cycle)
        self.store,self.window,self.base,self.cycle = store,window,base,cycle
        self.phase_fence = SourcePhase('rfq')
        def guarded():
            self.phase_fence.check(); guard()
        def charged(field, amount):
            if field == 'read_bytes':
                require(type(amount) is int and amount >= 0, 'F4_RFQ_SOURCE_PHASE_EXACT_LOGICAL_READ')
                self.phase_fence.logical += amount
            if field == 'decode_bytes':
                require(type(amount) is int and amount >= 0, 'F4_RFQ_SOURCE_PHASE_EXACT_DECODE')
                self.phase_fence.decode += amount
            self.phase_fence.check(); return charge(field, amount)
        self.wire_factory,self.guard,self.charge,self.max_pages,self.fault = wire_factory,guarded,charged,max_pages,fault
        root = store.root
        require(root.is_absolute() and root.resolve() == root and not store.db.in_transaction,
            'F4_RFQ_PHYSICAL_ORIGINAL_PRIVATE_STORE')
        self.root_identity = (root.stat().st_dev,root.stat().st_ino)
        self.binding = digest([SCHEMA,asdict(window),cycle,base.document(),max_pages,
            expansion_limit_bytes,expansion_limit_rows])
        self.key = PREFIX+self.binding;self.wire_identity = None;self._retained_scope = threading.local()
        self.lock_path = root/'f4-rfq-writer.lock'
        self.lock = os.open(self.lock_path,os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK,0o600)
        try:
            info = os.fstat(self.lock)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_dev == root.stat().st_dev,
                'F4_RFQ_SINGLE_REGULAR_PRIVATE_WRITER_LEASE')
            self.lock_identity = (info.st_dev,info.st_ino);fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.phase_fence.start()
            self.check()
            with store.lock:
                _allocator_state(store.db,base,Store.get(store,ALLOCATOR_KEY))
                state = Store.get(store,self.key)
                if state is None:
                    require(store.db.execute("SELECT 1 FROM records WHERE dataset IN (?,?,?) LIMIT 1",DATASETS).fetchone() is None
                        and store.db.execute('SELECT 1 FROM meta WHERE k LIKE ? LIMIT 1',(PREFIX+'%',)).fetchone() is None,
                        'F4_RFQ_FRESH_PER_CYCLE_STORE_NO_UNAUDITED_PRIOR_PACKAGE_PROVENANCE')
                    state = dict(schema=SCHEMA,binding=self.binding,window=asdict(window),cycle=cycle,
                        base=base.document(),max_pages=max_pages,pages=[],next_cursor=None,status='OPEN',stop=None,
                        expansion_limit_bytes=expansion_limit_bytes,expansion_limit_rows=expansion_limit_rows)
                    Store.set(store,self.key,state)
                self._state(state)
        except BaseException:
            self.phase_fence.close();os.close(self.lock);self.lock = None;raise

    def close(self):
        try:
            if self.lock is not None: self.phase_fence.check(force=True)
        finally:
            self.phase_fence.close();super().close()

    def _state(self, value=None):
        state = Store.get(self.store,self.key) if value is None else value
        require(type(state) is dict and set(state) == {'schema','binding','window','cycle','base','max_pages',
            'pages','next_cursor','status','stop','expansion_limit_bytes','expansion_limit_rows'}
            and state['schema'] == SCHEMA and state['binding'] == self.binding
            and state['window'] == asdict(self.window) and state['cycle'] == self.cycle
            and state['base'] == self.base.document() and state['max_pages'] == self.max_pages
            and type(state['pages']) is list and len(state['pages']) <= self.max_pages
            and state['status'] in {'OPEN','REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED',
                'PAGE_CAP_UNRESOLVED','REVISION_STOP'} and len(encoded(state)) <= 65536,
            'F4_RFQ_EXACT_RETAINED_SMALL_PAGE_STATE_NOT_ALL_LEGS')
        _expansion_limits(self.expansion_limit_bytes, self.expansion_limit_rows, 0, 0)
        require(state['expansion_limit_bytes'] == self.expansion_limit_bytes
            and state['expansion_limit_rows'] == self.expansion_limit_rows
            and self.binding == digest([SCHEMA,asdict(self.window),self.cycle,self.base.document(),
                self.max_pages,self.expansion_limit_bytes,self.expansion_limit_rows]),
            'F4_RFQ_IMMUTABLE_FORWARD_LIMITS_BOUND_TO_ORIGINAL_CHECKPOINT')
        cursor = None;derived = 'OPEN';expanded_bytes = expanded_rows = 0
        for ordinal, entry in enumerate(state['pages']):
            page = replace(self.window,cursor=cursor);page.request()
            require(derived == 'OPEN' and type(entry) is dict and set(entry) == {
                'ordinal','cursor','item','next_cursor','token','response_sha256','bytes','observed_ms',
                'ingested_ms','raw_path','source_rows','selected_rows','excluded_rows','source_overlap',
                'boundary_reached','inserted_rows','exact_repeats','expanded_source_rows','expanded_source_bytes'}
                and entry['ordinal'] == ordinal and entry['cursor'] == cursor
                and entry['item'] == page.item() and type(entry['bytes']) is int and 0 < entry['bytes'] <= MAX_RESPONSE
                and type(entry['observed_ms']) is type(entry['ingested_ms']) is int
                and 0 < entry['observed_ms'] <= entry['ingested_ms']
                and entry['raw_path'] == 'raw/'+entry['response_sha256'], 'F4_RFQ_ORIGINAL_PAGE_RECEIPT_CHAIN')
            identifier(entry['token']);identifier(entry['response_sha256'])
            next_cursor = entry['next_cursor']
            if next_cursor is not None:
                replace(self.window,cursor=next_cursor).request()
                require(cursor is None or int(next_cursor) < int(cursor)
                    or entry['source_rows'] == 0 and next_cursor == cursor,
                    'F4_RFQ_CURSOR_MUST_BECOME_STRICTLY_OLDER')
            else:require(entry['source_rows'] == 0 and cursor is None,'F4_RFQ_NO_ERASED_CURSOR')
            require(all(type(entry[key]) is int and 0 <= entry[key] <= 16384 for key in
                ('source_rows','selected_rows','excluded_rows','inserted_rows','exact_repeats'))
                and entry['source_rows'] <= 100 and entry['selected_rows'] == entry['inserted_rows']+entry['exact_repeats'],
                'F4_RFQ_EXACT_NATIVE_PAGE_AND_ATOMIC_STORE_COUNTS')
            require(type(entry['expanded_source_rows']) is type(entry['expanded_source_bytes']) is int
                and entry['expanded_source_rows'] >= entry['selected_rows'] + entry['excluded_rows']
                and entry['expanded_source_bytes'] >= 0,
                'F4_RFQ_ALL_RAW_ROWS_AND_BYTES_HAVE_FORWARD_RESERVATION')
            expanded_bytes += entry['expanded_source_bytes'];expanded_rows += entry['expanded_source_rows']
            _expansion_limits(self.expansion_limit_bytes,self.expansion_limit_rows,expanded_bytes,expanded_rows)
            require(type(entry['source_overlap']) is type(entry['boundary_reached']) is bool
                and (entry['source_rows'] > 0 or (entry['selected_rows'] == entry['excluded_rows'] == 0
                    and not entry['source_overlap'] and not entry['boundary_reached'] and next_cursor == cursor)),
                'F4_RFQ_EMPTY_PAGE_RETAINS_CURSOR_NOT_EOF_OR_BOUNDARY')
            derived = ('SOURCE_EMPTY_UNRESOLVED' if entry['source_rows'] == 0 else
                'REQUEST_BOUNDARY_REACHED' if entry['boundary_reached'] else
                'PAGE_CAP_UNRESOLVED' if ordinal+1 >= self.max_pages else 'OPEN')
            cursor = next_cursor
        require(state['next_cursor'] == cursor and
            ((state['status']=='REVISION_STOP') == (type(state['stop']) is dict))
            and (state['status'] == derived or state['status'] == 'REVISION_STOP' and derived == 'OPEN'),
            'F4_RFQ_EXACT_ORIGINAL_NEXT_CURSOR_AND_STOP')
        return state

    def _wire(self, page):
        self.check();state = self._state()
        if state['status'] != 'REVISION_STOP':self.authenticate_page(page)
        else:require(page == replace(self.window,cursor=state['next_cursor']), 'F4_RFQ_ONLY_ORIGINAL_STOPPED_PAGE')
        wire = self.wire_factory(page)
        require(type(wire) is VenueWire
            and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
            and wire.cycle == self.cycle and wire.native_pages == (page,)
            and wire.native_authenticate == self.authenticate_page and wire.root.parent in self.store.root.parents,
            'F4_RFQ_EXACT_SESSION_WIRE_BOTH_LEDGERS_AND_SHARED_REGISTRY')
        identity = wire_identity(wire,cycle=self.cycle)
        require(self.wire_identity is None or identity == self.wire_identity, 'F4_RFQ_NO_WIRE_OR_LEDGER_SWITCH')
        self.wire_identity = identity
        if state['status'] == 'REVISION_STOP':
            self._pause(wire,state['stop']);require(False,'F4_RFQ_RETAINED_REVISION_NO_CAPTURE_OR_REPLAY')
        wire.pauses.assert_open(page.series(),now_ms=wire.clock_ms());return wire

    def _commit(self, page, wire, value):
        value = self._proof(wire,page,value);state = self._state()
        prior = next((entry for entry in state['pages'] if entry['item']==page.item()),None)
        if prior is not None:
            require((prior['token'],prior['response_sha256'],prior['observed_ms']) ==
                (value['token'],value['receipt']['response_sha256'],value['receipt']['observed_at_ms']),
                'F4_RFQ_COMMITTED_FIRST_RECEIPT_CANNOT_CHANGE')
            return self._report(state,replay=True)
        require(state['status']=='OPEN' and page.cursor==state['next_cursor'], 'F4_RFQ_NO_POST_STOP_CURSOR_ADVANCE')
        raw_path = self._raw(value);ingested = wire.clock_ms()
        result = normalize(page,value['raw'],value['receipt'],ingested_ms=ingested,
            expansion_limit_bytes=self.expansion_limit_bytes,expansion_limit_rows=self.expansion_limit_rows,
            expanded_used_bytes=sum(p['expanded_source_bytes'] for p in state['pages']),
            expanded_used_rows=sum(p['expanded_source_rows'] for p in state['pages']))
        repeats = 0;seen = {}
        with self.store.lock:
            for row in result['rows']:
                revision = digest(semantic(row));key = (row['dataset'],row['record_id'])
                prior = self.store.db.execute('SELECT revision FROM records WHERE dataset=? AND record_key=? LIMIT 2',key).fetchall()
                if any(p[0] != revision for p in prior) or key in seen and seen[key] != revision:
                    stop = dict(schema='HMD_F4_RFQ_NATIVE_REVISION_STOP_V1',binding=self.binding,
                        record_key_sha256=hashlib.sha256(encoded(key)).hexdigest(),
                        previous_revision_sha256=[p[0] for p in prior]+([seen[key]] if key in seen else []),new_revision_sha256=revision,
                        response_sha256=value['receipt']['response_sha256'],token=value['token'],
                        raw_path=raw_path,observed_ms=value['receipt']['observed_at_ms'])
                    state['status']='REVISION_STOP';state['stop']=stop;Store.set(self.store,self.key,state)
                    self.fault('before_revision_pause');self._pause(wire,stop)
                    require(False,'F4_RFQ_FINANCIAL_REVISION_RETAINED_AND_SHARED_PAUSED')
                repeats += bool(prior) or key in seen;seen[key] = revision
            require(self.store.db.execute('SELECT count(*) FROM records').fetchone()[0]+len(result['rows'])-repeats <= MAX_RECORDS,
                'F4_RFQ_BOUNDED_PRIVATE_RECORD_STORE')
            entry = dict(ordinal=len(state['pages']),cursor=page.cursor,item=page.item(),next_cursor=result['next_cursor'],
                token=value['token'],response_sha256=value['receipt']['response_sha256'],bytes=len(value['raw']),
                observed_ms=value['receipt']['observed_at_ms'],ingested_ms=ingested,raw_path=raw_path,
                **{key:result[key] for key in ('source_rows','selected_rows','excluded_rows','source_overlap',
                    'boundary_reached','expanded_source_rows','expanded_source_bytes')},
                inserted_rows=len(result['rows'])-repeats,exact_repeats=repeats)
            state['pages'].append(entry);state['next_cursor']=result['next_cursor']
            state['status']=('SOURCE_EMPTY_UNRESOLVED' if result['source_empty'] else
                'REQUEST_BOUNDARY_REACHED' if result['boundary_reached'] else
                'PAGE_CAP_UNRESOLVED' if len(state['pages'])>=self.max_pages else 'OPEN')
            self._state(state);self.fault('before_records_commit');self.guard()
            if result['rows']:
                appended = append_records(self.store,self.base,result['rows'],guard=self.guard,state_key=self.key,state=state)
                require(appended['exact_repeats_reported']==repeats and appended['financial_revision_rows_retained']==0,
                    'F4_RFQ_ATOMIC_ALL_LEGS_AND_EXACT_CURSOR_COMMIT')
            else:Store.set(self.store,self.key,state)
        self.fault('after_records_commit');return self._report(state,replay=False)

    def _report(self, state, *, replay):
        return dict(status=state['status'],binding=self.binding,pages=len(state['pages']),
            rows_referenced=sum(p['selected_rows'] for p in state['pages']),next_cursor=state['next_cursor'],
            original_response_reused=replay,source_overlap_observed=any(p['source_overlap'] for p in state['pages']),
            expanded_source_rows=sum(p['expanded_source_rows'] for p in state['pages']),
            expanded_source_bytes=sum(p['expanded_source_bytes'] for p in state['pages']),
            source_empty_is_eof=False,full_history_certified=False,accepted_frontier_advanced=False,
            consumer_released=False,exact_native_and_public_overlap_audits_still_required=True)

    def audit_source(self, *, native=True):
        self.check();state = self._state()
        require(state['status']=='REQUEST_BOUNDARY_REACHED' and type(native) is bool,
            'F4_RFQ_EMPTY_PAGE_CAP_OR_OPEN_IS_NOT_BOUNDARY')
        before = self.store.db.total_changes;seen = {};parts = {};lineage = hashlib.sha256();overlap = False
        expanded_bytes = expanded_rows = 0
        for entry in state['pages']:
            page = replace(self.window,cursor=entry['cursor'])
            with self._only_retained(page):
                wire = self._wire(page);value = retained(wire,*page.request())
                require(value is not None,'F4_RFQ_AUDIT_MISSING_ORIGINAL_RESPONSE_NO_GET')
                value = self._proof(wire,page,value)
            require((entry['token'],entry['response_sha256'],entry['observed_ms'],entry['bytes']) ==
                (value['token'],value['receipt']['response_sha256'],value['receipt']['observed_at_ms'],len(value['raw'])),
                'F4_RFQ_AUDIT_FIRST_ORIGINAL_PAGE_RECEIPT')
            self.charge('read_bytes',entry['bytes']);raw = bounded(_path(self.store.root,entry['raw_path']),MAX_RESPONSE)
            require(raw == value['raw'] and self.store.db.execute('SELECT path,bytes,kind FROM raw WHERE sha=? LIMIT 2',
                (entry['response_sha256'],)).fetchall() == [(entry['raw_path'],len(raw),self.RAW_KIND)],
                'F4_RFQ_AUDIT_PHYSICAL_ORIGINAL_RAW_AND_SOURCE_KIND')
            result = normalize(page,raw,value['receipt'],ingested_ms=entry['ingested_ms'],
                expansion_limit_bytes=self.expansion_limit_bytes,expansion_limit_rows=self.expansion_limit_rows,
                expanded_used_bytes=expanded_bytes,expanded_used_rows=expanded_rows)
            require(all(entry[k] == result[k] for k in ('next_cursor','source_rows','selected_rows','excluded_rows',
                'source_overlap','boundary_reached','expanded_source_rows','expanded_source_bytes')),
                'F4_RFQ_AUDIT_ALL_PACKAGE_COUNTS_AND_BOUNDARY')
            expanded_bytes += result['expanded_source_bytes'];expanded_rows += result['expanded_source_rows']
            repeated = 0
            for row in result['rows']:
                revision = digest(semantic(row))
                found = self.store.db.execute('SELECT id,revision,payload,part FROM records WHERE dataset=? AND record_key=? LIMIT 2',
                    (row['dataset'],row['record_id'])).fetchall()
                require(len(found)==1 and found[0][1]==revision,'F4_RFQ_AUDIT_EXACT_LOGICAL_IDENTITY_REVISION_AND_ALL_LEGS')
                row_id,_,payload,part = found[0];stored = strict_json(payload)
                require(semantic(stored)==semantic(row), 'F4_RFQ_AUDIT_ALL_NATIVE_UNITS_AND_ECONOMIC_VALUES')
                if row_id in seen:
                    require(seen[row_id]==revision,'F4_RFQ_AUDIT_NO_DUPLICATE_REVISION_MASK');repeated += 1
                else:
                    require(encoded(stored)==encoded(row),'F4_RFQ_AUDIT_FIRST_ORIGINAL_OBSERVATION_AND_PROVENANCE')
                    seen[row_id] = revision
                require(len(seen)<=MAX_RECORDS,'F4_RFQ_BOUNDED_AUDIT_KEYS_NOT_ALL_PAYLOADS')
                if native:
                    require(type(part) is str,'F4_RFQ_NATIVE_MATERIALIZATION_REQUIRED')
                    require(part not in parts or parts[part]==row['dataset'],'F4_RFQ_ONE_NATIVE_DATASET_PER_PART')
                    parts[part] = row['dataset']
            require(repeated==entry['exact_repeats'], 'F4_RFQ_AUDIT_ORIGINAL_PAGE_DEDUPE_COUNTS')
            overlap |= result['source_overlap'];lineage.update(encoded(entry)+b'\n')
        count = self.store.db.execute('SELECT count(*) FROM records WHERE dataset IN (?,?,?)',DATASETS).fetchone()[0]
        require(count==len(seen),'F4_RFQ_NO_UNTRACKED_OR_ORPHAN_PACKAGE_LEGS')
        typed = sum(self._audit_part(relative,dataset) for relative,dataset in parts.items()) if native else 0
        self.check();require(before==self.store.db.total_changes and state==self._state(),'F4_RFQ_AUDIT_CANNOT_WRITE_SOURCE')
        return dict(status='F4_PRIVATE_RFQ_NATIVE_SOURCE_AUDIT_NOT_RELEASE' if native else 'F4_PRIVATE_RFQ_RAW_SQLITE_DIAGNOSTIC_ONLY',
            binding=self.binding,pages=len(state['pages']),rows=len(seen),typed_part_rows=typed,
            lineage_sha256=lineage.hexdigest(),native_part_audit_performed=native,
            original_first_observations_preserved=True,source_overlap_observed=overlap,
            source_qualified_for_this_window=native and not overlap,source_history_complete=False,
            old_public_overlap_reader_user_terminal_gates_still_required=True,
            accepted_frontier_advanced=False,consumer_released=False,provider_requests_performed_by_audit=0)
