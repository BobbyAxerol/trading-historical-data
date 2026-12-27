"""Bounded native Nitro 1m/UTC-daily -> ORIGINAL private Store bridge.

One admitted overlap/new-day window, <=3 original wire pages. This is a usable
capture/recovery/source-audit component, NOT a launcher or commissioning gate.
Call prepare_allocator() first on a fresh per-cycle IncrementalLiquidityStore;
construct Bridge(..., wire_factory=lambda page: session.wire(native_pages=(page,),
native_authenticate=bridge.authenticate_page, spreads=frozen_spreads)). Then
capture(next_page()), recover(page) after interruption, original compact_once,
audit_source(native=True), original build_snapshot and old-preserving
union_locators. No old ledger/Parquet/source rewrite, automatic retry, EOF,
public coverage, release or timer is inferred here.

This bridge requires original finite CommissionLedger OR qualified ongoing
CycleLedger, never a bare RequestLedger/duck-typed adapter or fake finite link.
Actual host/timer and every external acceptance gate remain independent.
"""
from dataclasses import asdict, replace
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import threading

from collectors.okx.catalog import strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.liquidity_pilot.liquidity import Store, Stop, candle_rows, digest, encoded
from collectors.okx.liquidity_pilot.public_snapshot import _verify_value
from collectors.okx.venue_bars import DAY, MINUTE, require
from loaders.okx_liquidity import expected_schema, _path
from tools.okx_overnight.f_finish_f4_liquidity_union import (
    ALLOCATOR_KEY, IdBase, _allocator_state, append_records)
from tools.okx_overnight.f_finish_f4_provenance import wire_identity,response_settlement
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight.n04_budget import identifier
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore
from tools.okx_overnight.n04_wire import MAX_RESPONSE
from tools.okx_overnight.f4_production18_phase import nitro_phase

MIB = 1024**2
PREFIX = 'f4_cursor:nitro_daily:'
SCHEMA = 'HMD_F4_PRIVATE_NATIVE_NITRO_DAILY_V1'


def cadence(window):
    """Separate identities/checkpoints; never downsample a native minute bar."""
    window.request()
    require(window.kind in {'candles_1m','candles_1Dutc'},'F4_NITRO_NATIVE_CANDLE_CADENCE')
    return ('1m',MINUTE,8) if window.kind=='candles_1m' else ('1Dutc',DAY,2)


def semantic(row):
    return {k: v for k, v in row.items() if k not in
            {'received_ts_ms', 'ingested_ts_ms', 'source_sha256', 'source_row'}}


def normalize(page, raw, receipt, *, ingested_ms):
    """ALL original native rows checked BEFORE filtering; no signed-price loss.

    A short/empty page is not EOF. Original normalizer owns exact Decimal
    predicates, native volume units, confirmation and modeled close availability.
    Ingest time is the recorded actual capture clock, never the audit's clock.
    """
    page.request()
    bar,step,maximum=cadence(page)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_RESPONSE,
            'F4_NITRO_EXACT_BOUNDED_NATIVE_DAILY_BODY')
    require(type(receipt) is dict and receipt.get('http_status') == 200
            and type(receipt.get('bytes')) is int and receipt['bytes'] == len(raw)
            and receipt.get('response_sha256') == hashlib.sha256(raw).hexdigest()
            and type(receipt.get('observed_at_ms')) is int
            and type(ingested_ms) is int and 0 < receipt['observed_at_ms'] <= ingested_ms,
            'F4_NITRO_ORIGINAL_FIRST_RECEIPT_AND_ACTUAL_INGEST_CLOCK')
    source = decode_envelope(raw)
    require(type(source) is list and len(source) <= 100, 'F4_NITRO_ORIGINAL_NATIVE_100_ROW_PAGE_CAP')
    values = candle_rows(source, page.identity, bar, receipt['observed_at_ms'], receipt['response_sha256'])
    stamps = []
    for item in source:
        # candle_rows validated native syntax/numbers even for excluded rows.
        stamp = int(item[0]); stamps.append(stamp)
    upper = page.end_ms if page.cursor is None else page.cursor
    require(stamps == sorted(set(stamps), reverse=True)
            and all(0 <= stamp < upper and stamp % step == 0 for stamp in stamps),
            'F4_NITRO_STRICTLY_OLDER_UNIQUE_DESCENDING_NATIVE_UTC_DAYS')
    for value in values:
        value['ingested_ts_ms'] = ingested_ms
    selected = [value for value in values if page.start_ms <= value['event_ts_ms'] < page.end_ms]
    require(len(selected) <= maximum, 'F4_NITRO_ONLY_BOUNDED_NATIVE_CLOSED_WINDOW_NOT_FULL_HISTORY')
    return dict(rows=selected, source_rows=len(source), confirmed_rows=len(values),
                excluded_rows=len(values)-len(selected), next_cursor=min(stamps) if stamps else page.cursor,
                boundary_reached=bool(stamps) and min(stamps) <= page.start_ms,
                source_empty=not stamps)


class Bridge:
    """One original private Store + immutable per-cursor wire factory.

    The factory must return Session.wire(native_pages=(page,), callback=this
    authenticate_page). It cannot change the window, cycle, wire root, shared
    Registry or dual ledger across pages. Host authenticates original released
    spread membership/accepted overlap independently. A fresh per-cycle Store
    avoids silently treating older stored provenance as this response's receipt.
    """
    RAW_KIND = 'f4_nitro_daily'

    def __init__(self, store, window, *, base, cycle, wire_factory, guard, charge,
                 max_pages=3, fault=lambda point: None):
        require(type(store) is IncrementalLiquidityStore and type(window) is NativePage
                and window.kind in {'candles_1m','candles_1Dutc'} and window.cursor is None
                and type(base) is IdBase and callable(wire_factory) and callable(guard)
                and callable(charge) and callable(fault) and type(max_pages) is int and 1 <= max_pages <= 3,
                'F4_NITRO_ORIGINAL_STORE_EXACT_WINDOW_FACTORY_AND_FINITE_THREE_PAGES')
        window.request(); base.validate(); identifier(cycle)
        self.bar,self.step,self.maximum=cadence(window)
        self.schema=SCHEMA if self.step==DAY else 'HMD_F4_PRIVATE_NATIVE_NITRO_MINUTE_V1'
        self.prefix=PREFIX if self.step==DAY else 'f4_cursor:nitro_minute:'
        self.RAW_KIND='f4_nitro_daily' if self.step==DAY else 'f4_nitro_minute'
        self.store, self.window, self.base, self.cycle = store, window, base, cycle
        self.phase_fence=nitro_phase(store)
        def guarded():self.phase_fence.check();guard()
        def charged(field,amount):
            if field=='read_bytes':
                require(type(amount) is int and amount>=0,'F4_NITRO_PHASE_EXACT_LOGICAL_READ')
                self.phase_fence.logical+=amount
            if field=='decode_bytes':
                require(type(amount) is int and amount>=0,'F4_NITRO_PHASE_EXACT_DECODE')
                self.phase_fence.decode+=amount
            self.phase_fence.check();return charge(field,amount)
        self.wire_factory, self.guard, self.charge, self.max_pages, self.fault = wire_factory, guarded, charged, max_pages, fault
        root = Path(store.root)
        require(root.is_absolute() and root.resolve() == root and not root.is_symlink()
                and not store.db.in_transaction, 'F4_NITRO_OWN_PHYSICAL_PRIVATE_STORE')
        self.root_identity = (root.stat().st_dev, root.stat().st_ino)
        self.binding = digest([self.schema, asdict(window), cycle, base.document(), max_pages])
        self.key = self.prefix+self.binding; self.wire_identity = None
        self._retained_scope = threading.local()
        self.lock_path = root/'f4-nitro-writer.lock'
        self.lock = os.open(self.lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(self.lock)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_dev == root.stat().st_dev,
                    'F4_NITRO_PRIVATE_REGULAR_SINGLE_LINK_WRITER_LEASE')
            self.lock_identity = (info.st_dev, info.st_ino)
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.phase_fence.start()
            self.check()
            with store.lock:
                allocation = Store.get(store, ALLOCATOR_KEY)
                require(allocation is not None, 'F4_NITRO_AUTHENTICATED_MONOTONIC_ALLOCATOR_REQUIRED')
                _allocator_state(store.db, base, allocation)
                current = Store.get(store, self.key)
                if current is None:
                    require(store.db.execute("SELECT count(*) FROM meta WHERE k LIKE ?", (self.prefix+'%',)).fetchone()[0] < 4096,
                            'F4_NITRO_BOUNDED_PRIVATE_WINDOW_METADATA')
                    current = dict(schema=self.schema, binding=self.binding, window=asdict(window), cycle=cycle,
                        base=base.document(), max_pages=max_pages, pages=[], next_cursor=None, status='OPEN', stop=None)
                    Store.set(store, self.key, current)
                self._state(current)
        except BaseException:
            self.phase_fence.close();os.close(self.lock); self.lock = None
            raise

    def close(self):
        if self.lock is not None:
            try:self.phase_fence.close()
            finally:os.close(self.lock); self.lock = None

    def __enter__(self): return self
    def __exit__(self, *args): self.close()

    def check(self):
        self.guard()
        require(self.lock is not None and not self.store.db.in_transaction,
                'F4_NITRO_LIVE_OWN_WRITER_LEASE_AND_TRANSACTION_BOUNDARY')
        root = self.store.root; info = root.stat(); named = self.lock_path.stat(follow_symlinks=False)
        opened = os.fstat(self.lock)
        require(root.resolve() == root and (info.st_dev, info.st_ino) == self.root_identity
                and stat.S_ISREG(named.st_mode) and named.st_nlink == opened.st_nlink == 1
                and (named.st_dev, named.st_ino) == (opened.st_dev, opened.st_ino) == self.lock_identity,
                'F4_NITRO_ORIGINAL_PRIVATE_ROOT_AND_WRITER_LEASE_IDENTITY')
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _state(self, value=None):
        state = Store.get(self.store, self.key) if value is None else value
        require(type(state) is dict and set(state) == {'schema','binding','window','cycle','base','max_pages','pages','next_cursor','status','stop'}
                and state['schema'] == self.schema and state['binding'] == self.binding
                and state['window'] == asdict(self.window) and state['cycle'] == self.cycle
                and state['base'] == self.base.document() and state['max_pages'] == self.max_pages
                and type(state['pages']) is list and len(state['pages']) <= self.max_pages
                and state['status'] in {'OPEN','REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED','PAGE_CAP_UNRESOLVED','REVISION_STOP'}
                and len(encoded(state)) <= 65536, 'F4_NITRO_EXACT_RETAINED_PRIVATE_WINDOW_NO_RESET')
        expected = None
        for ordinal, page in enumerate(state['pages']):
            require(type(page) is dict and set(page) == {'ordinal','cursor','item','next_cursor','token','response_sha256','bytes',
                    'observed_ms','ingested_ms','raw_path','source_rows','confirmed_rows','excluded_rows','refs'}
                    and page.get('ordinal') == ordinal and page.get('cursor') == expected
                    and page.get('item') == replace(self.window, cursor=expected).item()
                    and type(page.get('refs')) is list and len(page['refs']) <= self.maximum
                    and type(page['source_rows']) is int and 0 <= page['source_rows'] <= 100
                    and type(page['confirmed_rows']) is int and 0 <= page['confirmed_rows'] <= page['source_rows']
                    and type(page['excluded_rows']) is int and page['confirmed_rows']-page['excluded_rows'] == len(page['refs'])
                    and type(page['bytes']) is int and 0 < page['bytes'] <= MAX_RESPONSE
                    and type(page['observed_ms']) is int and 0 < page['observed_ms'] <= page['ingested_ms'],
                    'F4_NITRO_ORIGINAL_PAGE_CHAIN_AND_BOUNDED_RECORD_REFERENCES')
            identifier(page['token']);identifier(page['response_sha256'])
            require(page['raw_path'] == 'raw/'+page['response_sha256'] and all(type(ref) is dict and
                    set(ref)=={'row_id','revision','source_row','prior_source'} and type(ref['row_id']) is int
                    and ref['row_id'] > self.base.original_max_row_id and type(ref['source_row']) is int
                    and 0 <= ref['source_row'] < page['source_rows'] and type(ref['prior_source']) is bool for ref in page['refs']),
                    'F4_NITRO_EXACT_BOUNDED_MONOTONIC_SOURCE_REFERENCES')
            for ref in page['refs']:identifier(ref['revision'])
            expected = page['next_cursor']
        require(state['next_cursor'] == expected, 'F4_NITRO_EXACT_NEXT_CURSOR_NOT_TIMESTAMP_PLUS_ONE')
        require((state['status']=='REVISION_STOP') == (type(state['stop']) is dict), 'F4_NITRO_EXACT_DURABLE_REVISION_STOP')
        return state

    @contextmanager
    def _only_retained(self, page):
        old = getattr(self._retained_scope,'item',None)
        self._retained_scope.item = page.item()
        try:yield
        finally:self._retained_scope.item = old

    def authenticate_page(self, page):
        """Session callback: actual next cursor OR exact committed audit replay."""
        self.check(); state = self._state()
        require(type(page) is NativePage and replace(page, cursor=None) == self.window,
                'F4_NITRO_ONLY_ORIGINAL_FROZEN_WINDOW')
        page.request()
        committed = next((item for item in state['pages'] if item['item'] == page.item()), None)
        require((committed is not None and getattr(self._retained_scope,'item',None)==page.item()) or
                (state['status'] == 'OPEN' and page.cursor == state['next_cursor']
                and len(state['pages']) < self.max_pages), 'F4_NITRO_ORIGINAL_NEXT_CURSOR_OR_COMMITTED_REPLAY_ONLY')
        # This callback is not a release-membership certificate. Session proves
        # the frozen window/spreads before constructing its exact wire.

    def next_page(self):
        self.check(); state = self._state()
        return replace(self.window, cursor=state['next_cursor']) if state['status'] == 'OPEN' else None

    def _wire(self, page):
        self.check()
        state = self._state()
        if state['status']=='REVISION_STOP':
            require(type(page) is NativePage and replace(page,cursor=None)==self.window and page.cursor==state['next_cursor'],
                    'F4_NITRO_ONLY_STOPPED_ORIGINAL_CURSOR_CAN_RESTORE_PAUSE')
        else:self.authenticate_page(page)
        wire = self.wire_factory(page)
        require(type(wire) is VenueWire
                and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
                and wire.cycle == self.cycle and wire.native_pages == (page,)
                and wire.native_authenticate == self.authenticate_page and page.identity in wire.spreads
                and wire.root.parent in self.store.root.parents,
                'F4_NITRO_EXACT_SESSION_NATIVE_WIRE_ORIGINAL_DUAL_REGISTRY_AND_OWN_PHASE_ROOT')
        identity = wire_identity(wire,cycle=self.cycle)
        require(self.wire_identity is None or self.wire_identity == identity,
                'F4_NITRO_SAME_ORIGINAL_WIRE_AND_BOTH_LEDGERS_ALL_CURSORS')
        self.wire_identity = identity
        state = self._state()
        if state['status'] == 'REVISION_STOP':
            self._pause(wire, state['stop'])
            require(False, 'F4_NITRO_RETAINED_REVISION_STOP_NO_CAPTURE_OR_REPLAY')
        wire.pauses.assert_open(page.series(), now_ms=wire.clock_ms())
        return wire

    def _proof(self, wire, page, value):
        path, params = page.request(); original = retained(wire, path, params)
        require(original is not None and type(value) is dict and value['token'] == original['token']
                and value['raw'] == original['raw'] and value['receipt'] == original['receipt']
                and encoded(value['rows']) == encoded(decode_envelope(original['raw'])),
                'F4_NITRO_EXACT_FIRST_ORIGINAL_FSYNCED_RESPONSE_NO_GET_FALLBACK')
        token = identifier(original['token']); receipt = original['receipt']
        response_settlement(wire,token,response_bytes=len(original['raw']))
        require(type(receipt['observed_at_ms']) is int and 0 < receipt['observed_at_ms'] <= wire.clock_ms(),
                'F4_NITRO_BOTH_ORIGINAL_DAY_AND_FINITE_SETTLEMENTS')
        self.charge('read_bytes', 3*len(original['raw']))
        return original

    def _raw(self, value):
        raw = value['raw']; sha = hashlib.sha256(raw).hexdigest(); store = self.store
        with store.lock:
            existing = store.db.execute('SELECT path,bytes,kind FROM raw WHERE sha=? LIMIT 2', (sha,)).fetchall()
            if not existing:
                self.charge('output_bytes', len(raw)); self.guard()
                with store.db:
                    path, observed_sha = Store.persist_raw(store, raw, self.RAW_KIND)
                require(observed_sha == sha, 'F4_NITRO_ORIGINAL_STORE_RAW_HASH')
            else:
                require(len(existing) == 1 and existing[0] == ('raw/'+sha,len(raw),self.RAW_KIND),
                        'F4_NITRO_EXACT_ORIGINAL_PRIVATE_RAW_METADATA')
                path = existing[0][0]
                self.charge('read_bytes', len(raw))
                require(bounded(_path(store.root,path),MAX_RESPONSE) == raw,
                        'F4_NITRO_PRIVATE_RAW_BYTES_DRIFT')
        self.fault('after_raw_fsync')
        return path

    def _pause(self, wire, stop):
        evidence = encoded(stop)
        wire.pauses.pause(self.window.series(), cycle=self.cycle,
            evidence_sha256=hashlib.sha256(evidence).hexdigest(), reason='NATIVE_SOURCE_REVISION',
            observed_ms=stop['observed_ms'], now_ms=wire.clock_ms())

    def _commit(self, page, wire, value):
        value = self._proof(wire,page,value); state = self._state()
        committed = next((item for item in state['pages'] if item['item'] == page.item()), None)
        if committed is not None:
            require(committed['token'] == value['token'] and committed['response_sha256'] == value['receipt']['response_sha256']
                    and committed['observed_ms'] == value['receipt']['observed_at_ms'],
                    'F4_NITRO_COMMITTED_PAGE_FIRST_RECEIPT_CANNOT_CHANGE')
            return self._report(state, replay=True)
        require(state['status'] == 'OPEN' and page.cursor == state['next_cursor'], 'F4_NITRO_NO_POST_STOP_CURSOR_ADVANCE')
        raw_path = self._raw(value); ingested = wire.clock_ms()
        result = normalize(page,value['raw'],value['receipt'],ingested_ms=ingested)
        refs = []; next_id = Store.get(self.store,ALLOCATOR_KEY)['next_id']; prior = 0
        with self.store.lock:
            for row in result['rows']:
                sha = digest(semantic(row))
                existing = self.store.db.execute('SELECT id,revision,payload FROM records WHERE dataset=? AND record_key=? ORDER BY id LIMIT 3',
                    (row['dataset'],row['record_id'])).fetchall()
                if any(item[1] != sha for item in existing):
                    stop = dict(schema='HMD_F4_NITRO_NATIVE_REVISION_STOP_V1', binding=self.binding,
                        record_key_sha256=hashlib.sha256(row['record_id'].encode()).hexdigest(),
                        previous_revision_sha256=[item[1] for item in existing], new_revision_sha256=sha,
                        response_sha256=value['receipt']['response_sha256'], token=value['token'],
                        raw_path=raw_path, observed_ms=value['receipt']['observed_at_ms'])
                    state['status']='REVISION_STOP';state['stop']=stop
                    Store.set(self.store,self.key,state);self.fault('before_revision_pause');self._pause(wire,stop)
                    require(False,'F4_NITRO_NATIVE_REVISION_RETAINED_AND_GLOBALLY_PAUSED')
                require(len(existing) <= 1, 'F4_NITRO_NO_MULTIPLE_SOURCE_REVISIONS')
                row_id = existing[0][0] if existing else next_id
                if existing: prior += 1
                else: next_id += 1
                refs.append(dict(row_id=row_id,revision=sha,source_row=row['source_row'],prior_source=bool(existing)))
            entry = dict(ordinal=len(state['pages']),cursor=page.cursor,item=page.item(),next_cursor=result['next_cursor'],
                token=value['token'],response_sha256=value['receipt']['response_sha256'],bytes=len(value['raw']),
                observed_ms=value['receipt']['observed_at_ms'],ingested_ms=ingested,raw_path=raw_path,
                source_rows=result['source_rows'],confirmed_rows=result['confirmed_rows'],excluded_rows=result['excluded_rows'],refs=refs)
            state['pages'].append(entry);state['next_cursor']=result['next_cursor']
            state['status']=('SOURCE_EMPTY_UNRESOLVED' if result['source_empty'] else
                'REQUEST_BOUNDARY_REACHED' if result['boundary_reached'] else
                'PAGE_CAP_UNRESOLVED' if len(state['pages']) >= self.max_pages else 'OPEN')
            self.fault('before_records_commit'); self.guard()
            if result['rows']:
                appended = append_records(self.store,self.base,result['rows'],guard=self.guard,state_key=self.key,state=state)
                require(appended['exact_repeats_reported'] == prior and appended['financial_revision_rows_retained'] == 0,
                        'F4_NITRO_ATOMIC_APPEND_MATCHES_ORIGINAL_PLANNED_IDS')
            else:
                Store.set(self.store,self.key,state)
        self.fault('after_records_commit')
        return self._report(state,replay=False)

    def capture(self,page):
        """ONE admitted request, or original retained response; never a retry loop."""
        wire=self._wire(page);path,params=page.request();value=retained(wire,path,params)
        if value is None:
            require(not any(item['item']==page.item() for item in self._state()['pages']),
                    'F4_NITRO_COMMITTED_PAGE_MISSING_ORIGINAL_WIRE_NO_REFETCH')
            value=VenueWire.get(wire,path,params)
        return self._commit(page,wire,value)

    def recover(self,page):
        """No GET fallback; adopt raw-before-cursor or audit an exact prior commit."""
        with self._only_retained(page):
            wire=self._wire(page);path,params=page.request();value=retained(wire,path,params)
            require(value is not None,'F4_NITRO_RECOVERY_REQUIRES_ORIGINAL_RESPONSE_NO_GET_FALLBACK')
            return self._commit(page,wire,value)

    def _report(self,state,*,replay):
        return dict(status=state['status'],binding=self.binding,pages=len(state['pages']),
            rows_referenced=sum(len(page['refs']) for page in state['pages']),
            prior_source_rows_requiring_independent_audit=sum(ref['prior_source'] for page in state['pages'] for ref in page['refs']),
            original_response_reused=replay,next_cursor=state['next_cursor'],source_empty_is_eof=False,
            exact_source_and_native_part_audit_still_required=True,old_public_overlap_audit_still_required=True,
            full_history_certified=False,accepted_frontier_advanced=False,consumer_released=False)

    def audit_source(self,*,native=True):
        """Actual original raw/receipt -> normalized value -> Store/part identity.

        native=False is a useful bounded SQLite/raw diagnostic ONLY, never native
        qualification. Original exact writer/schema/typed checks are used for
        actual parts. Older duplicate Store provenance must be independently
        qualified; it cannot be laundered into this capture's first receipt.
        """
        self.check();state=self._state()
        require(state['status']=='REQUEST_BOUNDARY_REACHED','F4_NITRO_EMPTY_PAGE_CAP_OR_OPEN_NOT_SOURCE_BOUNDARY')
        require(type(native) is bool,'F4_NITRO_EXPLICIT_NATIVE_AUDIT_MODE')
        before=self.store.db.total_changes;expected_ids=set();parts={};stamps=[];lineage=hashlib.sha256();prior=0
        for entry in state['pages']:
            page=replace(self.window,cursor=entry['cursor'])
            with self._only_retained(page):
                wire=self._wire(page)
                value=retained(wire,*page.request());require(value is not None,'F4_NITRO_AUDIT_NO_ORIGINAL_RESPONSE_FALLBACK')
                value=self._proof(wire,page,value)
            require((entry['token'],entry['response_sha256'],entry['observed_ms'],entry['bytes'])==
                (value['token'],value['receipt']['response_sha256'],value['receipt']['observed_at_ms'],len(value['raw'])),
                'F4_NITRO_AUDIT_ORIGINAL_PAGE_AND_FIRST_WIRE_RECEIPT')
            self.charge('read_bytes',entry['bytes']);raw=bounded(_path(self.store.root,entry['raw_path']),MAX_RESPONSE)
            require(raw==value['raw'],'F4_NITRO_AUDIT_EXACT_ORIGINAL_PRIVATE_RAW')
            raw_metadata=self.store.db.execute('SELECT path,bytes,kind FROM raw WHERE sha=? LIMIT 2',(entry['response_sha256'],)).fetchall()
            require(raw_metadata==[(entry['raw_path'],len(raw),self.RAW_KIND)],'F4_NITRO_AUDIT_ALL_ORIGINAL_RAW_LOCATORS')
            result=normalize(page,raw,value['receipt'],ingested_ms=entry['ingested_ms'])
            require(len(result['rows'])==len(entry['refs']) and (result['next_cursor'],result['source_rows'],result['confirmed_rows'],result['excluded_rows'])==
                (entry['next_cursor'],entry['source_rows'],entry['confirmed_rows'],entry['excluded_rows']),
                'F4_NITRO_AUDIT_ALL_PAGE_ROWS_FILTER_COUNTS_AND_CURSOR')
            for row,ref in zip(result['rows'],entry['refs']):
                require(ref['row_id'] not in expected_ids and digest(semantic(row))==ref['revision']
                    and row['source_row']==ref['source_row'],'F4_NITRO_AUDIT_UNIQUE_ALL_ORIGINAL_RECORD_REFERENCES')
                expected_ids.add(ref['row_id']);stamps.append(row['event_ts_ms']);prior+=ref['prior_source']
                actual=self.store.db.execute('SELECT id,dataset,instrument,event_ms,record_key,revision,payload,part FROM records WHERE id=?',(ref['row_id'],)).fetchone()
                require(actual is not None and actual[1:6]==(row['dataset'],row['instrument'],row['event_ts_ms'],row['record_id'],ref['revision']),
                    'F4_NITRO_AUDIT_EXACT_STORE_ID_NATIVE_UNITS_AND_REVISION')
                stored=strict_json(actual[6]);require(semantic(stored)==semantic(row),'F4_NITRO_AUDIT_EVERY_ORIGINAL_SOURCE_VALUE')
                if not ref['prior_source']:
                    require(encoded(stored)==encoded(row),'F4_NITRO_AUDIT_ORIGINAL_FIRST_OBSERVATION_AND_ALL_PROVENANCE_FIELDS')
                if native:
                    require(type(actual[7]) is str,'F4_NITRO_ORIGINAL_NATIVE_MATERIALIZATION_REQUIRED')
                    parts[actual[7]]=True
            lineage.update(encoded(entry)+b'\n')
        require(sorted(stamps)==list(range(self.window.start_ms,self.window.end_ms,self.step)),
                'F4_NITRO_EXACT_REQUESTED_UTC_DAILY_GRID_NOT_MIN_MAX_OR_EOF')
        actual_ids=self.store.db.execute("SELECT id FROM records WHERE dataset='nitro_candle' AND instrument=? AND event_ms>=? AND event_ms<? AND json_extract(payload,'$.bar')=? ORDER BY id LIMIT ?",
            (self.window.identity,self.window.start_ms,self.window.end_ms,self.bar,self.maximum+1)).fetchall()
        require({item[0] for item in actual_ids}==expected_ids,'F4_NITRO_NO_ORPHAN_OR_EXTRA_CURRENT_WINDOW_ROWS')
        typed_rows=0
        if native:
            for relative in parts:typed_rows+=self._audit_part(relative)
        self.check();require(self.store.db.total_changes==before and self._state()==state,'F4_NITRO_SOURCE_AUDIT_MUST_NOT_WRITE_PRIVATE_SOURCE')
        return dict(status='F4_PRIVATE_NITRO_NATIVE_SOURCE_AUDIT_NOT_RELEASE' if native and not prior else
                'F4_PRIVATE_NITRO_PARTIAL_SOURCE_AUDIT_NATIVE_OR_PRIOR_PROVENANCE_STILL_REQUIRED',
            binding=self.binding,pages=len(state['pages']),rows=len(expected_ids),typed_part_rows=typed_rows,
            lineage_sha256=lineage.hexdigest(),native_part_audit_performed=native,
            prior_source_rows_requiring_independent_audit=prior,original_first_observations_preserved=not prior,
            source_qualified_for_this_window=native and not prior,source_history_complete=False,
            old_public_overlap_reader_user_terminal_gates_still_required=True,accepted_frontier_advanced=False,
            consumer_released=False,provider_requests_performed_by_audit=0)

    def _audit_part(self,relative,dataset='nitro_candle'):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self.guard();require(dataset in {'nitro_candle','rfq_package','rfq_leg','rfq_cursor_anomaly'}
            and type(relative) is str and relative.startswith('parquet/dataset='+dataset+'/'),
            'F4_NITRO_ONLY_ORIGINAL_PRIVATE_DAILY_MATERIALIZED_PARTS')
        metadata=self.store.db.execute('SELECT sha,bytes,rows,receipt FROM parts WHERE path=?',(relative,)).fetchone()
        require(metadata is not None,'F4_NITRO_ORIGINAL_PART_RECEIPT_REQUIRED')
        sha,size,count,receipt=metadata;receipt=strict_json(receipt)
        require(type(size) is int and 0<size<=32*MIB and type(count) is int and 0<count<=4096
            and receipt.get('path')==relative and receipt.get('sha256')==sha and receipt.get('bytes')==size
            and receipt.get('rows')==count and receipt.get('exact_readback') is True,
            'F4_NITRO_EXACT_ORIGINAL_PART_METADATA_AND_READBACK_RECEIPT')
        self.charge('read_bytes',65536)
        receipt_raw=bounded(_path(self.store.root,relative).with_suffix('.receipt.json'),65536)
        require(receipt_raw==encoded(receipt),'F4_NITRO_ORIGINAL_FSYNCED_PART_RECEIPT_BYTES')
        self.charge('read_bytes',size);raw=bounded(_path(self.store.root,relative),32*MIB)
        require(len(raw)==size and hashlib.sha256(raw).hexdigest()==sha,'F4_NITRO_PHYSICAL_PART_SHA_AND_BYTES')
        with pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as reader:
            require(reader.schema_arrow.equals(expected_schema(dataset),check_metadata=True)
                and reader.metadata.num_rows==count and 0<reader.num_row_groups<=4
                and sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups))<=48*MIB,
                'F4_NITRO_ORIGINAL_EXACT_NATIVE_SCHEMA_AND_BOUNDED_FOOTER')
            table=reader.read(use_threads=False)
        require(table.get_total_buffer_size()<=16*MIB,'F4_NITRO_NATIVE_DECODE_BYTE_CAP')
        self.charge('decode_bytes',table.get_total_buffer_size())
        locators=self.store.db.execute('SELECT id,event_ms,instrument,revision,payload FROM records WHERE part=? ORDER BY id LIMIT 4097',(relative,)).fetchall()
        require(len(locators)==count and receipt.get('min_row_id')==locators[0][0]
            and receipt.get('max_row_id')==locators[-1][0]
            and receipt.get('min_event_ms')==min(row[1] for row in locators)
            and receipt.get('max_event_ms')==max(row[1] for row in locators),
            'F4_NITRO_ALL_PART_STORE_ROW_CONSERVATION')
        for value,locator in zip(table.to_pylist(),locators):
            row_id,event,instrument,revision,payload=locator
            _verify_value(value,dataset,(row_id,event,instrument,strict_json(payload).get('bar') or '',bytes.fromhex(revision)))
            require(encoded(strict_json(value['payload_json']))==encoded(strict_json(payload)),
                'F4_NITRO_ALL_PART_TYPED_VALUES_AND_ORIGINAL_STORE_PAYLOAD')
        return count
