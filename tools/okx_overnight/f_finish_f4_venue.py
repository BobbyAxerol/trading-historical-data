"""Bounded published-venue incremental windows and shared-metered transport.

The host must authenticate certificates against the actual F release chain;
supplied hashes are not source proof. No launcher, GET, repair, publication or
timer runs on import. Reuse the native request/parser and N04 fsync/backoff/
ledger wire, never a withdrawn N204 runner or archive-volume substitution.
"""
from dataclasses import asdict,dataclass
import re

from collectors.okx.venue_bars import DAY,MINUTE,Instrument,RATIO_FIELDS,require
from collectors.okx.venue_journal import Request
from collectors.okx.venue_native_rest import CORE5,MinuteRequest
from tools.okx_overnight.n04_wire import JsonWire
from tools.okx_overnight.f4_production18_wire_wall import WireWall
from tools.okx_overnight.f_finish_f4_wire import ReplayWire
from tools.okx_overnight.f_finish_f4_core_window import bounded_window

DATASETS={'minute':'okx_ohlcv_1m_v1','daily':'okx_daily_universe_v1',
    **{kind:'okx_futures_metrics_5m_v1' for kind in ('open_interest',*RATIO_FIELDS)}}
NATIVE_RESPONSE_BYTES=128*1024
MAX_CYCLE_GETS=675


def pin(value):
    require(type(value) is str and bool(re.fullmatch('[0-9a-f]{64}',value)),
        'F4_VENUE_ORIGINAL_SNAPSHOT_AND_COVERAGE_CERTIFICATE_SHA256')
    return value


@dataclass(frozen=True)
class Frontier:
    kind:str
    instrument:Instrument
    covered_from_ms:int
    certified_end_ms:int  # EXCLUSIVE, accepted coverage, not last observed row.
    snapshot_sha256:str
    certificate_sha256:str

    def validate(self):
        require(self.kind in DATASETS and type(self.instrument) is Instrument,
            'F4_VENUE_EXACT_PUBLISHED_NATIVE_SERIES_KIND')
        inst=self.instrument.validate();pin(self.snapshot_sha256);pin(self.certificate_sha256)
        step=DAY if self.kind=='daily' else MINUTE if self.kind=='minute' else 5*MINUTE
        require(type(self.covered_from_ms) is type(self.certified_end_ms) is int
            and 0<self.covered_from_ms<self.certified_end_ms
            and self.covered_from_ms%step==self.certified_end_ms%step==0,
            'F4_VENUE_CERTIFIED_HALF_OPEN_GRID_NOT_MAX_TIMESTAMP')
        if self.kind not in {'minute','daily'}:
            require(inst.inst_type=='SWAP' and inst.inst_id in {base+'-USDT-SWAP' for base in CORE5},
                'F4_VENUE_ONLY_PUBLISHED_CORE5_NATIVE_METRICS')
        if self.kind=='minute':
            # Keep the exact already implemented spot/core5/BTC-ETH delivery
            # source scope. Lifecycle/accepted membership still host gates.
            MinuteRequest('minute',asdict(inst),self.covered_from_ms,self.certified_end_ms).params()
        return step


@dataclass(frozen=True)
class Window:
    frontier:Frontier
    start_ms:int
    end_ms:int
    bootstrap:object=None

    @property
    def new_start_ms(self):
        return self.start_ms if self.bootstrap is not None else self.frontier.certified_end_ms

    def request(self):
        step=self.frontier.validate()
        require(type(self.start_ms) is type(self.end_ms) is int
            and self.frontier.covered_from_ms<=self.start_ms<self.end_ms
            and self.start_ms%step==self.end_ms%step==0,'F4_VENUE_EXACT_INCREMENTAL_GRID')
        if self.bootstrap is None:
            require(self.start_ms>=self.frontier.certified_end_ms-(DAY if step==DAY else 5*MINUTE)
                and self.start_ms<self.frontier.certified_end_ms
                and self.end_ms>self.frontier.certified_end_ms
                and self.end_ms-self.start_ms<=step*(300 if self.frontier.kind in {'daily','minute'} else 100),
                'F4_VENUE_BOUNDED_OVERLAP_NO_HISTORICAL_EXPANSION_OR_BACKLOG_JUMP')
        else:
            from tools.okx_overnight.f4gap_bootstrap import Bootstrap
            require(type(self.bootstrap) is Bootstrap,'F4GAP_TYPED_EXPLICIT_BOOTSTRAP_NOT_OVERLAP_WAIVER')
            self.bootstrap.validate(self.frontier)
            require((self.start_ms,self.end_ms)==(self.bootstrap.start_ms,self.bootstrap.end_ms),
                'F4GAP_FROZEN_BOOTSTRAP_RANGE_EXACT')
        inst=self.frontier.instrument
        require(inst.expiry_ms is None or self.end_ms<=inst.expiry_ms,'F4_VENUE_NO_POST_EXPIRY_FETCH')
        if self.frontier.kind=='minute':
            value=MinuteRequest('minute',asdict(inst),self.start_ms,self.end_ms)
        else:
            # Existing Rubik API upper bound is inclusive, our range exclusive.
            upper=self.end_ms if self.frontier.kind=='daily' else self.end_ms-1
            value=Request(self.frontier.kind,asdict(inst),self.start_ms,upper)
        value.params();return value

    def document(self):
        self.request()
        body=dict(dataset_id=DATASETS[self.frontier.kind],frontier=asdict(self.frontier),
            start_ms=self.start_ms,end_ms=self.end_ms,window_end_exclusive=True,
            source_snapshot_sha256=self.frontier.snapshot_sha256,
            coverage_certificate_sha256=self.frontier.certificate_sha256,
            exact_overlap_comparison_required=True,source_empty_is_eof=False,
            accepted_frontier_advanced=False,consumer_released=False)
        if self.bootstrap is not None:
            body.update(bootstrap=self.bootstrap.document(),exact_overlap_comparison_required=False,
                independent_source_audit_required=True,historical_gap_disposition='SOURCE_UNRESOLVED')
        return body


def next_window(frontier,*,now_ms,count=None):
    require(type(frontier) is Frontier,'F4_VENUE_FROZEN_FRONTIER_REQUIRED');step=frontier.validate()
    maximum=300 if frontier.kind in {'minute','daily'} else 100
    if count is None:count=maximum
    require(type(now_ms) is int and now_ms>=frontier.certified_end_ms
        and type(count) is int and 1<=count<=maximum,'F4_VENUE_NATIVE_PAGE_CAP_AND_CLOCK')
    # Two-minute closed-bar lag applies even on a UTC daily boundary.
    eligible=max(0,now_ms-2*MINUTE)//step*step
    inst=frontier.instrument
    if inst.expiry_ms is not None:eligible=min(eligible,inst.expiry_ms//step*step)
    if eligible<=frontier.certified_end_ms:return None
    overlap=DAY if step==DAY else 5*MINUTE
    start=max(frontier.covered_from_ms,frontier.certified_end_ms-overlap)
    end=min(eligible,start+count*step)
    require(end>frontier.certified_end_ms,'F4_VENUE_PAGE_TOO_SMALL_FOR_OVERLAP_AND_NEW_BUCKET')
    return Window(frontier,start,end)


class VenueWire(ReplayWire):
    """Extend only one N04 validator hook with exact frozen venue windows.

    All pacing, dual finite/day admissions, bounded raw fsync, response hashes,
    unknown reservations, two attempts and global Retry-After remain N04's.
    Before passing windows here, authenticate their original certificate,
    snapshot, lifecycle and quarantine membership. Not a generic HTTP client.
    """
    def __init__(self,*,venue_windows,pauses=None,native_pages=(),native_authenticate=None,core_windows=(),**kwargs):
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        from collectors.okx.core_history import HistoryRequest
        require(type(core_windows) is tuple and len(core_windows)<=8
            and all(type(r) is HistoryRequest and r.kind in {'index','funding','borrow'}
                and bounded_window(r) for r in core_windows)
            and len({(r.kind,r.identity) for r in core_windows})==len(core_windows),
            'F4_WIRE_FROZEN_CORE_WINDOWS_NOT_FAILED_A1_OR_GENERIC_TRADES')
        for request in core_windows:request.params()
        self.core_windows=core_windows
        require(type(native_pages) is tuple and len(native_pages)<=4096
            and all(type(value) is NativePage for value in native_pages),
            'F4_WIRE_ONLY_EXPLICIT_IMMUTABLE_NATIVE_PAGE_PLANS')
        items=[value.item() for value in native_pages]
        require(len(items)==len(set(items)),'F4_WIRE_NO_DUPLICATE_NATIVE_REQUEST_PLAN')
        require(native_authenticate is None or callable(native_authenticate),
            'F4_WIRE_NATIVE_REVALIDATION_CALLBACK_NOT_BOOLEAN')
        self.native_pages=native_pages;self.native_authenticate=native_authenticate
        require(type(venue_windows) is tuple and len(venue_windows)<=4096
            and all(type(value) is Window for value in venue_windows),'F4_VENUE_FROZEN_BOUNDED_WINDOWS')
        require(len(venue_windows)+len(native_pages)<=4096,'F4_WIRE_COMBINED_PAGE_PLAN_CAP')
        keys=[]
        for value in venue_windows:
            value.request();keys.append((value.frontier.kind,value.frontier.instrument.inst_id))
        require(len(keys)==len(set(keys)),'F4_VENUE_AMBIGUOUS_SERIES_WINDOW')
        if pauses is not None:
            from tools.okx_overnight.f_finish_f4_pauses import Registry
            require(type(pauses) is Registry and pauses.db is kwargs['ledger'].db,
                'F4_WIRE_ORIGINAL_SHARED_GLOBAL_PAUSE_REGISTRY')
        self.venue_windows=venue_windows;self.pauses=pauses
        self.bootstrap_validation=None;self._gap_revalidation_open=False;self._gap_revalidation_started=False
        super().__init__(**kwargs)

    def _validate(self,path,params):
        # Keep the original finite validator unchanged. An ongoing dispatcher
        # acquires only this exact validated request/Series, never a wildcard
        # item hash or a fake CommissionLedger; the same hook runs in recovery.
        series=self._validate_plan(path,params)
        from tools.okx_overnight.f_finish_f4_ongoing import CycleLedger
        if type(self.ledger) is CycleLedger:
            self.ledger.bind_request(path,params,series=series)
        return series

    def _max_response(self,path,params):
        # Validation still precedes admission/recovery. RFQ retains complete
        # mixed legs; numeric native pages are deliberately smaller. An
        # oversized source is UNKNOWN/retained, never truncated or retried.
        if path in {'/api/v5/rfq/public-trades','/api/v5/public/market-data-history'}:
            return super()._max_response(path,params)
        return NATIVE_RESPONSE_BYTES

    def get(self,path,params):
        self._validate(path,params)
        # Freshness is a forward-IO gate, not a reason to invalidate retained
        # raw during a later independent audit/reconciliation of the capture.
        for window in self.venue_windows:
            if window.bootstrap is not None and path==window.request().path \
                    and params.get('instId')==window.frontier.instrument.inst_id and 'end' in params:
                from tools.okx_overnight.f4gap_revalidation import check
                require(self.bootstrap_validation is not None,'F4GAP_CURRENT_SOURCE_REVALIDATION_BEFORE_CAPTURE')
                current=check(self.bootstrap_validation['observations'],self.venue_windows,now_ms=self.clock_ms())
                require(current['bootstrap']==window.bootstrap.document(),'F4GAP_SAME_FROZEN_ISLAND_NO_MOVED_CLOCK')
        # Original durable cycle-wide admissions, not a counter on each short
        # lived wire. Failures and UNKNOWN attempts count too. This is a STOP,
        # never EOF, a smaller universe or authority to renew the cycle.
        used=self.ledger.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND cycle=?",
            (self.cycle,)).fetchone()[0]
        require(type(used) is int and used<MAX_CYCLE_GETS,
            'F4_ORIGINAL_CYCLE_675_GET_FORWARD_STOP_RETAINED')
        return super().get(path,params)

    def _transport_response(self,url,maximum):
        # All short-lived source adapters share the SAME durable cycle row.
        return WireWall(self.ledger.db,self.cycle).run(
            lambda timeout:self.transport(url,timeout,maximum))

    def _validate_plan(self,path,params):
        require(type(path) is str and type(params) is dict,'F4_VENUE_EXACT_PUBLIC_PARAMETERS')
        if self._gap_revalidation_open:
            from tools.okx_overnight.f4gap_revalidation import items
            if any((path,params)==(v['path'],v['params']) for v in items(self.venue_windows)):
                # Same native series pause registry, financial/day/cycle caps,
                # fsync/hash and bounded wire. This is not a generic allowlist.
                from tools.okx_overnight.f_finish_f4_pauses import venue_series
                w=next(w for w in self.venue_windows if w.bootstrap is not None
                    and w.frontier.instrument.inst_id==params['instId'] and w.request().path==path)
                series=venue_series(w)
                if self.pauses is not None:self.pauses.assert_open(series,now_ms=self.clock_ms())
                return series
        if self.core_windows:
            from collectors.okx.core_history import PATHS
            for request in self.core_windows:
                key='ccy' if request.kind=='borrow' else 'instId'
                if path!=PATHS[request.kind] or params.get(key)!=request.identity:continue
                cursor=params.get('after')
                require(type(cursor) is str and re.fullmatch('[1-9][0-9]{0,18}',cursor)
                    and request.start_ms<int(cursor)<=request.end_ms and params==request.params(int(cursor)),
                    'F4_WIRE_EXACT_FROZEN_CORE_RANGE_AND_NATIVE_PAGE')
                # Original allowlist and shared pause Registry still run.
                super()._validate(path,params)
                if self.pauses is not None:
                    from tools.okx_overnight.f_finish_f4_pauses import legacy_request_series
                    series=legacy_request_series(path,params)
                    self.pauses.assert_open(series,now_ms=self.clock_ms())
                    return series
                return
            require(path not in {PATHS[k] for k in ('index','funding','borrow')},
                'F4_WIRE_CORE_REQUEST_NOT_IN_FROZEN_SCOPE')
        for page in self.native_pages:
            if (path,params)!=page.request():continue
            series=page.admit(now_ms=self.clock_ms(),spreads=self.spreads)
            if self.pauses is not None:self.pauses.assert_open(series,now_ms=self.clock_ms())
            if self.native_authenticate is not None:
                require(self.native_authenticate(page) is None,
                    'F4_WIRE_NATIVE_VALIDATOR_MUST_RAISE_NOT_GREEN_BOOLEAN')
            return series
        for window in self.venue_windows:
            request=window.request()
            if path!=request.path or params.get('instId')!=window.frontier.instrument.inst_id:continue
            key='after' if window.frontier.kind in {'minute','daily'} else 'end'
            cursor=params.get(key)
            if type(cursor) is not str or not re.fullmatch('[1-9][0-9]{0,18}',cursor):continue
            value=int(cursor)
            if window.start_ms<value<=request.end_ms and params==request.params(value):
                if self.pauses is not None:
                    from tools.okx_overnight.f_finish_f4_pauses import venue_series
                    series=venue_series(window)
                    self.pauses.assert_open(series,now_ms=self.clock_ms())
                    return series
                return
        # The old ETH core/RFQ/released-spread/archive scope stays CLOSED and
        # unchanged; it cannot admit our extra fields/native daily or metrics.
        if self.core_windows:
            from collectors.okx.core_history import PATHS
            require(path not in PATHS.values(),'F4_WIRE_NO_UNPLANNED_CORE_OR_FAILED_A1_LEGACY_FALLBACK')
        require(path != '/api/v5/rfq/public-trades' or not any(
            page.kind == 'rfq_packages' for page in self.native_pages),
            'F4_WIRE_RFQ_EXACT_ORIGINAL_PAGE_NO_LEGACY_CURSOR_FALLBACK')
        super()._validate(path,params)
        if self.pauses is not None:
            from tools.okx_overnight.f_finish_f4_pauses import legacy_request_series
            series=legacy_request_series(path,params)
            self.pauses.assert_open(series,now_ms=self.clock_ms())
            return series

    def retained(self,path,params):
        if self.pauses is None:return ReplayWire.retained(self,path,params)
        from tools.okx_overnight.f_finish_f4_revision import retained
        return retained(self,path,params)
