"""Compose the original SIX released families inside ONE admitted Session.

No host launcher, grant, installer, timer, CAS or implicit latest manifest.
The original host still prices the ENTIRE remaining commissioning pipeline,
freezes this source/plan, reserves both ledgers and inspects actual execution.
Output is a private candidate, not a successful consumer release/updater.
"""
from collections import OrderedDict
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import sqlite3
import time

from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.history_operations import CycleLimits
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import Instrument,DAY,MINUTE,require
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
from collectors.okx.venue_journal import VenueJournal,encoded
from collectors.okx.venue_native_rest import NativeMinuteJournal
from loaders.okx_venue import OHLCV_ID,METRICS_ID,DAILY_ID
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f_finish_f4_readiness as readiness,n04_cycle
from tools.okx_overnight import f_finish_f4_stage as venue_stage
from tools.okx_overnight import f_finish_f4_venue_candidate as venue_candidate
from tools.okx_overnight import f_finish_f4_core_candidate as core_candidate
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge as CoreBridge
from tools.okx_overnight.f_finish_f4_core_window import span_limit
from tools.okx_overnight import f_finish_f4_trade_window as trade_window
from tools.okx_overnight.f_finish_f4_cycle_liquidity import CycleLiquidity
from tools.okx_overnight.f_finish_f4_history_public import PublicHistory,CORE_SCOPE,filters
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_nitro import Bridge as NitroBridge
from tools.okx_overnight.f_finish_f4_public import CycleReaders
from tools.okx_overnight.f_finish_f4_rfq import Bridge as RfqBridge
from tools.okx_overnight.f_finish_f4_trades import TradesBridge
from tools.okx_overnight.f_finish_f4_venue import Frontier,Window
from tools.okx_overnight.f_finish_f4_worker import Session,CANONICAL,pinned
from tools.okx_overnight.f_finish_f4_ongoing_worker import OngoingSession
from tools.okx_overnight.f4_production18_phase import SourcePhase
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

MIB=1024**2
CANDIDATE_BYTES=512*MIB
CANDIDATE_TEMP_BYTES=128*MIB
SPREAD='ETH-USDT_ETH-USDT-SWAP'
VENUE_COUNTS={OHLCV_ID:5,METRICS_ID:5,DAILY_ID:531}


def core_request(profile,*,now_ms,trade_hint=None):
    """Older-first exact overlap. Sparse native events are NOT minute grids."""
    filters(profile)
    require(type(now_ms) is int and all(type(profile[k]) is int for k in
        ('start_ms','last_event_ms','end_ms')) and
        0<profile['start_ms']<=profile['last_event_ms']<profile['end_ms']<=now_ms,
        'F4_CYCLE_CORE_CLOSED_CLOCK')
    closed=(now_ms-2*MINUTE)//MINUTE*MINUTE
    if closed<=profile['end_ms']:return None
    if profile['kind']=='trades':
        return trade_window.request(profile,closed_ms=closed,hint=trade_hint)
    require(trade_hint is None,'F4_CYCLE_TRADE_HINT_NOT_FOR_OTHER_CORE_ROLE')
    last=profile['last_event_ms']
    start=max(profile['start_ms'],min(last//MINUTE*MINUTE,profile['end_ms']-5*MINUTE))
    end=min(closed,start+span_limit(profile['kind']))
    require(profile['start_ms']<=start<=last<profile['end_ms']<end,
        'F4_CYCLE_CORE_NATIVE_OVERLAP_AND_BOUNDED_NEW_RANGE_REQUIRED')
    request=HistoryRequest(profile['kind'],profile['identity'],start,end)
    request.params();return request


def window(document):
    """Reject altered annotations as well as altered request values."""
    require(type(document) is dict and type(document.get('frontier')) is dict,
        'F4_CYCLE_EXACT_VENUE_DOCUMENT')
    data=deepcopy(document['frontier']);data['instrument']=Instrument(**data['instrument'])
    bootstrap=None
    if 'bootstrap' in document:
        from tools.okx_overnight.f4gap_bootstrap import from_document
        bootstrap=from_document(document['bootstrap'])
    result=Window(Frontier(**data),document['start_ms'],document['end_ms'],bootstrap)
    require(result.document()==document,'F4_CYCLE_VENUE_DOCUMENT_ROUNDTRIP');return result


def native_windows(public,*,now_ms,selected_kinds=None):
    """Original SDK proves membership AND last physical rows before any GET."""
    if selected_kinds is not None:
        require(type(selected_kinds) is set and selected_kinds<=
            {'rfq_packages','candles_1m','candles_1Dutc'},'F4RM_EXACT_LIQUIDITY_ROLE_SELECTION')
    pages=[];proofs=[]
    if selected_kinds is None or 'rfq_packages' in selected_kinds:
        rfq_pages,rfq_proofs=_rfq_window(public,now_ms=now_ms)
        pages.extend(rfq_pages);proofs.extend(rfq_proofs)
    for bar,step,count in (('1m',MINUTE,8),('1Dutc',DAY,2)):
        if selected_kinds is not None and 'candles_'+bar not in selected_kinds:continue
        old=PublicHistory.liquidity_tail(public,'nitro_candle',SPREAD,bar=bar);stamp=old['last_observed_event_ms']
        end=min((now_ms-2*MINUTE)//step*step,stamp+count*step)
        require(0<stamp<=now_ms and stamp%step==0,'F4_CYCLE_NITRO_NATIVE_OVERLAP_AND_NEW_CLOSED_BAR')
        if end>stamp+step:pages.append(NativePage('candles_'+bar,SPREAD,stamp,end))
        proofs.append(dict(kind='candles_'+bar,last_observed_event_ms=stamp,physical=old['physical'],
            status='ACTIVE' if end>stamp+step else 'IDLE_NO_NEW_CLOSED_WINDOW',
            original_sdk_exercised=True,maximum_is_not_complete_through=True))
    for page in pages:page.admit(now_ms=now_ms,spreads=(SPREAD,))
    return tuple(pages),proofs


def _rfq_window(public,*,now_ms):
    rfq=PublicHistory.liquidity_tail(public,'rfq_package','ETH_PACKAGE')
    stamp=rfq['last_observed_event_ms'];start=max(1,stamp-5*MINUTE)
    end=min(now_ms-15*MINUTE,stamp+15*MINUTE)
    require(type(now_ms) is int and 0<stamp<=now_ms,'F4_CYCLE_RFQ_NATIVE_TAIL_OVERLAP')
    pages=[]
    if end>stamp:
        require(start<=stamp<end and end-start<=14*DAY,'F4_CYCLE_RFQ_NATIVE_TAIL_OVERLAP')
        pages.append(NativePage('rfq_packages','ETH',start,end))
    proofs=[dict(kind='rfq_packages',last_observed_event_ms=stamp,physical=rfq['physical'],
        status='ACTIVE' if end>stamp else 'IDLE_NO_NEW_CLOSED_WINDOW',
        original_sdk_exercised=True,maximum_is_not_complete_through=True)]
    return tuple(pages),proofs


def freeze(storage,*,now_ms,guard,charge,emit,manifest_sha256=readiness.MANIFEST,trade_sizing_hints=None,
           ongoing_mode=None,rotation_state=None,metrics_bootstrap_proof=None):
    """Read-only actual six-family source plan, no network or admission grant.

    Default baseline de00e259 is deliberate. A scheduled cycle can use only
    an explicit independently admitted host pin after its own prior CAS;
    this function never discovers, follows or authorizes a later manifest.
    ALL 531 daily products are checked, including expired/no-new-window ones.
    """
    if ongoing_mode is not None:
        require(metrics_bootstrap_proof is None,'F4GAP_NO_ONGOING_AUTOMATIC_BOOTSTRAP')
        from tools.okx_overnight.f4rm_bounded_plan import freeze as bounded
        return bounded(storage,now_ms=now_ms,guard=guard,charge=charge,emit=emit,
            manifest_sha256=manifest_sha256,mode=ongoing_mode,rotation_state=rotation_state,
            trade_sizing_hints=trade_sizing_hints)
    require(rotation_state is None,'F4RM_ROTATION_NOT_ALLOWED_IN_FINITE_FULL_SCOPE')
    hints={} if trade_sizing_hints is None else trade_sizing_hints
    require(type(hints) is dict and not set(hints)-{i for k,i in CORE_SCOPE if k=='trades'},
        'F4_CYCLE_EXACT_NATIVE_TRADE_HINT_IDENTITIES')
    entries,descriptors=readiness.release_manifest(storage,guard=guard,charge=charge,manifest_sha256=manifest_sha256)
    venues=readiness.venue_inputs(storage,now_ms=now_ms,guard=guard,charge=charge,emit=emit,
        manifest_sha256=manifest_sha256,**(dict(metrics_bootstrap_proof=metrics_bootstrap_proof)
            if metrics_bootstrap_proof is not None else {}))
    require(venues['series_counts']==VENUE_COUNTS and venues['physical_sdk_tails']==541
        and len(venues['native_plans'])==556,'F4_CYCLE_NO_SHRINK_OF_ORIGINAL_RELEASED_VENUE_SCOPE')
    windows=tuple(window(v['window']) for v in venues['native_plans'] if v['window'] is not None)
    with PublicHistory(storage,manifest_sha256=manifest_sha256,guard=guard,charge=charge) as public:
        tails=PublicHistory.core_tails(public);selected=[v for v in tails if v['may_extend_latest_interval']]
        require(len(selected)==8 and {(v['profile']['kind'],v['profile']['identity']) for v in selected}==CORE_SCOPE,
            'F4_CYCLE_ALL_EIGHT_ORIGINAL_CORE_ROLES_NO_A1_OR_2025_GAP_STITCH')
        profiles=[v['profile'] for v in selected]
        requests=tuple(r for p in profiles if (r:=core_request(p,now_ms=now_ms,
            trade_hint=hints.get(p['identity']) if p['kind']=='trades' else None)) is not None)
        pages,liquidity_proofs=native_windows(public,now_ms=now_ms)
    core=tuple(r for r in requests if r.kind!='trades')
    native=tuple(NativePage('trades',r.identity,r.start_ms,r.end_ms) for r in requests if r.kind=='trades')+pages
    plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[w.document() for w in windows],
        catalogue=[],spreads=[SPREAD],core_windows=[asdict(r) for r in core],native_windows=[asdict(p) for p in native])
    require(len(encoded(plan))<=4*MIB,'F4_CYCLE_FROZEN_COMPLETE_PLAN_BOUND')
    proof=dict(status='F4_ACTUAL_SIX_FAMILY_PLAN_NOT_COMMISSIONING',now_ms=now_ms,manifest_sha256=manifest_sha256,venues=venues,
        core_profiles=profiles,core_original_physical_proofs=[dict(profile=v['profile'],physical=v['physical']) for v in selected],
        trade_sizing_hints=deepcopy(hints),
        liquidity=liquidity_proofs,eligible_datasets=sorted(entries),source_history_complete=False,
        consumer_released=False,provider_requests=0)
    return plan,proof,entries,descriptors


class Cycle:
    """No alternate unmetered wire/green auditor injection in production."""
    def __init__(self,session):
        finite=type(session) is Session and session.reg['mode'] in {'canary','scheduled'}
        ongoing=type(session) is OngoingSession and session.reg['mode'] in {'eth-rest','eth-archive','venue'}
        require(finite or ongoing,
            'F4_CYCLE_ACTUAL_ADMITTED_LIVE_SESSION_REQUIRED')
        self.ongoing=ongoing
        self.s=session;self.cycle=session.reg['cycle_sha256'];self.deadline=session.reg['work_deadline_ms']
        # Read/decode always check lease/ACK/CPU/read immediately. Allocation
        # is cadence-bound; output/network/terminal reservations force it.
        self._session_guard=session.guard;self.guard=self._candidate_guard
        from tools.okx_overnight import f4r_context as context
        selected=context.context()
        self.old_phase=SourcePhase('worker_old',context_name=None if selected is None else selected['name']);self.old_phase.decode=512*MIB
        self.daily_phase=SourcePhase('daily_finalizer')
        self._allocation_checked=0;self.candidate_high_water=0;self.temp_high_water=0
        self.root=session.folder/'cycle';self.candidate=session.folder/'candidate'
        require(not self.root.exists() and not self.candidate.exists(),
            'F4_CYCLE_NEW_CANDIDATE_NEVER_OVERWRITE_RETAINED_FAILURE')
        self.plan_clock=session.reg.get('plan_clock_ms')
        started=session.work.started_ms if ongoing else session.reg['phase_started_epoch']*1000
        require(type(self.plan_clock) is int and started<=self.plan_clock
            <=int(time.time()*1000) and int(time.time()*1000)-self.plan_clock<=2*60*MINUTE,
            'F4_CYCLE_HOST_FROZEN_RECENT_PLAN_CLOCK_NOT_NEW_CLOCK')

    def _candidate_guard(self,incoming=0,*,force=False):
        """Inclusive original-cycle files, not just newly written Parquet.

        The wire/raw, SQLite/WAL, metadata copies and all private generations
        live below this exact Session folder. No retained failure is deleted
        or exempted, and hardlinks count once by inode. This is a forward STOP
        envelope, not a promise that every permitted provider shape finishes.
        """
        require(type(incoming) is int and incoming>=0,'F4_CYCLE_CANDIDATE_NEXT_IO_BOUND')
        if self.old_phase.active:self.old_phase.check()
        daily_phase=getattr(self,'daily_phase',None)
        if daily_phase is not None and daily_phase.active:daily_phase.check()
        self._session_guard(incoming,force=force)
        now=time.monotonic()
        if not force and not incoming and now-self._allocation_checked<.5:return
        from tools.okx_overnight.a1_meter import allocation
        value=allocation(self.s.folder);self._allocation_checked=now
        total=max(value['logical_bytes'],value['allocated_bytes'])
        self.candidate_high_water=max(self.candidate_high_water,total)
        self.temp_high_water=max(self.temp_high_water,value['temp_bytes'])
        require(total+incoming<=CANDIDATE_BYTES and value['temp_bytes']<=CANDIDATE_TEMP_BYTES,
            'F4_CYCLE_INCLUSIVE_512M_CANDIDATE_128M_TEMP_STOP_RETAINED')

    def charge(self,kind,size):
        require(kind in {'read_bytes','decode_bytes','output_bytes'} and type(size) is int and size>=0,
            'F4_CYCLE_EXACT_ALL_IO_METERS')
        if kind in {'read_bytes','decode_bytes'}:
            if self.old_phase.active:
                if kind=='read_bytes':self.old_phase.logical+=size
                else:self.old_phase.decode+=size
                self.old_phase.check()
            daily_phase=getattr(self,'daily_phase',None)
            if daily_phase is not None and daily_phase.active:
                if kind=='read_bytes':daily_phase.logical+=size
                else:daily_phase.decode+=size
                daily_phase.check()
            self.s.charge_decode(size)
        else:self.guard(size,force=True)

    def emit(self,value):
        # Atomic bounded latest observation, not an ever-growing row tape.
        from collectors.okx.numeric_archive import atomic_json
        self.guard();body=encoded(value);require(len(body)<=2*MIB,'F4_CYCLE_PROGRESS_BOUND')
        from tools.okx_overnight.f4_guard_path import progress
        progress(self,write=lambda:atomic_json(self.s.folder/'cycle-progress.json',
            dict(cycle=self.cycle,epoch=time.time(),value=value,
                accepted_frontier_advanced=False,consumer_released=False)))
        self.guard()

    def wire(self,page=None,bridge=None):
        return self.s.wire(venue_windows=self.windows,core_windows=self.core,catalogue=(),spreads=(SPREAD,),
            native_pages=() if page is None else (page,),
            native_authenticate=None if bridge is None else bridge.authenticate_page)

    def pace(self):
        self.guard();last=self.s.shared.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()[0]
        require(last is None or type(last) is int and last>=0,'F4_CYCLE_EXACT_SHARED_LAST_GET_CLOCK')
        now=int(time.time()*1000);delay=0 if last is None else max(0,last+1010-now)
        require(delay<=1010 and now+delay<self.deadline,'F4_CYCLE_GLOBAL_PACING_OR_DEADLINE_STOP')
        if delay:
            from tools.okx_overnight.f4_production18_wire_wall import WireWall
            WireWall(self.s.shared.db,self.cycle).run(lambda _:time.sleep(delay/1000))
        self.guard()

    def venues(self,entries,descriptors):
        groups=OrderedDict()
        for w in self.windows:groups.setdefault((w.document()['dataset_id'],w.frontier.instrument.inst_id),[]).append(w)
        results=[]
        with ExitStack() as stack:
            readers=stack.enter_context(CycleReaders(CANONICAL,manifest_sha256=self.s.reg['manifest_sha256'],
                guard=self.guard,charge=self.charge))
            wire=self.wire();indexes={};reports={}
            if any(w.bootstrap is not None for w in self.windows):
                from tools.okx_overnight.f4gap_revalidation import run
                revalidation=run(wire,pace=self.pace)
                exclusive_json(self.root/'metrics-bootstrap-revalidation.json',revalidation)
            for dataset,identity in groups:
                if dataset in indexes:continue
                selected=[v[0] for (d,_),v in groups.items() if d==dataset]
                ranking=None
                if dataset==DAILY_ID and not (self.ongoing and 'mode_rotation' in self.s.reg):
                    days={w.frontier.certified_end_ms for w in selected}
                    require(len(days)==1,'F4_CYCLE_DAILY_ONE_SHARED_RANKING_DAY_NO_SUBSET_UNIVERSE')
                    ranking=next(iter(days))
                family='metrics' if dataset==METRICS_ID else 'ohlcv'
                prefix=f'crypto/okx/{family}/dataset={dataset}/snapshot=f4-{self.cycle}'
                index=TailIndex(CANONICAL,self.candidate,dataset_id=dataset,
                    snapshot_sha256=entries[dataset]['release_index_reference']['sha256'],index=descriptors[dataset]['index'],
                    prefix=prefix,ranking_day_ms=ranking,guard=self.guard,charge=self.charge,
                    rotating_daily=dataset==DAILY_ID and self.ongoing and 'mode_rotation' in self.s.reg)
                indexes[dataset]=index;stack.callback(index.close);reports[dataset]=[]
            for (dataset,identity),values in groups.items():
                values=tuple(values)
                # The original auditor owns an ENTIRE single-window journal,
                # not a filtered view of a dataset-wide capture. Keep all four
                # metric journals alive through their joined audit, but close
                # this group's connections/locks before opening the next one.
                venue_candidate.grouped.group(values)
                with ExitStack() as group_stack:
                    cls=NativeMinuteJournal if dataset==OHLCV_ID else VenueJournalDailyV2 if dataset==DAILY_ID else VenueJournal
                    journals=[]
                    for w in values:
                        binding=hashlib.sha256(encoded(asdict(w.request()))).hexdigest()
                        journal=group_stack.enter_context(cls(self.root/('venue-'+dataset)/binding,guard=self.guard))
                        journals.append(journal)
                    for journal,w in zip(journals,values):
                        venue_stage.stage(journal,w,cycle=self.cycle,wire=wire,pauses=self.s.pauses,
                            deadline_ms=self.deadline,max_pages=3,guard=self.guard,emit=self.emit,
                            now_ms=lambda:int(time.time()*1000))
                    value=venue_candidate.prepare(indexes[dataset],tuple(journals),values,
                        storage=CANONICAL,manifest_sha256=self.s.reg['manifest_sha256'],wire=wire,cycle=self.cycle,
                        deadline_ms=self.deadline,max_pages=3,guard=self.guard,charge=self.charge,read_context=readers)
                reports[dataset].append(value);self.emit(dict(dataset=dataset,instrument=identity,
                    status=value['status'],completed_groups=sum(len(v) for v in reports.values())))
            for dataset,index in indexes.items():
                if dataset==DAILY_ID and self.ongoing and 'mode_rotation' in self.s.reg:
                    with self.daily_phase.scope():
                        index.finalize_daily_rotation(readers,now_ms=self.plan_clock)
                receipt=index.finish();body=deepcopy(descriptors[dataset])
                bootstrap_windows=[w for w in self.windows if w.bootstrap is not None
                    and w.document()['dataset_id']==dataset]
                if bootstrap_windows:
                    from tools.okx_overnight.f4gap_bootstrap import gap
                    gaps={w.frontier.instrument.inst_id:gap(w) for w in bootstrap_windows}
                    body['quality']=dict(body['quality'],source_history_complete=False,
                        source_disposition='SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS',
                        historical_gaps=gaps,continuous_between_intervals=False)
                proof=dict(status='F4_PRIVATE_VENUE_ORIGINAL_CAPTURE_AND_PUBLIC_OVERLAP',
                    predecessor_sha256=index.snapshot,groups=reports[dataset],index=receipt,
                    consumer_released=False,actual_terminal_user_cas_required=True)
                raw=encoded(proof)
                require(len(raw)<=16*MIB,'F4_CYCLE_VENUE_SOURCE_PROOF_BOUND')
                from tools.okx_overnight.f_finish_f4_release import public_json
                public_json(raw)
                # Preserve the exact validated Decimal-as-text encoding, as
                # other native candidates do; the generic JSON writer cannot
                # serialize original SDK Decimal rows and must not cast them.
                exclusive_bytes(index.folder/'incremental-source.json',raw)
                body.update(index=receipt['index'],predecessor_sha256=index.snapshot,private_candidate_not_released=True,
                    incremental_source_reference=dict(path=index.prefix+'/incremental-source.json',
                        sha256=sha(index.folder/'incremental-source.json')))
                exclusive_json(index.folder/'release.json',body)
                results.append(dict(dataset_id=dataset,index=receipt,
                    descriptor=dict(path=index.prefix+'/release.json',sha256=sha(index.folder/'release.json'))))
        return results

    def history(self,profiles):
        results=[]
        hints=self.s.reg.get('trade_sizing_hints',{})
        requests=[(p,core_request(p,now_ms=self.plan_clock,
            trade_hint=hints.get(p['identity']) if p['kind']=='trades' else None)) for p in profiles]
        if not any(r is not None for _,r in requests):
            return dict(status='IDLE_NO_NEW_CLOSED_WINDOW',bundle=None,changes=[],
                next_trade_sizing_hints={},accepted_frontier_advanced=False,consumer_released=False)
        with PublicHistory(CANONICAL,manifest_sha256=self.s.reg['manifest_sha256'],guard=self.guard,charge=self.charge) as public:
            bundle=core_candidate.CoreBundle(public)
            for number,(profile,request) in enumerate(requests):
                if request is None:continue
                box={}
                with HistoryJournal(self.root/('core-'+str(number)),guard=self.guard,
                        strict_trade_boundary=request.kind=='trades') as journal:
                    if request.kind=='trades':
                        bridge=TradesBridge(journal,request,cycle=self.cycle,wire_factory=lambda p:self.wire(p,box['bridge']),
                            guard=self.guard,charge=self.charge,max_pages=3);box['bridge']=bridge;limits=None
                        for _ in range(3):
                            self.pace();bridge.step()
                            if bridge._state()['status'] in {'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'}:break
                    else:
                        bridge=CoreBridge(journal,request,wire=self.wire(),cycle=self.cycle,guard=self.guard,charge=self.charge)
                        limits=CycleLimits(3,6*MIB,self.deadline)
                        n04_cycle.stage(bridge.journal,request,cycle_id=self.cycle,limits=limits,wire=bridge.wire,
                            guard=self.guard,emit=self.emit,now_ms=lambda:int(time.time()*1000))
                    prefix=f'crypto/okx/core_history/version=v1/snapshot=f4-{self.cycle}/tail-{number}'
                    result=core_candidate.prepare(bridge,public,profile,self.root/('core-delta-'+str(number)),
                        prefix=prefix,guard=self.guard,charge=self.charge,limits=limits)
                    bundle.append(result);results.append(result)
            final=bundle.finish(self.root/'core-bundle',prefix=f'crypto/okx/core_history/version=v1/snapshot=f4-{self.cycle}',
                guard=self.guard,charge=self.charge)
        next_hints={r['predecessor_profile']['identity']:r['next_trade_sizing_hint']
            for r in results if r.get('next_trade_sizing_hint') is not None}
        return dict(bundle=final,changes=results,next_trade_sizing_hints=next_hints,
            private_metadata_path=str(self.root/'core-bundle'))

    def liquidity(self):
        if not any(p.kind!='trades' for p in self.native):
            return dict(status='IDLE_NO_NEW_CLOSED_WINDOW',new_rows=0,
                accepted_frontier_advanced=False,consumer_released=False)
        store=IncrementalLiquidityStore(self.root/'liquidity-source',dict(kind='F4_ADMITTED_ORIGINAL_CYCLE',cycle=self.cycle))
        try:
            with PublicHistory(CANONICAL,manifest_sha256=self.s.reg['manifest_sha256'],guard=self.guard,charge=self.charge) as public:
                with self.old_phase.scope():
                    composed=CycleLiquidity(store,public,self.root/'liquidity-candidate',cycle=self.cycle,
                        guard=self.guard,charge=self.charge)
                with composed:
                    for page in self.native:
                        if page.kind=='trades':continue
                        cls=RfqBridge if page.kind=='rfq_packages' else NitroBridge;box={}
                        with cls(store,page,base=composed.base,cycle=self.cycle,
                                wire_factory=lambda p:self.wire(p,box['bridge']),guard=self.guard,charge=self.charge,
                                max_pages=64 if cls is RfqBridge else 3) as bridge:
                            box['bridge']=bridge
                            for _ in range(bridge.max_pages):
                                next_page=bridge.next_page()
                                if next_page is None:break
                                self.pace();bridge.capture(next_page);self.emit(bridge._report(bridge._state(),replay=False))
                            writer=_original_writer()
                            for _ in range(256):
                                self.guard()
                                if not writer(store,self.guard,force=True):break
                            require(not store.db.execute('SELECT 1 FROM records WHERE part IS NULL LIMIT 1').fetchone(),
                                'F4_CYCLE_ALL_CAPTURE_NATIVE_PARTS_BEFORE_ORIGINAL_AUDIT')
                            composed.stage(bridge)
                    with self.old_phase.scope():
                        return composed.finish(prefix=f'crypto/okx/liquidity/version=v1/snapshot=f4-{self.cycle}',
                            snapshot_id='f4-'+self.cycle)
        finally:store.db.close()

    def run(self):
        self.guard()
        expected=json.loads(pinned(self.s.folder/'request-plan.json',self.s.reg['request_plan_sha256'],4*MIB))
        if self.ongoing and self.s.reg['mode']=='eth-archive':
            # No newly approved archive day work exists in this certificate.
            # A timer trigger may honestly check the qualified idle state; it
            # MUST NOT relabel a REST cycle or no-op as archive publication.
            require(expected==dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],
                core_windows=[],native_windows=[],catalogue=[],spreads=[]),
                'F4_CYCLE_ARCHIVE_NO_UNAPPROVED_REQUEST_OR_SCOPE')
            result=dict(status='F4_ONGOING_ARCHIVE_GUARDED_IDLE_NO_APPROVED_DAY_WORK',
                registration_sha256=self.s.regpin,source_zip_sha256=self.s.reg['source_zip_sha256'],
                container_id=self.s.container_id,mode=self.s.reg['mode'],cycle=self.cycle,
                provider_requests=0,accepted_frontier_advanced=False,consumer_released=False,
                commissioned=False,archive_work_performed=False,
                actual_terminal_shared_settlement_required=True)
            exclusive_json(self.s.folder/'result.json',result);self.guard(force=True);return result
        with self.old_phase.scope():
            actual,proof,entries,descriptors=freeze(CANONICAL,now_ms=self.plan_clock,
                guard=self.guard,charge=self.charge,emit=self.emit,manifest_sha256=self.s.reg['manifest_sha256'],
                trade_sizing_hints=self.s.reg.get('trade_sizing_hints',{}),
                **(dict(metrics_bootstrap_proof=self.s.reg['source_gap_probe_proof'])
                    if 'source_gap_probe_proof' in self.s.reg else {}),
                **(dict(ongoing_mode=self.s.reg['mode'],rotation_state=self.s.reg['mode_rotation']['state'])
                    if self.ongoing and 'mode_rotation' in self.s.reg else {}))
        require(actual==expected,'F4_CYCLE_ACTUAL_ALL_PUBLIC_INPUTS_MUST_MATCH_FROZEN_PLAN_BEFORE_GET')
        if self.ongoing and 'mode_rotation' in self.s.reg:
            require(hashlib.sha256(encoded(proof['rotation'])).hexdigest()==
                self.s.reg['mode_rotation']['proposal_sha256'],
                'F4RM_WORKER_REPLAYS_EXACT_HOST_ROTATION_BEFORE_ANY_GET')
            from tools.okx_overnight import f4rm_rotation as rotation
            if rotation.idle_plan(actual):
                result=dict(status='F4_ONGOING_BOUNDED_IDLE_NO_DUE_WORK',
                    registration_sha256=self.s.regpin,source_zip_sha256=self.s.reg['source_zip_sha256'],
                    container_id=self.s.container_id,mode=self.s.reg['mode'],cycle=self.cycle,
                    provider_requests=0,accepted_frontier_advanced=False,consumer_released=False,
                    commissioned=False,archive_work_performed=False,
                    rotation_proposal_sha256=self.s.reg['mode_rotation']['proposal_sha256'])
                exclusive_json(self.s.folder/'result.json',result);self.guard(force=True);return result
        self.windows=tuple(window(v) for v in actual['venue_windows'])
        self.core=tuple(HistoryRequest(**v) for v in actual['core_windows'])
        self.native=tuple(NativePage(**v) for v in actual['native_windows'])
        self.root.mkdir(mode=0o700);self.candidate.mkdir(mode=0o700)
        exclusive_json(self.root/'input-proof.json',proof)
        venues=self.venues(entries,descriptors);core=self.history(proof['core_profiles']);liquidity=self.liquidity()
        self.guard();result=dict(status='F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE',
            registration_sha256=self.s.regpin,source_zip_sha256=self.s.reg['source_zip_sha256'],
            container_id=self.s.container_id,mode=self.s.reg['mode'],cycle=self.cycle,
            venue=venues,core=core,liquidity=liquidity,input_proof_sha256=sha(self.root/'input-proof.json'),
            consumer_released=False,accepted_frontier_advanced=False,commissioned=False,
            actual_terminal_shared_settlement_user_cas_and_scheduled_gates_required=True,
            candidate_allocation=dict(inclusive_bytes_limit=CANDIDATE_BYTES,
                temp_bytes_limit=CANDIDATE_TEMP_BYTES,observed_bytes=self.candidate_high_water,
                observed_temp_bytes=self.temp_high_water,includes_raw_and_all_retained_metadata=True),
            worker_old_cumulative_bound=dict(self.old_phase.check(force=True),
                cpu_limit_seconds=self.old_phase.cpu_limit,read_limit_bytes=self.old_phase.read_limit,
                includes_freeze_allocator_and_one_union=True,bridge_source_phases_excluded=True,
                initialized_codec_reserve_bytes=512*MIB))
        require(len(encoded(result))<=32*MIB,'F4_CYCLE_FINAL_PRIVATE_REPORT_BOUND')
        exclusive_json(self.s.folder/'result.json',result);self.guard(force=True);return result


def execute(relative,registration_sha256):
    """Host-frozen bootstrap entry only; import never starts any work."""
    with Session(relative,registration_sha256) as session:return Cycle(session).run()


def execute_ongoing(relative,registration_sha256):
    """Real post-qualification entry with fixed root proof authentication.

    No finite registration/lease or caller-supplied acceptance callback exists.
    The host still independently authenticates the exact-ID terminal outcome,
    users/CAS and original shared-day Work settlement after this process exits.
    """
    with OngoingSession(relative,registration_sha256) as session:return Cycle(session).run()
