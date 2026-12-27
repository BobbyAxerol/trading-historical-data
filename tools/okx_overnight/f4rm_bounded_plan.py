"""Original F4 collectors with bounded ongoing selection, no new data source.

Finite canary/scheduled plans remain full-six. This module changes only the
ongoing planner. It never publishes, persists a cursor or reserves network.
"""
from dataclasses import asdict

from collectors.okx.venue_bars import DAY,MINUTE,require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4rm_rotation as rotation
from tools.okx_overnight import f_finish_f4_readiness as readiness
from tools.okx_overnight.f_finish_f4_history_public import PublicHistory,CORE_SCOPE
from tools.okx_overnight.f_finish_f4_native_page import NativePage


def venue_tasks(records, *, now_ms):
    from tools.okx_overnight.f_finish_f4_cycle import VENUE_COUNTS
    require(type(records) is list and {dataset:sum(r['dataset_id']==dataset for r in records)
        for dataset in VENUE_COUNTS}==VENUE_COUNTS and len(records)==541,
        'F4RM_ORIGINAL_FULL_VENUE_SCOPE_RETAINED')
    tasks=[];lookup={}
    for r in records:
        lane='metrics' if r['kind']=='open_interest' else r['kind']
        step=DAY if lane=='daily' else 5*MINUTE if lane=='metrics' else MINUTE
        end=r['last_ms']+step;closed=max(0,now_ms-2*MINUTE)//step*step
        if r['expiry_ms'] is not None:closed=min(closed,r['expiry_ms']//step*step)
        t=rotation.task(lane,r['dataset_id']+'/'+r['instrument'],can_extend=end<closed)
        tasks.append(t);lookup[t['key']]=[r['dataset_id'],r['instrument']]
    return tasks,lookup


def core_tasks(profiles, *, now_ms):
    from tools.okx_overnight.f_finish_f4_history_public import filters
    for p in profiles:filters(p)
    latest=[p for p in profiles if not any(q['kind']==p['kind'] and q['identity']==p['identity']
        and filters(q)==filters(p) and q['end_ms']>p['end_ms'] for q in profiles)]
    require(len(latest)==8 and {(p['kind'],p['identity']) for p in latest}==CORE_SCOPE,
        'F4RM_ALL_EIGHT_RELEASED_CORE_ROLES_REMAIN_VISIBLE')
    tasks=[];lookup={}
    closed=(now_ms-2*MINUTE)//MINUTE*MINUTE
    for p in latest:
        t=rotation.task('core',p['kind']+'/'+p['identity'],can_extend=p['end_ms']<closed)
        tasks.append(t);lookup[t['key']]=(p['kind'],p['identity'])
    for kind in ('rfq_packages','candles_1m','candles_1Dutc'):
        t=rotation.task('liquidity',kind);tasks.append(t);lookup[t['key']]=kind
    return tasks,lookup


def freeze(storage, *, now_ms, guard, charge, emit, manifest_sha256, mode,
           rotation_state, trade_sizing_hints=None):
    from tools.okx_overnight import f_finish_f4_cycle as cycle
    rotation.state(rotation_state)
    require(mode in {'venue','eth-rest'},'F4RM_ARCHIVE_USES_EXPLICIT_GUARDED_IDLE_NOT_REST')
    entries,descriptors=readiness.release_manifest(storage,guard=guard,charge=charge,
        manifest_sha256=manifest_sha256)
    profiles=[];physical=[];liquidity_proofs=[];core=[];native=[];windows=[];venues=None
    hints={} if trade_sizing_hints is None else trade_sizing_hints
    require(type(hints) is dict and not set(hints)-{i for k,i in CORE_SCOPE if k=='trades'},
        'F4RM_ONLY_ORIGINAL_TRADE_SIZING_HINTS')
    if mode=='venue':
        records=readiness.venue_inventory(storage,guard=guard,charge=charge,
            manifest_sha256=manifest_sha256)
        tasks,lookup=venue_tasks(records,now_ms=now_ms)
        selected=rotation.select(tasks,mode=mode,accepted=rotation_state,now_ms=now_ms)
        venues=readiness.venue_inputs(storage,now_ms=now_ms,guard=guard,charge=charge,emit=emit,
            manifest_sha256=manifest_sha256,selected_series=[lookup[k] for k in selected['selected']])
        require(venues['series_counts']==cycle.VENUE_COUNTS
            and venues['physical_sdk_tails']==len(selected['selected']),
            'F4RM_BOUNDED_SELECTED_PHYSICAL_TAILS_FULL_METADATA_SCOPE')
        windows=[v['window'] for v in venues['native_plans'] if v['window'] is not None]
    else:
        with PublicHistory(storage,manifest_sha256=manifest_sha256,guard=guard,charge=charge) as public:
            all_profiles,_=PublicHistory.core_profiles(public)
            tasks,lookup=core_tasks(all_profiles,now_ms=now_ms)
            selected=rotation.select(tasks,mode=mode,accepted=rotation_state,now_ms=now_ms)
            roles={lookup[k] for k in selected['selected'] if type(lookup[k]) is tuple}
            kinds={lookup[k] for k in selected['selected'] if type(lookup[k]) is str}
            tails=PublicHistory.core_tails(public,selected_roles=roles)
            tails=[v for v in tails if v['may_extend_latest_interval']]
            require({(v['profile']['kind'],v['profile']['identity']) for v in tails}==roles,
                'F4RM_EVERY_SELECTED_CORE_ROLE_HAS_ORIGINAL_PHYSICAL_WITNESS')
            profiles=[v['profile'] for v in tails]
            physical=[dict(profile=v['profile'],physical=v['physical']) for v in tails]
            requests=[r for p in profiles if (r:=cycle.core_request(p,now_ms=now_ms,
                trade_hint=hints.get(p['identity']) if p['kind']=='trades' else None)) is not None]
            core=[asdict(r) for r in requests if r.kind!='trades']
            native=[asdict(NativePage('trades',r.identity,r.start_ms,r.end_ms)) for r in requests if r.kind=='trades']
            pages,liquidity_proofs=cycle.native_windows(public,now_ms=now_ms,selected_kinds=kinds)
            native += [asdict(p) for p in pages]
    plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=windows,
        core_windows=core,native_windows=native,catalogue=[],spreads=[cycle.SPREAD])
    require(len(windows)<=rotation.VENUE_WINDOWS_LIMIT and len(core)<=4 and len(native)<=6
        and len(encoded(plan))<=4*1024**2,'F4RM_BOUNDED_NATIVE_PLAN_BEFORE_LAUNCH')
    # A metrics task contains all FOUR native features, never a partial join.
    proof=dict(status='F4RM_BOUNDED_ONGOING_PLAN_NOT_COMMISSIONING',now_ms=now_ms,
        manifest_sha256=manifest_sha256,venues=venues,core_profiles=profiles,
        core_original_physical_proofs=physical,trade_sizing_hints=hints,liquidity=liquidity_proofs,
        eligible_datasets=sorted(entries),rotation=selected,
        daily_membership_coverage_extended=False,source_history_complete=False,
        consumer_released=False,provider_requests=0)
    return plan,proof,entries,descriptors
