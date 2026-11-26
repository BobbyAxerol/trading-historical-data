"""One approved production transition group, never an import-time grant.

Frozen qualification, whole-cost admission and original ledger settlement come
before market work. Unknown cost, drift or a failed gate retains evidence and
never calls the next stage. There is no automatic retry or new quota here.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from functools import wraps

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f4_production18_runtime as runtime
from tools.okx_overnight import f_finish_f4_amendment as amendment
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_operations as operations
from tools.okx_overnight import f_finish_f4_schedule as schedule
from tools.okx_overnight import f_finish_f4_whole_fit as fit
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily,n2_services
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.f4_production18_bounds import HostPhases
from tools.okx_overnight import f4_production18_protocol as protocol
from tools.okx_overnight import f4_production19_pair as recovery
from tools.okx_overnight import f4_production18_night as night
from tools.okx_overnight import f4r_context

ROOT,STAGE,SHARED=packet.ROOT,runtime.STAGE,runtime.SHARED
MIB,GIB=1024**2,1024**3
# Explicit owner-approved successor; never discover the latest green pair.
NATIVE=ROOT/'native-6-2g'
LOWER=ROOT/'native-7-1g'
DEADLINE=night.DEADLINE
CONTEXT=f4r_context.context()
if CONTEXT:
    NATIVE,LOWER=(ROOT/name for name in CONTEXT['native_pair'])
    DEADLINE=CONTEXT['deadline']


def native_profile_paths(packet_root):
    """One source of profile names for admission AND independent root audit.

    This maps the explicitly selected qualification pair, not a search for
    the latest green receipt. Container/source/identity checks remain required.
    """
    return protocol.native_profile_paths(packet_root,finite_name=NATIVE.name,ongoing_name=LOWER.name)


def discord_secret_path():
    """Credentials stayed in the private runtime, not on the data volume."""
    return packet.activation.RUNTIME/'secrets/discord-webhook'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*MIB):return packet.read(Path(path),cap)
def doc(path,cap=4*MIB):return strict_json(read(path,cap))
def now_ms():return int(time.time()*1000)


def phase_bound(name):
    """Actual named source envelope, not a caller's qualification callback."""
    def decorate(function):
        @wraps(function)
        def run(*args,**kwargs):
            bounds=HostPhases(guard=lambda:require(time.time()<DEADLINE,
                'F4_CONTROL_FIXED_PACKET_DEADLINE'),charge=lambda kind,amount:None)
            with bounds.phase(name):return function(*args,**kwargs)
        return run
    return decorate


def qualified_source():
    """Actual same-ZIP offline terminal proofs, not a supplied PASS flag."""
    from tools.okx_overnight import f4_production18_native as native
    first=doc(NATIVE/'config.json');second=doc(LOWER/'config.json')
    require(first['source_zip_sha256']==second['source_zip_sha256']
        and first['source_sha256']==second['source_sha256']
        and first['params']['expected_test_ids']==second['params']['expected_test_ids'],
        'F4_CONTROL_EXACT_SAME_SOURCE_AND_FULL_SUITE_IN_BOTH_PROFILES')
    for folder,cfg,memory in ((NATIVE,first,2*GIB),(LOWER,second,GIB)):
        result=doc(folder/'result.json',16*MIB)
        require(result['status']=='PASS' and result['failure'] is None
            and result['source_zip_sha256']==first['source_zip_sha256']
            and sha(read(folder/'source.zip'))==first['source_zip_sha256'],
            'F4_CONTROL_GENUINE_MATCHING_NATIVE_PASS_REQUIRED')
        report=result['report']
        require(report['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
            and report['tests_run']==cfg['params']['expected_tests']
            and report['failures']==report['errors']==report['skips']==0,
            'F4_CONTROL_FULL_NATIVE_INVENTORY_NO_SKIPS')
        actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',result['container_id']],timeout=20))[0]
        require(actual['Id']==result['container_id'] and actual['Image']==native.IMAGE
            and actual['RestartCount']==0 and actual['State']['Status']=='exited'
            and actual['State']['Pid']==actual['State']['ExitCode']==0
            and not actual['State']['OOMKilled'] and actual['HostConfig']['NetworkMode']=='none'
            and actual['HostConfig']['Memory']==actual['HostConfig']['MemorySwap']==memory
            and actual['HostConfig']['NanoCpus']==1000000000,
            'F4_CONTROL_INDEPENDENT_ACTUAL_NATIVE_TERMINAL_PROFILE')
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=packet.REPO).decode().strip()
    for name,pin in first['source_sha256'].items():
        require(sha(read(packet.REPO/name))==pin
            and sha(subprocess.check_output(['git','show',head+':'+name],cwd=packet.REPO))==pin,
            'F4_CONTROL_ALL_FROZEN_SOURCE_STILL_COMMITTED_UNCHANGED')
    return first


def headrooms(authority,state):
    stage=state['per_stage']['F4'];cap=state['effective_stage_caps']['F4']
    f4=finite.costs(cpu_millis=cap[0]-stage['cpu_millis'],read_bytes=cap[1]-stage['read_bytes'],
        output_bytes=cap[2]-stage['output_bytes'],
        requests=finite.CAPS['requests']-state['charged']['requests'],
        response_bytes=finite.CAPS['response_bytes']-state['charged']['response_bytes'])
    f4={k:min(v,state.get('caps',finite.CAPS)[k]-state['charged'][k]) for k,v in f4.items()}
    used={k:authority['whole_amended_before'][k]+state['charged'][k]
        -authority['original_ledger_before']['charged'][k] for k in packet.WHOLE_CAPS}
    return f4,finite.costs(**{k:packet.WHOLE_CAPS[k]-used[k] for k in used})


def work_limits(priced,*,shared_caps=None,split_utc=False,transactions=None,mode='canary'):
    """Two disjoint work leases inside the admitted original two-cycle cost."""
    caps=daily.CAPS if shared_caps is None else daily.costs(**shared_caps)
    require(type(split_utc) is bool,'F4_CONTROL_EXPLICIT_UTC_CONTRACT')
    require(all(type(priced.get(k)) is int and 0<=priced[k]
        and (split_utc or priced[k]<=caps[k])
        for k in ('cpu_millis','read_bytes','output_bytes','wall_millis')),
        'F4_CONTROL_ALL_CYCLES_SHARE_ONE_ORIGINAL_DAY')
    if split_utc:
        from tools.okx_overnight.f4_calendar_forecast import finite_transactions
        require(transactions is not None and mode in ('canary','scheduled'),
            'F4_CONTROL_UTC_REQUIRES_NAMED_PHASE_ATTRIBUTION')
        bound=finite_transactions({k:priced.get(k,0) for k in daily.CAPS},transactions)[mode]
    else:bound={k:(priced[k]+1)//2 for k in
        ('cpu_millis','read_bytes','output_bytes','wall_millis')}
    result=daily.costs(**{k:bound[k] for k in
        ('cpu_millis','read_bytes','output_bytes','wall_millis')})
    require(result['cpu_millis']>60000 and result['read_bytes']>512*MIB
        and result['output_bytes']>MIB and result['wall_millis']>120000
        and all(result[k]<=caps[k] for k in daily.CAPS),
        'F4_CONTROL_EACH_CYCLE_INSIDE_ORIGINAL_SHARED_DAY')
    return result


def admission_snapshot(costs,config):
    """Fresh read-only day snapshot for the explicitly versioned successor."""
    clock=now_ms()
    state=daily.read_status(SHARED/'ledger.sqlite',
        binding=runtime.dual.binding(config['activation_binding'],config['scope_sha256']),
        policy_digest=runtime.dual.policy(config['scope_sha256']),now_ms=clock)
    if runtime.uses_utc_contract(config):
        require(CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS,
            'F4_CONTROL_UTC_ONLY_SEPARATELY_SCHEDULED_CONTEXT')
        require(state['pending_reservations']==0 and state['stop_reason'] is None,
            'F4_CONTROL_UTC_PREP_REQUIRES_QUIESCENT_SHARED_LEDGER')
        return fit.utc_arguments(terms=costs['terms'],pins=costs['pins'],
            transactions=costs.get('transactions'),caps=state['caps'],
            remaining={k:state['caps'][k]-state['charged'][k] for k in daily.CAPS},
            now_ms=clock,deadline_ms=int(DEADLINE*1000))
    return dict(daily_remaining=daily.costs(**state['caps']),
        available_wall_millis=max(0,min(int(DEADLINE*1000),
            (clock//daily.DAY+1)*daily.DAY)-clock-180000))


def prepare():
    """Close original PREP once and reserve ONE WORKER only after whole FIT."""
    require(not CONTEXT or CONTEXT['name'] not in f4r_context.OFFLINE_CONTEXTS,
        'F4GUARD_OFFLINE_CONTEXT_HAS_NO_MARKET_AUTHORITY')
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(55,60))
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    authority,state=packet.authority();packet.activation.host()
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight.f4finish_preflight import require_possible
        require_possible(policy=f4r_context.authority_module(CONTEXT['name']))
    cfg=qualified_source()
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_m5_precreate import require_pass
        require_pass(cfg['source_zip_sha256'])
    require(sha(read(runtime.STORAGE/'_primus_metadata/release_manifest.json'))==packet.MANIFEST,
        'F4_CONTROL_ORIGINAL_EXPLICIT_MANIFEST_NO_REPIN')
    scope=sha(encoded(dict(schema='HMD_F4_ORIGINAL_SIX_FAMILY_PRODUCTION_SCOPE_V1',
        scope=fit.SCOPE,datasets=sorted(ongoing.ELIGIBLE),failed_a1_excluded=True)))
    config=dict(schema='HMD_F4_PRODUCTION_CONFIG_20261118_V1',
        activation_binding=authority['binding'],scope_sha256=scope,
        first_preparation_epoch=runtime.FIRST,deadline_epoch=DEADLINE,
        finite_token=runtime.WORKER_TOKEN,source_zip_sha256=cfg['source_zip_sha256'],
        source_path=str(STAGE/'source.zip'),manifest_sha256=packet.MANIFEST,
        native_profiles=native_profile_paths(ROOT))
    if CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4fit_renewal import authenticate as authenticate_probe
            from tools.okx_overnight.f4commission_control import settle_shared_preparation
        elif CONTEXT['name']==f4r_context.FIT_NAME:
            from tools.okx_overnight.f4fit_renewal import authenticate as authenticate_probe
            from tools.okx_overnight.f4fit_control import settle_shared_preparation
        else:
            from tools.okx_overnight.f4gap_runtime import authenticate_probe,settle_shared_preparation
        config['source_gap_probe_proof']=authenticate_probe(now_ms=now_ms(),revalidate_before_capture=True)
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=runtime.dual.binding(
                config['activation_binding'],config['scope_sha256']),
                policy_digest=runtime.dual.policy(config['scope_sha256']),now_ms=now_ms()) as shared:
            settle_shared_preparation(shared)
    # Source-only structural join must precede closing PREP/reserving WORKER;
    # successful native fixtures alone do not exercise concrete runtime names.
    for mode in ('canary','scheduled'):runtime.precreate_shape(config,mode)
    from tools.okx_overnight import f4_production18_costs as costing
    costs=costing.build(config)
    costing.authenticate_pins(config,costs['pins'])
    # Preserve even a refusal, but never create a new stage/day or market hold
    # to turn unknown terms into executable authority.
    exclusive_json(ROOT/'whole-cost-observation-pair700.json',costs)
    f4,whole=headrooms(authority,state)
    report=fit.screen(terms=costs['terms'],pins=costs['pins'],scope=fit.SCOPE,
        f4_remaining=f4,whole_remaining=whole,
        daily_remaining=daily.costs(**daily.read_status(SHARED/'ledger.sqlite',
            binding=runtime.dual.binding(config['activation_binding'],config['scope_sha256']),
            policy_digest=runtime.dual.policy(config['scope_sha256']),now_ms=now_ms())['caps']),
        available_wall_millis=max(0,int((min(DEADLINE,(now_ms()//daily.DAY+1)*daily.DAY/1000)
            -time.time()-180)*1000)),
        temp_cap_bytes=4*GIB)
    exclusive_json(ROOT/'whole-fit-before-admission-pair700.json',report);fit.require_fit(report)
    finish_cost=None
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight import f4finish_pricing,f4finish_fit
        policy=f4r_context.authority_module(CONTEXT['name'])
        finish_cost=f4finish_pricing.build(config,policy=policy)
        complete=f4finish_fit.screen(finite_cycles=finish_cost['finite_price'],modes=finish_cost['modes'],
            prep=finish_cost['prep_debit'],finalization=finish_cost['finalization'],now_ms=now_ms(),authority=policy)
        exclusive_json(ROOT/'finish-qualified-prices.json',finish_cost)
        exclusive_json(ROOT/'complete-pipeline-and-mode-fit.json',complete)
        f4finish_fit.require_fit(complete,authority=policy)
        if CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS:
            from tools.okx_overnight import f4complete_preflight,f4r_stop
            shared_now=daily.read_status(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now_ms())
            require(shared_now['pending_reservations']==0 and shared_now['stop_reason'] is None,
                'F4COMPLETE_FRESH_SHARED_BEFORE_STAGE2')
            packed=f4complete_preflight.calendar_fit(finish_cost,now_ms=now_ms(),
                charged=shared_now['charged'],prep_wall_millis=180000,policy=policy)
            exclusive_json(ROOT/'fresh-complete-calendar-fit.json',packed)
    elif CONTEXT:
        from tools.okx_overnight import f4r_fit
        complete=f4r_fit.screen(report['priced_subset_with_margin'],now_ms=now_ms())
        exclusive_json(ROOT/'complete-pipeline-and-mode-fit.json',complete)
        f4r_fit.require_fit(complete)
    dated_caps=None
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        dated_caps=daily.read_status(SHARED/'ledger.sqlite',binding=runtime.dual.binding(
            config['activation_binding'],config['scope_sha256']),policy_digest=runtime.dual.policy(
            config['scope_sha256']),now_ms=now_ms())['caps']
    limits=work_limits(report['priced_subset_with_margin'],shared_caps=dated_caps)
    config['per_cycle_work_limits']=limits
    if finish_cost is not None:
        config['ongoing_work_limits']={mode:daily.costs(**{k:record['transaction'][k]
            for k in ('cpu_millis','read_bytes','output_bytes','wall_millis')})
            for mode,record in finish_cost['modes'].items()}
        config['finish_inclusive_price']=complete['inclusive_new_price']
        config['finish_prep_debit']=finish_cost['prep_debit']
        if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
            config['finish_now_mode_prices']={mode:{k:record['transaction'][k]
                for k in daily.CAPS} for mode,record in finish_cost['modes'].items()}
        config['finite_hold_includes_installed_observation_and_closeout']=True
    else:
        config['ongoing_work_limits']={mode:dict(limits,wall_millis=min(limits['wall_millis'],
            n2_services.transaction_wall_seconds(mode)*1000)) for mode in n2_services.MODES}
    runtime.prepare_shared(config)
    if not CONTEXT:(SHARED/'foreman').mkdir(mode=0o750)
    exclusive_bytes(STAGE/'source.zip',read(NATIVE/'source.zip'))
    exclusive_json(ROOT/'qualified-costs.json',costs)
    exclusive_json(ROOT/'production-config.json',config)
    # Full PREP reservation is conservatively debited, not relabelled measured
    # CPU. It covers coding/controllers/native/failed preparation too.
    with runtime.original_db() as db:
        if CONTEXT:
            prep=f4r_context.authority_module(CONTEXT['name'])
            prep_token=prep.TOKEN
            prep_budget=finish_cost['prep_debit'] if finish_cost is not None else prep.PREP
            if CONTEXT['name'] in (f4r_context.RECEIPT_NAME,*f4r_context.PIN_CONTEXTS):
                # The combined price retains the FULL old3500 debit. It was
                # already closed FAILED at activation, never settle it twice
                # or relabel its failure as PASS. Charge only the new1600.
                prep.closed_prep(db)
                require(prep_budget==prep.PRICING_PREP,'F4RECEIPT_COMBINED_PREP_PRICE')
                prep_budget=prep.PREP
            if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
                require(prep_budget==prep.PRICING_PREP,'F4GAP_PREP_PLUS_ALREADY_DEBITED_PROBE_PRICE')
                prep.pending(db,now_ms=now_ms())
                prep_budget=prep.PREP  # Probe already settled once; never debit twice.
                if CONTEXT['name']==f4r_context.FIT_NAME or CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
                    if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
                        from tools.okx_overnight.f4commission_control import actual_prep
                    else:
                        from tools.okx_overnight.f4fit_control import actual_prep
                    prep_budget=actual_prep(db)
                    require(prep_budget['requests']==20 and 0<prep_budget['response_bytes']<=prep.PREP['response_bytes'],
                        'F4FIT_ACTUAL_RENEWAL_GETS_NO_SECOND_SETTLEMENT')
        else:
            recovery.pending(db,now_ms=now_ms())
            prep_token,prep_budget=recovery.TOKEN,recovery.PREP
        holds=(prep.prep_holds(db) if CONTEXT and CONTEXT['name'] in (f4r_context.PRODUCER_NAME,*f4r_context.REWINDOW_CONTEXTS) else
            prep.prep_holds() if CONTEXT and CONTEXT['name']==f4r_context.COMPLETE_M3_NAME
            else ((prep_token,prep_budget),))
        require({k:sum(b[k] for _,b in holds) for k in prep_budget}==prep_budget,
            'F4_PREP_FULL_HOLDS_SUM_NO_REFUND')
        for token,budget in holds:
            finite.settle(db,binding=authority['binding'],token=token,
                actual=budget,outcome='PASS',now_ms=now_ms(),temp_peak_bytes=512*MIB)
        exclusive_json(ROOT/'preparation-settlement-pair700.json',dict(status='PASS',
            basis='FULL_APPROVED_PREP_CONSERVATIVE_DEBIT_NOT_FAKE_MEASUREMENT',
            actual=prep_budget,original_token=prep_token,
            all_original_holds=[dict(token=t,budget=b) for t,b in holds]))
        budget=finite.costs(**{k:report['priced_subset_with_margin'][k] for k in finite.costs()})
        if finish_cost is not None:
            # Financial prepayment, not an installed-cycle completion claim.
            # Keep ONE original market generation. Both installed observations
            # and closeout retain a full conservative debit in this SAME hold;
            # the unchanged ongoing ledger independently meters actual work.
            budget={k:budget[k]+finish_cost['finalization'][k]+sum(
                v['transaction'][k] for v in finish_cost['modes'].values()) for k in budget}
        finite.reserve(db,binding=authority['binding'],token=runtime.WORKER_TOKEN,
            stage='F4',kind='WORKER',source_sha=cfg['source_zip_sha256'],budget=budget,
            now_ms=now_ms(),temp_peak_bytes=report['priced_subset_with_margin']['temp_peak_bytes'])
        exclusive_json(ROOT/'market-admission.json',dict(status='ONE_ORIGINAL_F4_WORKER_RESERVED',
            token=runtime.WORKER_TOKEN,source_zip_sha256=cfg['source_zip_sha256'],
            budget=budget,whole_fit_sha256=sha(read(ROOT/'whole-fit-before-admission-pair700.json'))))
    print(json.dumps(dict(status='READY_FOR_ONE_REAL_CANARY',source_zip_sha256=cfg['source_zip_sha256'])))


def queue_scheduled():
    """Real root-owned timer; distinct work reserved only after canary settles."""
    normal_slot()
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    config=runtime.approved_config();db=runtime.original_db()
    meter=runtime.HostMeter(runtime.cycle_work_limits(config,'scheduled'),DEADLINE)
    bounds=HostPhases(guard=meter.guard,charge=meter.charge)
    with runtime.shared_open(config) as shared:
      with bounds.phase('scheduled_queue'):
        runtime.lease_guard(config,db,shared)
        require(shared.report(now_ms=now_ms())['pending_reservations']==0,
            'F4_CONTROL_CANARY_INCLUSIVE_DAY_SETTLED_BEFORE_SCHEDULE')
        result=doc(STAGE/'canary/host-cycle-result.json')
        require(result['mode']=='canary' and result['same_finite_worker_pending'] is True,
            'F4_CONTROL_REAL_CANARY_COMPLETE_BEFORE_TIMER')
        if CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS:
            from tools.okx_overnight.f4_m4_day import cycle_price,fits
            report=doc(ROOT/'whole-fit-before-admission-pair700.json')
            priced=report['priced_subset_with_margin']
            bound=(report['utc_day_plan']['transaction_bounds']['scheduled']
                if report['schema']==fit.UTC_SCHEMA else cycle_price(priced))
            clock=now_ms();state=shared.report(now_ms=clock)
            remaining={k:state['caps'][k]-state['charged'][k] for k in daily.CAPS}
            if not fits(bound,remaining,now_ms=clock,
                    deadline_ms=int(DEADLINE*1000),delay_ms=600000):
                require((clock//daily.DAY+1)*daily.DAY+600000<int(DEADLINE*1000),
                    'F4_M4_NO_NEXT_DAY_BEFORE_FIXED_END')
                db.close()
                print(json.dumps(dict(status='WAIT_NEXT_UTC_DAY_NO_UNIT_CREATED',
                    not_before_ms=(clock//daily.DAY+1)*daily.DAY,provider_requests=0)))
                return
        unit='primus-hmd-okx-'+STAGE.name+'-scheduled'
        for suffix in ('.service','.timer'):
            raw=subprocess.check_output(['sudo','-n','systemctl','show',unit+suffix,'-pLoadState'],timeout=15)
            require(raw.strip()==b'LoadState=not-found','F4_CONTROL_ONLY_UNUSED_OWN_TRANSIENT_PAIR')
        exclusive_json(ROOT/'scheduled-queue-intent.json',dict(unit=unit,
            canary_result_sha256=sha(read(STAGE/'canary/host-cycle-result.json')),delay_seconds=600))
        argv=['sudo','-n','systemd-run','--unit='+unit,'--on-active=600s',
            '--timer-property=AccuracySec=1s','--timer-property=RandomizedDelaySec=0',
            '--property=RefuseManualStart=yes','--property=User=bobby','--property=Group=bobby',
            '--property=WorkingDirectory='+str(packet.REPO),'--property=Slice=primus-build.slice',
            '--property=CPUQuota=100%','--property=MemoryMax='+str(2*GIB),
            '--property=MemorySwapMax=0','--property=TasksMax=128','--property=Restart=no',
            '--property=RuntimeMaxSec='+str(runtime.cycle_work_limits(config,'scheduled')['wall_millis']//1000),
            '--setenv=PRIMUS_HMD_FINISH_F_APPROVED=approved',
            '/usr/local/bin/primus-build','--wait','--',*runtime.host_bootstrap(
                STAGE/'source.zip',config['source_zip_sha256'],'scheduled')]
        subprocess.run(argv,check=True,timeout=20)
        reference=dict(service=unit+'.service',timer=unit+'.timer')
        for suffix in ('service','timer'):
            reference[suffix+'_fragment_sha256']=sha(read(Path('/run/systemd/transient')/reference[suffix],128*1024))
        # The separately priced original host OLD freeze must not be hidden
        # inside this tiny metadata envelope, nor re-counted as timer wait.
        with bounds.suspend():
            reg,pin=runtime.register_cycle('scheduled',config,db,shared,meter,schedule_reference=reference)
        # Preparation in this coordinator is already part of scheduled work;
        # the actual timer process incorporates it before settlement.
        exclusive_json(STAGE/'scheduled/pre-trigger-host-cost.json',dict(
            actual=meter.guard(force=True),registration_sha256=pin,
            original_same_work_token=reg['daily_work_token'],trigger_reference=reference))
    db.close()
    print(json.dumps(dict(status='REAL_TIMER_QUEUED_NOT_SCHEDULED_PASS',reference=reference)))


@phase_bound('scheduled_heartbeat')
def heartbeat():
    """A progress document only; not a synthetic commissioning certificate."""
    normal_slot()
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    config=runtime.approved_config();db=runtime.original_db()
    with runtime.shared_open(config) as shared:
        runtime.lease_guard(config,db,shared)
        publication=doc(STAGE/'host-scheduled/cycle-publication.json')
        state=shared.report(now_ms=now_ms())
        require(state['pending_reservations']==0 and state['stop_reason'] is None,
            'F4_CONTROL_ALL_INCLUSIVE_WORKS_SETTLED_BEFORE_HEARTBEAT')
        from tools.okx_overnight.f_finish_f4_pauses import TABLE
        paused=shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0]
        require(paused==0,'F4_CONTROL_NO_PAUSED_SOURCE_CAN_COMMISSION')
        original=db.execute('SELECT gets,response FROM reservations WHERE token=?',
            (config['finite_token'],)).fetchone()
        stamp=now_ms()
        beat=operations.heartbeat(activation=config['activation_binding'],scope=config['scope_sha256'],
            source_sha256=config['source_zip_sha256'],cycle=publication['cycle'],mode='eth-rest',
            phase=operations.scheduled_phase(historical_gaps='source_gap_probe_proof' in config),
            manifest_sha256=publication['manifest_sha256'],
            observed_ms=stamp,last_progress_ms=stamp,requests=original[0],response_bytes=original[1],
            pending_rows=0,paused_series=0)
        exclusive_json(ROOT/'heartbeat.json',beat)
        exclusive_json(ROOT/'discord-payload.json',operations.discord_payload(beat,reason='COMMISSIONING_TEST'))
    db.close()
    print(json.dumps(dict(status='ACTUAL_SCHEDULED_PROGRESS_READY_FOR_HTTP_NOT_COMMISSIONED')))


def discord_child_code(config,payload):
    """Fixed safe transport with actual whole-process CPU/read STOP guards."""
    return '\n'.join((
        'import hashlib,json,os,resource,sys;from pathlib import Path',
        'resource.setrlimit(resource.RLIMIT_CPU,(3,4))',
        'def measured():',
        '    u=resource.getrusage(resource.RUSAGE_SELF)',
        '    with open("/proc/self/io","rb") as f: raw=f.read(8192)',
        '    n=int(dict(v.split(b": ",1) for v in raw.splitlines())[b"rchar"])',
        '    assert u.ru_utime+u.ru_stime<3 and n<=67108864',
        '    return {"cpu_millis":int((u.ru_utime+u.ru_stime)*1000)+1,"read_bytes":n}',
        'measured()',
        f'p=Path({config["source_path"]!r});r=p.read_bytes()',
        f'assert len(r)<=4194304 and hashlib.sha256(r).hexdigest()=={config["source_zip_sha256"]!r}',
        'sys.path.insert(0,str(p))',
        'from collectors.b0_discord_monitor import load_discord_webhook_url,send_discord_message',
        f'b=Path({str(ROOT/"discord-payload.json")!r}).read_bytes()',
        f'assert len(b)<=65536 and hashlib.sha256(b).hexdigest()=={sha(encoded(payload))!r}',
        'v=json.loads(b);assert v["allowed_mentions"]=={"parse":[]}',
        'measured()',
        'try:',
        f'    url=load_discord_webhook_url(Path({str(discord_secret_path())!r}))',
        '    send_discord_message(url,v["content"],timeout_seconds=10)',
        'except BaseException: raise SystemExit("F4_DISCORD_TRANSPORT_FAILED_SECRET_REDACTED") from None',
        'actual=measured()',
        'print("F4_DISCORD_CHILD_COST "+json.dumps(actual,sort_keys=True),flush=True)',
        f'print("F4_DISCORD_HTTP_SUCCESS "+{sha(encoded(payload))!r},flush=True)',
    ))


@phase_bound('scheduled_alert')
def alert():
    """Root witnesses a real bounded Discord child; secret never enters output."""
    require(os.getuid()==os.geteuid()==0,'F4_CONTROL_REAL_ROOT_TRANSPORT_WITNESS')
    resource.setrlimit(resource.RLIMIT_CPU,(2,3))
    config=runtime.approved_config();beat=doc(ROOT/'heartbeat.json',65536)
    payload=doc(ROOT/'discord-payload.json',65536)
    require(payload==operations.discord_payload(beat,reason='COMMISSIONING_TEST'),
        'F4_CONTROL_EXACT_NO_MENTION_COMMISSIONING_PAYLOAD')
    require(time.time()<DEADLINE-60 and not (ROOT/'alert-transport.json').exists(),
        'F4_CONTROL_ONE_REAL_ALERT_NO_RETRY_OR_DEADLINE_RESET')
    unit='primus-hmd-okx-f4-production18-discord.service'
    # Only this bounded Bobby child can reach the public transport; the root
    # ongoing foreman's AF_UNIX/no-network policy is unchanged.
    code=discord_child_code(config,payload)
    argv=['/usr/bin/systemd-run','--wait','--pipe','--unit='+unit,
        '--property=User=bobby','--property=Group=bobby','--property=Slice=primus-build.slice',
        '--property=CPUQuota=100%','--property=MemoryMax='+str(256*MIB),
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=Restart=no',
        '--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=RuntimeMaxSec=30','--property=WorkingDirectory='+str(packet.REPO),
        '--property=BindReadOnlyPaths='+str(STAGE/'source.zip')+' '+str(discord_secret_path()),
        runtime.PYTHON,'-I','-B','-c',code]
    from tools.okx_overnight import f4_production18_install as installer
    out=installer.command(argv,maximum=65536,timeout=40)
    require(out.splitlines().count(('F4_DISCORD_HTTP_SUCCESS '+sha(encoded(payload))).encode())==1,
        'F4_CONTROL_ACTUAL_HTTP_SUCCESS_OUTPUT_REQUIRED')
    actual=installer.show(unit,'Id','Result','ExecMainStatus','NRestarts','InvocationID')
    costs=[strict_json(v.split(b' ',1)[1]) for v in out.splitlines()
        if v.startswith(b'F4_DISCORD_CHILD_COST ')]
    require(len(costs)==1 and set(costs[0])=={'cpu_millis','read_bytes'}
        and all(type(v) is int and v>=0 for v in costs[0].values())
        and costs[0]['cpu_millis']<=3000 and costs[0]['read_bytes']<=64*MIB,
        'F4_CONTROL_ACTUAL_BOUNDED_DISCORD_CHILD_COST_REQUIRED')
    require(actual['Result']=='success' and actual['ExecMainStatus']==actual['NRestarts']=='0'
        and actual['Id']==unit and len(actual['InvocationID'])==32,
        'F4_CONTROL_ACTUAL_DISCORD_UNIT_TERMINAL')
    receipt=dict(schema='HMD_F4_ACTUAL_DISCORD_TRANSPORT_V1',status='DELIVERED',
        unit=unit,actual_unit=actual,heartbeat_sha256=sha(read(ROOT/'heartbeat.json',65536)),
        payload_sha256=sha(encoded(payload)),source_zip_sha256=config['source_zip_sha256'],
        cycle=beat['cycle'],http_success_observed=True,actual_child_cost=costs[0])
    installer.install_bytes(ROOT/'alert-transport.json',encoded(receipt))
    print(json.dumps(dict(status='REAL_DISCORD_TRANSPORT_DELIVERED_SECRET_NOT_SERIALIZED')))


def series_from_plan(plan,proof):
    """Explicit original source membership, not wildcard dataset authority."""
    from tools.okx_overnight.f_finish_f4_pauses import venue_series,Series
    members={}
    def add(item):members[item.key()]=[item.family,item.dataset,item.kind,item.identity]
    for item in plan['venue_windows']:
        window=runtime.cycle.window(item)
        add(venue_series(window))
    for item in proof['core_profiles']:
        add(Series('core','okx_core_history_v1',item['kind'],item['identity']))
    add(Series('liquidity','okx_rfq_public_executions_v1','packages','ETH'))
    for kind in ('candles_1m','candles_1Dutc'):
        add(Series('liquidity','okx_nitro_market_history_v1',kind,runtime.cycle.SPREAD))
    require({row[1] for row in members.values()}==ongoing.ELIGIBLE,
        'F4_CONTROL_ALL_SIX_ORIGINAL_NATIVE_SERIES_NO_A1')
    return [members[key] for key in sorted(members)]


@phase_bound('finalization')
def complete():
    """Root-independent actual witness -> original settlement -> certificate.

    No next stage is authorized by a caller-supplied dict or fixture receipt.
    Real timer/user/HTTP facts and exact original accounting are verified by
    the independent root collector before it can construct protected controls.
    """
    require(os.getuid()==os.geteuid()==0,'F4_CONTROL_ROOT_FINAL_AUTHENTICATION')
    from tools.okx_overnight import f4_production18_install as installer
    installer._meter=installer.Finalization()
    config=runtime.approved_config()
    require(time.time()<DEADLINE-60 and not (ROOT/'certificate.json').exists(),
        'F4_CONTROL_ONE_ORIGINAL_CERTIFICATE_BEFORE_FIXED_DEADLINE')
    observed=installer.verify_commissioning(config,allow_pending_finite=True)
    with runtime.original_db() as db:
        row=db.execute('SELECT reserved,gets,response FROM reservations WHERE token=?',
            (config['finite_token'],)).fetchone()
        require(row is not None,'F4_CONTROL_EXISTING_ORIGINAL_FINITE_HOLD')
        actual=finite.costs(**strict_json(row[0]))
        if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4commission_network import closed_actual
            actual=closed_actual(actual,row[1],row[2])
        if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
            from tools.okx_overnight import f4cpu
            f4cpu.settle_cpu(db,now_ms=now_ms())
        finite.settle(db,binding=config['activation_binding'],token=config['finite_token'],
            actual=actual,outcome='PASS',now_ms=now_ms())
    final=installer.verify_commissioning(config)
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        from tools.okx_overnight.f4commission_network import reserve_observations
        with runtime.original_db() as db:
            reserve_observations(db,source_sha=config['source_zip_sha256'],now_ms=now_ms())
    proofs=ROOT/'commissioning-proofs';require(not proofs.exists(),'F4_CONTROL_ONE_PROOF_GRAPH')
    proofs.mkdir(mode=0o750);os.chown(proofs,0,1000)
    documents={}
    def add(value):
        raw=value if type(value) is bytes else encoded(value)
        pin=sha(raw)
        require(len(raw)<=operations.MAX_PROOF_BYTES and type(strict_json(raw)) is dict,
            'F4_CONTROL_BOUNDED_ACTUAL_PROOF_JSON')
        if pin not in documents:
            installer.install_bytes(proofs/(pin+'.json'),raw);documents[pin]=raw
        return pin
    commissioning=add(observed)
    baseline=add(read(SHARED/'baseline.json',65536))
    settlement=add(dict(schema='HMD_F4_ORIGINAL_FINITE_SETTLEMENT_V1',token=config['finite_token'],
        source_zip_sha256=config['source_zip_sha256'],actual=actual,state='PASS',
        basis='FULL_ORIGINAL_RESERVED_UPPER_BOUND_CONSERVATIVE_DEBIT_NOT_FAKE_MEASUREMENT'))
    host=add(dict(schema='HMD_F4_ACTUAL_HOST_PROFILE_GRAPH_V1',
        actual_cycles=observed['cycle_registrations'],native_profiles=config['native_profiles']))
    canary=add(read(STAGE/'host-canary/cycle-publication.json',MIB))
    scheduled=add(read(STAGE/'host-scheduled/cycle-publication.json',MIB))
    beatraw=read(ROOT/'heartbeat.json',65536);beat=strict_json(beatraw);beatpin=add(beatraw)
    alertpin=add(dict(schema=operations.DELIVERY_SCHEMA,status='DELIVERED',provider='discord-webhook',
        reason='COMMISSIONING_TEST',heartbeat_sha256=beatpin,source_sha256=config['source_zip_sha256'],
        cycle=beat['cycle'],payload_sha256=sha(read(ROOT/'discord-payload.json',65536))))
    manifest=doc(runtime.STORAGE/'_primus_metadata/release_manifest.json')
    # Keep one original audit on disk, not six embedded copies of both cycle
    # results. Root independently re-authenticated these exact originals above.
    # These refs are provenance, never a substitute for that actual verifier.
    results={mode:dict(path=str(STAGE/mode/'result.json'),
        sha256=sha(read(STAGE/mode/'result.json',4*MIB)),
        registration_sha256=sha(read(STAGE/mode/'registration.json',65536)))
        for mode in ('canary','scheduled')}
    rows=[]
    readerpin=add(dict(schema='HMD_F4_ACTUAL_INSTALLED_READER_GRAPH_V1',actual_users=observed['actual_users']))
    for entry in manifest['datasets']:
        if entry['dataset_id'] not in ongoing.ELIGIBLE:continue
        acceptance=add(dict(schema='HMD_F4_EXECUTED_ORIGINAL_NATIVE_AUDIT_GRAPH_V1',
            dataset_id=entry['dataset_id'],source_zip_sha256=config['source_zip_sha256'],
            actual_original_cycles=results))
        rows.append(dict(dataset_id=entry['dataset_id'],release_sha256=add(entry),
            acceptance_sha256=acceptance,reader_sha256=readerpin,acl_sha256=readerpin,
            canary_sha256=canary,scheduled_cycle_sha256=scheduled,heartbeat_sha256=beatpin,alert_sha256=alertpin))
    body=dict(schema=ongoing.SCHEMA,activation=config['activation_binding'],scope_sha256=config['scope_sha256'],
        source_sha256=config['source_zip_sha256'],binding=runtime.dual.binding(config['activation_binding'],config['scope_sha256']),
        policy_sha256=runtime.dual.policy(config['scope_sha256']),ledger_identity=observed['ledger_identity'],
        growth_baseline_sha256=baseline,commissioning_sha256=commissioning,host_profile_sha256=host,
        finite_settlement_sha256=settlement,finite_worker_tokens=[config['finite_token']],qualified_at_ms=now_ms(),
        datasets=sorted(rows,key=lambda v:v['dataset_id']),series=series_from_plan(
            doc(STAGE/'scheduled/request-plan.json'),doc(STAGE/'scheduled/host-input-proof.json',16*MIB)))
    raw=encoded(body);frozen=ongoing.certificate(raw,expected_sha256=sha(raw),
        activation=config['activation_binding'],scope=config['scope_sha256'],source_sha256=config['source_zip_sha256'])
    operations.commissioning_bindings(frozen,documents=documents)
    installer.install_bytes(ROOT/'certificate.json',raw)
    installer.install_bytes(ROOT/'commissioning-completion.json',encoded(dict(
        status='F4_ACTUAL_ORIGINAL_COMMISSIONING_PASS_READY_TO_INSTALL',
        source_zip_sha256=config['source_zip_sha256'],certificate_sha256=frozen.sha256,
        manifest_sha256=final['manifest_sha256'],original_worker_token=config['finite_token'],
        actual_root_verification_sha256=sha(encoded(final)),
        original_shared_day_settled=True,updater_installed=False,updater_scheduled_cycle_observed=False)))
    print(json.dumps(dict(status='ACTUAL_ORIGINAL_COMMISSIONING_PASS_NOT_YET_INSTALLED',
        certificate_sha256=frozen.sha256)))


def main(argv=None):
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=(
        'prepare','queue-scheduled','heartbeat','alert','complete'))
    mode=parser.parse_args(argv).mode
    dict(prepare=prepare,**{'queue-scheduled':queue_scheduled},heartbeat=heartbeat,
        alert=alert,complete=complete)[mode]()


if __name__=='__main__':main()
