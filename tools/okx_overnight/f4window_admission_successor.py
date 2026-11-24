"""Host-only admission successor; retained worker source is never modified."""
import ast
import copy
import hashlib
import json
import os
from pathlib import Path
import signal
import symtable
import time
import builtins

from tools.okx_overnight import f4calendar_window as policy
from tools.okx_overnight import f4window_host_closeout as predecessor
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.f4window_control import ensure_live_window
from tools.okx_overnight.f4_production18_control import NATIVE
from tools.okx_overnight.f4_production18_control import (
    require,CONTEXT,f4r_context,normal_slot,resource,packet,qualified_source,
    sha,read,runtime,fit,ongoing,encoded,STAGE,DEADLINE,ROOT,native_profile_paths,
    daily,SHARED,now_ms,headrooms,exclusive_json,exclusive_bytes,finite,MIB,GIB,
    work_limits,n2_services,recovery)


def prepare():
    """Close original PREP once and reserve ONE WORKER only after whole FIT."""
    require_admission_intent()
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
            authenticate_retained_settlement(shared)
    # Source-only structural join must precede closing PREP/reserving WORKER;
    # successful native fixtures alone do not exercise concrete runtime names.
    for mode in ('canary','scheduled'):runtime.precreate_shape(config,mode)
    from tools.okx_overnight import f4_production18_costs as costing
    costs=costing.build(config)
    costing.authenticate_pins(config,costs['pins'])
    # Preserve even a refusal, but never create a new stage/day or market hold
    # to turn unknown terms into executable authority.
    authenticate_retained_costs(costs)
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
                    require(prep_budget['requests']==40 and 0<prep_budget['response_bytes']<=prep.PRICING_PREP['response_bytes'],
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

MODULE = 'tools/okx_overnight/f4window_admission_successor.py'
TEST = 'tests/test_okx_f4window_admission_successor.py'
FROZEN_PREPARE = 'f9337e35e9613fcc0c8c045f91d935bb33d3342306166b2ff133615b7cfc883a'
SETTLED_WORK_ROW_SHA = '2825df9a09b7ce8c02d608cf14f02cfd7f3abf1f4a9a06d976fb09904d104671'
PINS = {
    'host-calendar-closeout/STOP.json':'9142540de6c97b28b6a85dacee9c7d480eca7768fc84e7f36d475b6a15a4ce6c',
    'host-calendar-closeout/action-whole_fit_prepare-result.json':'6a9820c96060ebd1dbfcfc716bf28a8b0f6e87c727649636b08c243de7a6abff',
    'renewal/completion.json':'eaf61470aea42c89ba84e16808692517f802d75e31949436f8a822545660330c',
    'renewal/source-proof.json':'20140972b332aaf8bb9da88d0c6722c8f3c48947b86a7344fa7f1b118d1bf9df',
    'renewal-shared-work.json':'736a82be402edb576c93f7e5e1a702165a300ce20c85257817de3ff3a79565a6',
    'renewal-shared-settlement.json':'150d3268fb0f052a956abcf7e0b308ed2854d83da286847273dea232694b6281',
    'whole-cost-observation-pair700.json':'cd9d8c2f5d9348def4231bba07067fef9283ed89de813ace10a13c9238d3a8c0',
    'pre-renewal-qualified-prices.json':'519c5910977c52ec15075e74c4a3e0cf9211ec375083214da5abef259193caed',
}
FOLDER = ROOT/'host-admission-successor'
GIB = 1024**3


def verify_retained(root):
    predecessor.check_pins(root)
    predecessor.check_pins(root,PINS)


def checked_settlement(lease, receipt, row):
    """Authenticate a completed work charge; no reserve/settle API is called."""
    expected=dict(cpu_millis=100000,read_bytes=64*1024**2,
                  output_bytes=32*1024**2,wall_millis=300000,requests=0,response_bytes=0)
    require(lease['limits']==expected and row is not None
            and row['state']=='SETTLED' and json.loads(row['reserved'])==expected
            and receipt['offline_prep_excluded'] is True
            and receipt['network_separately_charged'] is True
            and receipt['result']['status']=='SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT'
            and receipt['result']['day']==lease['day'],
            'F4ADMIT_EXACT_ALREADY_SETTLED_RENEWAL_WORK')
    actual=receipt['actual'];charged=json.loads(row['actual'])
    # DailyLedger.settle conservatively raises the caller's elapsed wall to
    # its own later clock. Preserve that charged amount, never refund it or
    # demand that the earlier report be rewritten to match it.
    require(set(actual)==set(charged)==set(expected)
            and all(type(v) is int and 0<=v<=expected[k] for k,v in actual.items())
            and all(type(v) is int and 0<=v<=expected[k] for k,v in charged.items())
            and actual['wall_millis']<=charged['wall_millis']
            and all(actual[k]==charged[k]==expected[k] for k in expected if k!='wall_millis'),
            'F4ADMIT_NO_REFUND_OR_SECOND_NETWORK_SETTLEMENT')


def authenticate_retained_settlement(shared):
    verify_retained(ROOT)
    value=common.doc(ROOT/'renewal-shared-work.json')
    receipt=common.doc(ROOT/'renewal-shared-settlement.json')
    row=shared.db.execute('SELECT * FROM reservations WHERE id=?',
                          (value['lease']['token'],)).fetchone()
    require(row is not None and row['kind']=='work' and row['id']==value['lease']['token']
            and row['started_ms']==value['started_ms'] and row['day']==value['lease']['day']
            and row['deadline_ms']==value['lease']['deadline_ms']
            and hashlib.sha256(finite.encoded(dict(row))).hexdigest()==SETTLED_WORK_ROW_SHA,
            'F4ADMIT_EXACT_ORIGINAL_SETTLED_WORK_IDENTITY')
    checked_settlement(value['lease'],receipt,row)


def checked_costs(raw,costs,*,pin):
    require(hashlib.sha256(raw).hexdigest()==pin and json.loads(raw)==costs,
            'F4ADMIT_EXACT_IMMUTABLE_PARTIAL_COST_OBSERVATION')


def authenticate_retained_costs(costs):
    checked_costs(common.read(ROOT/'whole-cost-observation-pair700.json'),costs,
                  pin=PINS['whole-cost-observation-pair700.json'])


def unresolved(raw):
    table=symtable.symtable(raw,'host-admission','exec')
    known=set(table.get_identifiers())|set(dir(builtins))
    return {child.get_name():sorted(s.get_name() for s in child.get_symbols()
            if s.is_global() and s.is_referenced() and s.get_name() not in known)
            for child in table.get_children() if child.get_name()=='prepare'}


def checked_prepare_ast(old,new):
    """Only the entry guard and the two explicitly approved recovery joins."""
    old=copy.deepcopy(old)
    old.body.insert(1,ast.Expr(value=ast.Call(func=ast.Name(id='require_admission_intent',
        ctx=ast.Load()),args=[],keywords=[])))
    counts={'settlement':0,'costs':0}
    for node in ast.walk(old):
        if not isinstance(node,ast.Call) or not isinstance(node.func,ast.Name):continue
        if node.func.id=='settle_shared_preparation':
            node.func.id='authenticate_retained_settlement';counts['settlement']+=1
        elif node.func.id=='exclusive_json' and len(node.args)==2:
            path=node.args[0]
            if (isinstance(path,ast.BinOp) and isinstance(path.op,ast.Div)
                    and isinstance(path.left,ast.Name) and path.left.id=='ROOT'
                    and isinstance(path.right,ast.Constant)
                    and path.right.value=='whole-cost-observation-pair700.json'):
                node.func.id='authenticate_retained_costs';node.args=[node.args[1]];counts['costs']+=1
    require(counts==dict(settlement=1,costs=1)
            and ast.dump(old,include_attributes=False)==ast.dump(new,include_attributes=False),
            'F4ADMIT_ONLY_RETAINED_SETTLEMENT_COST_RECOVERY_NO_PIPELINE_CHANGE')


def source_contract():
    repo=Path('/srv/primus/src/historical-market-data')
    old=common.read(repo/'tools/okx_overnight/f4window_prepare.py')
    new=common.read(repo/MODULE)
    require(hashlib.sha256(old).hexdigest()==FROZEN_PREPARE
            and unresolved(new)=={'prepare':[]},'F4ADMIT_ALL_GLOBAL_BINDINGS_RESOLVED')
    function=lambda raw:next(n for n in ast.parse(raw).body
        if isinstance(n,ast.FunctionDef) and n.name=='prepare')
    checked_prepare_ast(function(old),function(new))
    head=common.call(['git','rev-parse','HEAD']).decode().strip()
    pins={}
    for name in (MODULE,TEST):
        raw=common.read(repo/name)
        require(common.call(['git','show',head+':'+name])==raw,'F4ADMIT_COMMITTED_HOST_SOURCE')
        pins[name]=hashlib.sha256(raw).hexdigest()
    cfg=common.doc(NATIVE/'config.json')
    require(cfg['source_zip_sha256']==predecessor.ZIP
            and len(cfg['source_sha256'])==495
            and MODULE not in cfg['source_sha256'] and TEST not in cfg['source_sha256'],
            'F4ADMIT_HOST_ONLY_OUTSIDE_UNCHANGED_QUALIFIED_CLOSURE')
    return dict(commit=head,source_sha256=pins)


def require_fresh_source_window(stamp):
    require(type(stamp) is int,'F4ADMIT_INTEGER_FRESH_CLOCK')
    proof=common.doc(ROOT/'renewal/source-proof.json')
    # Actual frozen guard, same bound and strict comparison, not a faster
    # assumed duration, refreshed source timestamp or a shifted bootstrap.
    ensure_live_window(dict(source_gap_probe_proof=proof),now_ms=stamp)


def ready(*,stamp):
    require(os.environ.get(f4r_context.KEY)==f4r_context.WINDOW_CORRECTED_NAME,
            'F4ADMIT_ONLY_EXACT_CORRECTED_CONTEXT')
    policy.clock(stamp/1000)
    verify_retained(ROOT)
    require_fresh_source_window(stamp)
    require(not STAGE.exists() and not FOLDER.exists()
            and not any((ROOT/name).exists() for name in
                ('production-config.json','market-admission.json',
                 'whole-fit-before-admission-pair700.json','preparation-settlement-pair700.json')),
            'F4ADMIT_ONE_UNUSED_SUCCESSOR_NO_REPLAY')


def require_admission_intent():
    verify_retained(ROOT)
    require_fresh_source_window(now_ms())
    intent=common.doc(FOLDER/'intent.json')
    current=source_contract()
    require(intent['source']['source_sha256']==current['source_sha256']
            and intent['retained_pins']==PINS
            and not (FOLDER/'result.json').exists()
            and not (FOLDER/'STOP.json').exists(),
            'F4ADMIT_AUTHENTIC_UNCONSUMED_HOST_INTENT')


def check():
    """Read-only preflight; neither a ledger writer nor an admission attempt."""
    source=source_contract()
    try:
        ready(stamp=now_ms())
    except (RuntimeError,ValueError,AssertionError) as error:
        print(json.dumps(dict(status='STOP_BEFORE_ADMISSION_NO_NEW_GET',
            reason=str(error),source=source,admission_started=False,
            original_renewal_preserved=True,provider_requests=0,worker_starts=0)))
        return 78
    print(json.dumps(dict(status='PREFLIGHT_FRESH_NOT_ADMISSION',source=source)))
    return 0


def admit():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4prep_closeout_action import own_cpu
    from tools.okx_overnight.a1_meter import allocation,process_io
    enforce()
    require(os.getuid()==os.geteuid()==1000
            and os.environ.get('PRIMUS_HMD_F4_ADMISSION_ONLY_APPROVED')=='approved'
            and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved',
            'F4ADMIT_EXPLICIT_OWNER')
    ready(stamp=now_ms())  # Before intent, authority DB or any market admission.
    source=source_contract()
    # The failed first candidate can never use this native allowance.
    unused=f4r_context.CONTROL/policy.BASE_ROOT/'action-native_b-intent.json'
    require(not unused.exists(),'F4ADMIT_ONLY_UNUSED_CANDIDATE1_NATIVE_B_ENVELOPE')
    upper=policy.plan()['actions']['window1_native_b']
    require(upper==dict(cpu_millis=315000,read_bytes=5*GIB//2,
                       output_bytes=128*MIB,wall_seconds=660)
            and time.time()+660<policy.PREP_END,'F4ADMIT_EXACT_REASSIGNED_UPPER_FIXED_END')
    FOLDER.mkdir(mode=0o700)
    exclusive_json(FOLDER/'intent.json',dict(source=source,retained_pins=PINS,
        upper=upper,started_ms=now_ms(),provider_requests=0,new_native_starts=0,
        reassigns_only_unused='window1_native_b',spent_uppers_refunded=False))
    resource.setrlimit(resource.RLIMIT_CPU,(310,315));signal.alarm(660)
    cpu,reads,start=own_cpu(),process_io()['rchar'],time.monotonic()
    status,reason='PASS_ADMISSION_NOT_COMMISSIONING',None
    try:
        prepare()
    except BaseException as error:
        status,reason='STOP_RETAINED_NO_RETRY',str(error)[:2048]
        raise
    finally:
        used_cpu,used_read=own_cpu()-cpu,process_io()['rchar']-reads
        physical=sum(allocation(path)['allocated_bytes'] for path in policy.prep_roots() if path.exists())
        if not (0<=used_cpu<=upper['cpu_millis']*1000 and 0<=used_read<=upper['read_bytes']
                and time.monotonic()-start<=660 and physical<=policy.PRICING_PREP['output_bytes']):
            status,reason='STOP_RETAINED_NO_RETRY','POSTED_RESOURCE_UPPER_EXCEEDED'
        value=dict(status=status,reason=reason,charged_upper=upper,
            host_cgroup_cpu_microseconds=used_cpu,host_syscall_rchar_delta=used_read,
            elapsed_seconds=time.monotonic()-start,all_retained_prep_allocated_bytes=physical,
            source=source,retained_pins=PINS,provider_requests=0,
            accounting_basis='FULL_REASSIGNED_UPPER_NO_REFUND')
        exclusive_json(FOLDER/'result.json',value)
        if status!='PASS_ADMISSION_NOT_COMMISSIONING':
            exclusive_json(FOLDER/'STOP.json',value)
        require(status=='PASS_ADMISSION_NOT_COMMISSIONING','F4ADMIT_STOP_NO_RETRY')
    signal.alarm(0)


if __name__=='__main__':
    import sys
    if sys.argv[1:]==['check']:raise SystemExit(check())
    elif sys.argv[1:]==['admit']:admit()
    else:raise ValueError('F4ADMIT_EXACT_CHECK_OR_ONE_ADMISSION')
