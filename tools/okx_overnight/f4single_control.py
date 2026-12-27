"""Bounded fifth-hold controller. No activation, IO or requests at import."""
import hashlib
import json
import os
import resource
import signal
import sys
import time
from tools.okx_overnight import f4single_successor as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
if os.environ.get(c.KEY) in (c.BINDING_NAME,c.REPLACEMENT_NAME,*c.UTC_CONTEXTS):a=c.authority_module(os.environ[c.KEY])

MODULE='tools/okx_overnight/f4single_control.py'
PINS={
    'STOP.json':'bb7834b747fc82a10ade56a6db401db1518d3d064d178f63e040fc24fbbe0282',
    'host-calendar-closeout/STOP.json':'9142540de6c97b28b6a85dacee9c7d480eca7768fc84e7f36d475b6a15a4ce6c',
    'renewal/completion.json':'eaf61470aea42c89ba84e16808692517f802d75e31949436f8a822545660330c',
    'renewal/source-proof.json':'20140972b332aaf8bb9da88d0c6722c8f3c48947b86a7344fa7f1b118d1bf9df',
    'renewal-shared-work.json':'736a82be402edb576c93f7e5e1a702165a300ce20c85257817de3ff3a79565a6',
    'renewal-shared-settlement.json':'150d3268fb0f052a956abcf7e0b308ed2854d83da286847273dea232694b6281',
    'whole-cost-observation-pair700.json':'cd9d8c2f5d9348def4231bba07067fef9283ed89de813ace10a13c9238d3a8c0'}

def forecast(prices,shared,*,now_ms,prep_wall_millis):
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    from tools.okx_overnight.f4window_control import lifetime
    f.require(shared['stop_reason'] is None and shared['pending_reservations']==0,
        'F4SINGLE_SHARED_QUIESCENT')
    result=calendar_fit(dict(prices,prep_debit=a.PRICING_PREP),now_ms=now_ms,
        charged=shared['charged'],prep_wall_millis=prep_wall_millis,policy=a)
    steps=result['calendar']['plan']['steps']
    if a.__name__.endswith(('.f4binding_repair','.f4replacement','.f4utc_authority','.f4cache_authority','.f4cache_prefreeze')):
        # The owner amended the complete calendar, NOT the dated grant.
        # calendar_fit has packed every transaction under its actual UTC-day
        # cap; later days retain ordinary caps and need no synthetic rollover.
        f.require(a.CLOCK_OWNER=='Làm luôn di' and a.DAY_CAPS==a.parent.DAY_CAPS
            and a.DATED_CAPS==a.parent.DATED_CAPS,
            'F4BIND_CLOCK_ONLY_NO_DATED_GRANT_EXTENSION')
    else:
        f.require(next(s for s in steps if s['name']=='venue')['end_ms']<=20782*86400000,
            'F4SINGLE_VENUE_MUST_FINISH_24NOV_UTC')
    return dict(result,lifetime=lifetime(prices))

def retained():
    root=c.CONTROL/a.PREDECESSOR_ROOT;facts={}
    for relative,pin in PINS.items():
        f.require(common.sha(common.read(root/relative))==pin,'F4SINGLE_EXACT_RETAINED_FAILURE_COSTS')
        facts[relative]=pin
    for relative in ('native-110-2g','native-111-1g','full-density-clock-corrected/finite',
            'full-density-clock-corrected/ongoing'):
        saved=common.doc(root/relative/'inspect.json')
        actual=json.loads(common.call(['sudo','-n','docker','inspect',saved['Id']]))[0]
        state=actual['State']
        f.require(actual['Id']==saved['Id'] and state['Status']=='exited'
            and state['Pid']==state['ExitCode']==0 and not state['OOMKilled']
            and actual['RestartCount']==0,'F4SINGLE_ACTUAL_PREDECESSOR_TERMINALS')
        facts[relative+'/inspect.json']=common.sha(common.read(root/relative/'inspect.json'))
    actual=json.loads(common.call(['sudo','-n','docker','inspect',
        'fb2b0589c054d08ea626aacf4601d00218968af3b5529b5aa82349397c0e1ec9']))[0]
    f.require(actual['State']['Status']=='created' and actual['State']['Pid']==0
        and actual['State']['StartedAt']=='0001-01-01T00:00:00Z','F4SINGLE_OLD_CREATE_NEVER_STARTED')
    return facts

def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.getuid()==os.geteuid()==1000 and c.context()['name']==c.SINGLE_NAME
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4SINGLE_OWNER_APPROVED')
    a.clock(time.time());root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4SINGLE_NEW_ROOT_UNUSED_STAGE9')
    # Planning was performed before activation and receives its FULL posted
    # debit. All unconsumed envelope/bootstrap/control bounds must still fit.
    f.require(time.time()+a.plan()['full_wall_upper_seconds']-1800<a.PREP_END,
        'F4SINGLE_ALL_REMAINING_ACTIONS_FIT_PREP')
    card=common.read(repo/a.DOC);source=common.read(repo/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.sha(card)==a.PROPOSAL and common.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and common.call(['git','show',commit+':'+MODULE])==source,'F4SINGLE_COMMITTED_CARD_SOURCE')
    facts=retained();names=f4full_measure.preflight_names();host=ctl.activation.host();health=a.health()
    f.require(common.sha(common.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
        ==a.MANIFEST,'F4SINGLE_EXACT_MANIFEST_NO_REPIN')
    prices=common.doc(c.CONTROL/a.PREDECESSOR_ROOT/'pre-renewal-qualified-prices.json')
    with ctl.original_db() as db:
        # This report is READONLY; offline PREP is not fictional shared Work.
        shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
        a.hold_rows(db,include_new=False)
        packed=forecast(prices,shared,now_ms=ctl.now(),prep_wall_millis=a.PREP_END*1000-ctl.now())
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'planning-posted.json',dict(upper=a.plan()['actions']['planning'],
            basis='FULL_SOURCE_PREPARATION_DEBIT_RETAINED',first_epoch=a.PREPARATION_FIRST))
        exclusive_json(root/'host-names-preflight.json',names);common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json',packed)
        exclusive_json(root/'activation-intent.json',dict(retained=facts,host=host,health=health,
            shared=shared,first_preparation_epoch=a.PREPARATION_FIRST,provider_requests=0,
            clock_owner=a.CLOCK_OWNER))
        receipt=a.install(db,source_commit=commit,source_sha256=common.sha(source),
            retained_sha256=common.sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=common.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        a.pending(db,now_ms=ctl.now())
        exclusive_json(root/'activation-result.json',dict(status='FIVE_EXACT_PREP_HOLDS_NO_MARKET',
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),provider_requests=0))
    signal.alarm(0);print(json.dumps(dict(status='FIVE_EXACT_PREP_HOLDS_NO_MARKET',root=str(root))))

def calendar():
    from tools.okx_overnight import f4_production18_control as ctl,f4full_pricing as pricing,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    cfg=ctl.qualified_source()
    prices=pricing.build(dict(manifest_sha256=a.MANIFEST,source_zip_sha256=cfg['source_zip_sha256'],
        native_profiles=ctl.native_profile_paths(ctl.ROOT),utc_transaction_contract_version=1),policy=a)
    shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now_ms())
    packed=forecast(prices,shared,now_ms=ctl.now_ms(),prep_wall_millis=480000)
    exclusive_json(ctl.ROOT/'pre-renewal-qualified-prices.json',prices)
    exclusive_json(ctl.ROOT/'pre-renewal-calendar.json',packed)
    signal.alarm(0);print(json.dumps(dict(status='QUALIFIED_CALENDAR_WINDOW_PASS_BEFORE_GET')))

def corrective_begin():
    """One append-only pre-GET correction; no extra hold or clock reset."""
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME and
        os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4SINGLE_CORRECTION_APPROVED')
    a.clock(time.time());root=c.context()['root'];old=c.CONTROL/a.BASE_ROOT
    f.require(not root.exists() and not c.context()['stage'].exists(), 'F4SINGLE_ONE_UNUSED_CORRECTION')
    failed=common.read(old/'STOP.json');f.require(common.doc(old/'STOP.json')['status']=='STOP_RETAINED',
        'F4SINGLE_RETAIN_REAL_FAILED_INITIAL')
    f.require(not (old/'action-renewal-intent.json').exists(), 'F4SINGLE_NO_CORRECTION_AFTER_GET_INTENT')
    source=common.read(ctl.activation.REPO/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.call(['git','show',commit+':'+MODULE])==source,'F4SINGLE_CORRECTION_COMMITTED')
    with ctl.original_db() as db:
        a.hold_rows(db)
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()==(0,0),
            'F4SINGLE_UNUSED_NEW_NETWORK')
        names=f4full_measure.preflight_names();root.mkdir(mode=0o700)
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'host-names-preflight.json',names);common.bootstrap_contract(root)
        result=a.install_correction(db,source_commit=commit,source_sha256=common.sha(source),
            failed_sha256=common.sha(failed),now_ms=ctl.now())
        exclusive_json(root/'authority.json',result)
        exclusive_json(root/'activation-result.json',dict(status='ONE_CORRECTION_SAME_FIVE_HOLDS_NO_GET',
            first_preparation_epoch=a.PREPARATION_FIRST,provider_requests=0,clock_reset=False))
    signal.alarm(0);print(json.dumps(dict(status='ONE_CORRECTION_SAME_FIVE_HOLDS_NO_GET',root=str(root))))

def renew_admit_canary():
    """ONE real slot, no reacquisition gap and no second canary by waiter."""
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.okx_overnight import f4_production18_runtime as runtime
    from tools.okx_overnight.f4window_control import ensure_live_window
    normal_slot()
    from tools.okx_overnight import f4single_chain as chain
    with chain.sequence():
        chain.action('renewal',100,300,common.run)
        chain.action('whole_fit_prepare',60,180,common.run)
        cfg=runtime.approved_config();ensure_live_window(cfg,now_ms=runtime.now_ms())
        runtime.run_cycle('canary')
    receipt=common.doc(runtime.STAGE/'canary/host-cycle-result.json')
    f.require(receipt['same_finite_worker_pending'] is True,'F4SINGLE_ACTUAL_CANARY_BEFORE_WAITER')
    exclusive_json(c.context()['root']/'slot-held-canary-completion.json',dict(
        status='ACTUAL_CANARY_EXIT0_SAME_SLOT_NOT_SECOND_MARKET_START',
        receipt_sha256=common.sha(common.read(runtime.STAGE/'canary/host-cycle-result.json'))))

if __name__=='__main__':
    if sys.argv[1:]==['binding-begin']:
        from tools.okx_overnight.f4binding_control import begin as binding_begin
        binding_begin()
    elif sys.argv[1:]==['begin']:begin()
    elif sys.argv[1:]==['corrective-begin']:corrective_begin()
    elif sys.argv[1:]==['calendar']:calendar()
    elif sys.argv[1:]==['renew-admit-canary']:renew_admit_canary()
    else:raise ValueError('F4SINGLE_EXACT_ACTION')
