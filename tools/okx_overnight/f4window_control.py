"""One bounded window successor: preflight first, renewal last, no replay."""
import hashlib
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4calendar_window as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4window_control.py'
def sha(raw):return hashlib.sha256(raw).hexdigest()

def metadata_handoff(storage,*,now_ms):
    """Only the approved two leaves; reconstruct exact old bytes explicitly."""
    from tools.okx_overnight import f4_daily_audit as audit,f4full_manifest as metadata
    current=common.read(storage/'_primus_metadata/release_manifest.json')
    f.require(sha(current)==a.MANIFEST,'F4WINDOW_EXACT_CURRENT_METADATA_PIN')
    previous=metadata.strict(current)
    previous['updated_at']='2026-11-23T01:11:50+00:00'
    previous['datasets'][5]['audit_sha256']=audit.NEW_AUDIT
    raw=json.dumps(previous,indent=2,sort_keys=True).encode()
    candidates=[v for v in (raw,raw+b'\n') if sha(v)==a.parent.MANIFEST]
    f.require(len(candidates)==1,'F4WINDOW_EXACT_RECONSTRUCTED_OLD_BYTES')
    # Storage is on the volume; private operational audits remain at the
    # established runtime path, not a sibling of the payload mount.
    report=audit.compare(candidates[0],current,common.read(audit.AUDIT_PATH),now_ms=now_ms)
    return dict(report,preimage_reconstructed=True,canonical_manifest_written=False)

def canary_bound(prices):
    """Versioned named phases, or the UNCHANGED historical price predicate."""
    from tools.okx_overnight.f4_calendar_forecast import finite_transactions,CAPS
    from tools.okx_overnight.f4_m4_day import cycle_price
    if prices.get('transactions') is None:return cycle_price(prices['finite_price'])
    return finite_transactions({k:prices['finite_price'][k] for k in CAPS},
        prices['transactions'])['canary']


def lifetime(prices,*,prepare_ms=180000):
    # A scheduled successor uses the newly published native frontier; it must
    # not seed the same empty dataset for a second time.
    bound=canary_bound(prices)
    duration=prepare_ms+bound['wall_millis']
    f.require(duration<28*300000,'F4WINDOW_ONE_CANARY_MUST_FIT_SOURCE_PAGE_LIFETIME')
    return dict(rolling_rows=100,required_rows=72,retention_headroom_millis=28*300000,
        prepare_and_canary_bound_millis=duration,window_shift_allowed=False,renewals=1)

def forecast(prices,shared,*,initial=False):
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    f.require(shared['stop_reason'] is None and shared['pending_reservations']==0,
        'F4WINDOW_SHARED_QUIESCENT')
    prices=dict(prices,prep_debit=a.PRICING_PREP)
    now=int(time.time()*1000)
    if initial:a.clock(now/1000,initial=True)
    return dict(calendar_fit(prices,now_ms=now,charged=shared['charged'],
        prep_wall_millis=14400000 if initial else 180000,policy=a),lifetime=lifetime(prices))

def retained():
    from tools.okx_overnight import f4bootstrap_night as old
    root=c.CONTROL/old.ROOT_NAME
    facts=common.retained()
    pins={'STOP.json':a.OLD_STOP,'create-evidence-recovery/STOP.json':a.CALENDAR_STOP,
        'renewal/completion.json':'c3fab05d08d4facc24f9be6338d2293fc40e476f1a4b7c0c807b83da40020fe2',
        'renewal/source-proof.json':'fc4ac9e3b0ddc5a507ba590f4916a754559db3c7eaecfe94b795e734f9ce95f9'}
    for relative,pin in pins.items():
        f.require(sha(common.read(root/relative))==pin,'F4WINDOW_RETAIN_OLD_FAILURE_AND_RENEWAL')
        facts[str(root/relative)]=pin
    for relative in ('native-106-2g','native-107-1g','full-density-clock-corrected/finite',
            'full-density-clock-corrected/ongoing'):
        inspect=common.doc(root/relative/'inspect.json')
        actual=json.loads(common.call(['sudo','-n','docker','inspect',inspect['Id']]))[0]
        state=actual['State']
        f.require(state['Status']=='exited' and state['Pid']==state['ExitCode']==0
            and not state['OOMKilled'] and actual['RestartCount']==0,'F4WINDOW_OLD_ACTUAL_TERMINALS')
        facts[str(root/relative/'inspect.json')]=sha(common.read(root/relative/'inspect.json'))
    old_create=json.loads(common.call(['sudo','-n','docker','inspect',
        '54db05cf83a0e9e67a4b20372a574f2fc708d57c4f55cc2a97f9997ee04bcf77']))[0]
    f.require(old_create['State']['Status']=='created' and old_create['State']['Pid']==0
        and old_create['State']['StartedAt']=='0001-01-01T00:00:00Z'
        and not (root/'precreate-rewindow/terminal.json').exists(),'F4WINDOW_FAILED_CREATE_NOT_RELABELLED')
    return facts

def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(c.context()['name']==c.WINDOW_NAME and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4WINDOW_OWNER_APPROVAL')
    a.clock(time.time(),initial=True);root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4WINDOW_ONE_NEW_ROOT_NO_MARKET')
    source=common.read(repo/MODULE);card=common.read(repo/a.DOC)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(sha(card)==a.PROPOSAL and common.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and common.call(['git','show',commit+':'+MODULE])==source,'F4WINDOW_COMMITTED_APPROVED_SOURCE')
    facts=retained();handoff=metadata_handoff(ctl.activation.PHYSICAL/'storage',now_ms=ctl.now())
    names=f4full_measure.preflight_names();host=ctl.activation.host();health=a.health()
    oldprices=common.doc(c.CONTROL/a.parent.ROOT_NAME/'finish-qualified-prices.json')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=shared.report(now_ms=ctl.now());a.hold_rows(db,include_new=False)
        f.require(before['historical_stop_acknowledged'],'F4WINDOW_KEEP_ORIGINAL_STOP_ACK')
        packed=forecast(oldprices,before,initial=True)
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'host-names-preflight.json',names)
        common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json',dict(packed,
            basis='RETAINED_PRICE_FORECAST_NOT_NEW_SOURCE_QUALIFICATION'))
        exclusive_json(root/'metadata-handoff.json',handoff)
        exclusive_json(root/'activation-intent.json',dict(retained=facts,host=host,health=health,
            original_shared=before,first_preparation_epoch=a.PREPARATION_FIRST,provider_requests=0))
        receipt=a.install(db,source_commit=commit,source_sha256=sha(source),
            retained_sha256=sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        a.pending(db,now_ms=ctl.now())
        after=shared.report(now_ms=ctl.now())
        f.require(after['charged']==before['charged'] and after['pending_reservations']==0,
            'F4WINDOW_NO_SHARED_QUOTA_RESET')
        exclusive_json(root/'activation-result.json',dict(status='FOUR_EXACT_PREP_HOLDS_NO_MARKET',
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=after))
    signal.alarm(0);print(json.dumps(dict(status='FOUR_EXACT_PREP_HOLDS_NO_MARKET',root=str(root))))

def calendar():
    from tools.okx_overnight import f4_production18_control as ctl,f4full_pricing as price,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    cfg=ctl.qualified_source()
    config=dict(manifest_sha256=a.MANIFEST,source_zip_sha256=cfg['source_zip_sha256'],
        native_profiles=ctl.native_profile_paths(ctl.ROOT))
    prices=price.build(config,policy=a)
    shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
    packed=forecast(prices,shared)
    exclusive_json(ctl.ROOT/'pre-renewal-qualified-prices.json',prices)
    exclusive_json(ctl.ROOT/'pre-renewal-calendar.json',packed)
    signal.alarm(0);print(json.dumps(dict(status='QUALIFIED_CALENDAR_AND_WINDOW_PASS_BEFORE_RENEWAL')))

def ensure_live_window(config,*,now_ms):
    """After acquiring the real slot, BEFORE a Work/GET, no second renewal."""
    prices=common.doc(c.context()['root']/'pre-renewal-qualified-prices.json')
    from tools.okx_overnight.f4_production18_runtime import uses_utc_contract
    f.require(not uses_utc_contract(config) or prices.get('transactions') is not None,
        'F4WINDOW_UTC_LIFETIME_CANNOT_DOWNGRADE_TO_LEGACY')
    end=config['source_gap_probe_proof']['bootstrap_end_ms']
    bound=canary_bound(prices)['wall_millis']
    f.require(type(end) is int and now_ms+bound-end<28*300000,
        'F4WINDOW_SLOT_WAIT_MUST_NOT_EVICT_FIXED_GRID')

def corrective_begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(c.context()['name']==c.WINDOW_CORRECTED_NAME
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4WINDOW_CORRECTIVE_OWNER')
    old=c.CONTROL/a.BASE_ROOT;root=c.context()['root'];stop=common.doc(old/'STOP.json')
    f.require(not root.exists() and not c.context()['stage'].exists()
        and stop['status']=='STOP_RETAINED' and stop['action'] not in ('renewal','whole_fit_prepare')
        and stop.get('error_type') in ('AssertionError','ValueError','TypeError','KeyError',
            'FileNotFoundError','ImportError','ModuleNotFoundError'),
        'F4WINDOW_ONLY_ONE_PRE_MARKET_TECHNICAL_SOURCE_CORRECTION')
    for path in old.glob('native-*-*g/launch.json'):
        observed=json.loads(common.call(['sudo','-n','docker','inspect',common.doc(path)['container_id']]))[0]
        f.require(observed['State']['Pid']==0 and not observed['State']['Running']
            and not observed['State']['OOMKilled'] and observed['RestartCount']==0,
            'F4WINDOW_NO_CORRECTION_OF_LIVE_OR_OOM_WORKER')
    for path in old.glob('full-density-*/*/created.json'):
        observed=json.loads(common.call(['sudo','-n','docker','inspect',common.doc(path)['container_id']]))[0]
        f.require(observed['State']['Pid']==0 and not observed['State']['Running']
            and not observed['State']['OOMKilled'] and observed['RestartCount']==0,
            'F4WINDOW_NO_CORRECTION_OF_LIVE_OR_OOM_MATCHING')
    source=common.read(ctl.activation.REPO/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.call(['git','show',commit+':'+MODULE])==source,'F4WINDOW_CORRECTION_COMMITTED')
    handoff=metadata_handoff(ctl.activation.PHYSICAL/'storage',now_ms=ctl.now())
    names=f4full_measure.preflight_names()
    with ctl.original_db() as db:
        receipt=a.install_correction(db,source_commit=commit,source_sha256=sha(source),
            failed_sha256=sha(common.read(old/'STOP.json')),now_ms=ctl.now())
        root.mkdir(mode=0o700);exclusive_json(root/'authority.json',receipt)
        exclusive_json(root/'action-plan.json',a.plan());exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'metadata-handoff.json',handoff);common.bootstrap_contract(root)
        a.pending(db,now_ms=ctl.now())
    signal.alarm(0);print(json.dumps(dict(status='ONE_TECHNICAL_CORRECTION_SAME_HOLD',root=str(root))))

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif sys.argv[1:]==['corrective_begin']:corrective_begin()
    elif sys.argv[1:]==['calendar']:calendar()
    else:raise ValueError('F4WINDOW_EXACT_ACTION')
