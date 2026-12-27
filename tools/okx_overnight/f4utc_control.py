"""Approved append-only UTC bootstrap; no IO at import and no implicit retry."""
import json
import os
from pathlib import Path
import resource
import signal
import time
from tools.okx_overnight import f4utc_authority as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4utc_control.py'
RETAINED={
    'authority.json':'5bdf44eed0d0e206e1f9dda3b8b6b6f278ec3df99e0ea70fdd4a974a1abcf130',
    'STOP.json':'fda60e3487f86d230f98987a12156760a91fde9a3a89f6cedb7fdb0f82620e7a',
    'action-whole_fit_prepare-result.json':'6c52bdaacde135d990cc7dba08171071625ec2c197dd9bdf24fdc22406558650',
    'renewal/completion.json':'af432cef17099476c5a9eca623a707f1a6471cbe0daae74186a50a1c8b29ff68'}

def retained():
    root=c.CONTROL/a.parent.ROOT_NAME;facts={}
    for name,pin in RETAINED.items():
        f.require(common.sha(common.read(root/name))==pin,'F4UTC_RETAIN_EXACT_FAILED_PREDECESSOR')
        facts[name]=pin
    stop=common.doc(root/'STOP.json')
    f.require(stop['status']=='STOP_RETAINED' and not c.context()['stage'].exists(),
        'F4UTC_STOP_NOT_RELABELLED_NO_STAGE9')
    for rel in ('native-118-2g','native-119-1g','full-density-clock-corrected/finite',
            'full-density-clock-corrected/ongoing'):
        cfg='inspect.json';saved=common.doc(root/rel/cfg)
        actual=json.loads(common.call(['sudo','-n','docker','inspect',saved['Id']]))[0]
        state=actual['State']
        f.require(actual['Id']==saved['Id'] and state['Status']=='exited'
            and state['Pid']==state['ExitCode']==0 and state['OOMKilled'] is False
            and actual['RestartCount']==0,'F4UTC_REAL_RETAINED_TERMINAL')
        facts[rel+'/'+cfg]=common.sha(common.read(root/rel/cfg))
    raw=common.read(root/'native-118-2g/source.zip')
    f.require(common.sha(raw)=='83e84c6fc09a611c031fbcccd5e39952616541496a42284f5f59032c65429a23',
        'F4UTC_KEEP_ORIGINAL_FROZEN_ZIP')
    facts['old_zip_sha256']=common.sha(raw)
    return facts

def forecast(prices,shared,*,now_ms,prep_wall_millis):
    from tools.okx_overnight import f4complete_preflight, f4_transaction_costs
    f.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
        and shared['historical_stop_acknowledged'],'F4UTC_SHARED_CLEAN_NO_WAIVER')
    tx=f4_transaction_costs.build(terms=prices['finite_cost']['terms'],
        pins=prices['finite_cost']['pins'],watermark=True)
    revised=dict(prices,transactions=tx,finite_price=tx['full_price'],prep_debit=a.PRICING_PREP)
    packed=f4complete_preflight.calendar_fit(revised,now_ms=now_ms,charged=shared['charged'],
        prep_wall_millis=prep_wall_millis,policy=a)
    return dict(packed,qualification='OLD_SOURCE_FORECAST_NOT_NEW_NATIVE_QUALIFICATION',
        may_start_market=False)

def check_headrooms(db,prices):
    from tools.okx_overnight import f4commission_control as ctl, f4_utc_recovery_plan as quote
    from tools.okx_overnight import f4_transaction_costs
    a.hold_rows(db,include_new=False)
    meta=f._meta(db,a.BINDING,int(time.time()*1000),active=False)
    f.require(meta[5] is None,'F4UTC_ORIGINAL_FINITE_NOT_STOPPED')
    charged=f._totals(db);whole=ctl.whole(dict(charged=charged))
    tx=f4_transaction_costs.build(terms=prices['finite_cost']['terms'],
        pins=prices['finite_cost']['pins'],watermark=True)
    pending=quote.whole_remaining(finite_price=tx['full_price'],
        modes={k:v['transaction'] for k,v in prices['modes'].items()},finalization=prices['finalization'])
    # Old pending PREPs are ALREADY in totals; only new PREP + future work is added.
    for before,caps in ((charged,a.FINITE_CAPS),(whole,a.WHOLE_CAPS),
            (f._totals(db,'F4'),dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)))):
        f.require(all(before[k]+pending[k]<=v for k,v in caps.items()),
            'F4UTC_ALL_FRESH_GLOBAL_STAGE_WHOLE_HEADROOMS')
    return dict(finite_charged=charged,whole_charged=whole,new_remaining=pending,
        all_old_preps_already_in_totals=True,old_costs_reset=False)

def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight import f4replacement_control
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_UTC_APPROVED')=='approved','F4UTC_EXACT_OWNER')
    stamp=time.time();a.clock(stamp)
    f.require(stamp+a.plan()['full_wall_upper_seconds']<a.PREP_END,'F4UTC_FULL_PREP_FIXED_CLOCK_FIT')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4UTC_ONE_FRESH_ROOT_UNUSED_STAGE9')
    card=common.read(repo/a.DOC);source=common.read(repo/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.sha(card)==a.PROPOSAL and common.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and common.call(['git','show',commit+':'+MODULE])==source,'F4UTC_COMMITTED_APPROVED_SOURCE_CARD')
    facts=retained();counts=f4replacement_control.actual_start_counts()
    names=f4full_measure.preflight_names();host=ctl.activation.host();health=a.health()
    old=c.CONTROL/a.parent.ROOT_NAME
    prices=common.doc(old/'pre-renewal-qualified-prices.json')
    shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
    packed=forecast(prices,shared,now_ms=ctl.now(),prep_wall_millis=a.plan()['full_wall_upper_seconds']*1000)
    current=common.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    f.require(common.sha(current)==a.MANIFEST,'F4UTC_EXACT_PIN_NO_EXTERNAL_REPIN')
    with ctl.original_db() as db:
        accounting=check_headrooms(db,prices);a.predecessor(db)
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_json(root/'clock.json',dict(prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
            original_first_epoch=a.FIRST,original_preparation_first_epoch=a.PREPARATION_FIRST,
            old_replacement_first_epoch=a.parent.ACTIVATION_FIRST,clock_reset_allowed=False))
        # A retained paid handoff, NOT a new transition or a second free ordinal.
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json','metadata-handoff-1.json'):
            exclusive_bytes(root/name,common.read(old/name))
        exclusive_json(root/'retained-metadata-handoff.json',dict(root=str(old),ordinal=1,max_total=5))
        exclusive_json(root/'actual-start-counts.json',counts)
        exclusive_json(root/'complete-retained-accounting.json',dict(facts=facts,headrooms=accounting))
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'planning-posted.json',dict(upper=a.plan()['actions']['planning'],
            basis='FULL_SOURCE_REGRESSION_DEBIT_INCLUDES_PRIOR_REPAIR_NO_REFUND'))
        exclusive_json(root/'host-names-preflight.json',names);common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json',packed)
        exclusive_json(root/'activation-intent.json',dict(host=host,health=health,shared=shared,
            actual_counts=counts['counts'],provider_requests=0,old_costs_reset=False))
        receipt=a.install(db,source_commit=commit,source_sha256=common.sha(source),
            retained_sha256=common.sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=common.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        a.pending(db,now_ms=ctl.now())
        exclusive_json(root/'activation-result.json',dict(status='SIX_EXACT_PREP_HOLDS_NO_MARKET',
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),provider_requests=0,new_holds=1))
    signal.alarm(0);print(json.dumps(dict(status='SIX_EXACT_PREP_HOLDS_NO_MARKET',root=str(root))))

def commissioning():
    """One slot-held renewal/admission/canary, then an IDLE frozen waiter.

    There is no retry here. The waiter observes natural installed executions
    and releases the build slot throughout day/slot waits.
    """
    import subprocess
    from tools.okx_overnight import f4single_control,f4now_waiter as waiter
    from tools.okx_overnight import f4_production18_runtime as runtime
    f.require(a.selected() and os.environ.get('PRIMUS_HMD_F4_UTC_APPROVED')=='approved',
        'F4UTC_COMMISSIONING_EXACT_OWNER_CONTEXT')
    f4single_control.renew_admit_canary()
    cfg=runtime.approved_config();pin=cfg['source_zip_sha256'];source=runtime.STAGE/'source.zip'
    code=c.prefix()+f'import hashlib,sys;from pathlib import Path;p=Path({str(source)!r});b=p.read_bytes();'+\
        f'assert len(b)<=4194304 and hashlib.sha256(b).hexdigest()=={pin!r};sys.path.insert(0,str(p));'+\
        'from tools.okx_overnight.f4now_waiter import main;main()'
    args=['sudo','-n','systemd-run','--unit='+waiter.UNIT.removesuffix('.service'),
        '--property=User=bobby','--property=WorkingDirectory='+str(runtime.packet.REPO),
        '--property=Slice=primus-build.slice','--property=CPUQuota=25%',
        '--property=MemoryMax='+str(512*1024**2),'--property=MemorySwapMax=0',
        '--property=TasksMax=128','--property=Restart=no',
        '--property=RuntimeMaxSec='+str(max(1,int(a.DEADLINE-time.time()))),
        '--setenv=PRIMUS_HMD_FINISH_F_APPROVED=approved',
        '--setenv='+c.KEY+'='+c.UTC_NAME,'/usr/bin/python3','-I','-B','-c',code]
    exclusive_json(c.context()['root']/'waiter-launch-intent.json',dict(argv=args,
        source_zip_sha256=pin,deadline_epoch=a.DEADLINE,no_idle_build_slot=True))
    subprocess.run(args,check=True,timeout=20)
    exclusive_json(c.context()['root']/'waiter-launched.json',dict(unit=waiter.UNIT,
        status='CANARY_PASS_FROZEN_WAITER_STARTED_NOT_COMMISSIONED',source_zip_sha256=pin))

if __name__=='__main__':
    if __import__('sys').argv[1:]==['begin']:begin()
    elif __import__('sys').argv[1:]==['commissioning']:commissioning()
    else:raise ValueError('F4UTC_EXACT_ACTION')
