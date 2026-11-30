"""Pinned HOST handoff to original unused commissioning; no import action.

Reuse the existing complete pricing, native/reader/CAS/timer implementations.
Never reserve a new financial WORKER, reset counters or replay a failed gate.
"""
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
from tools.okx_overnight import f4dated_recovery as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools import f4_host_recovery_20261125 as finance
if os.environ.get(c.KEY) in c.FASTPATH_CONTEXTS:a=c.authority_module(os.environ[c.KEY])

PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
REPO=Path('/srv/primus/src/historical-market-data')
UNIT='primus-hmd-okx-f4-dated-recovery-waiter-20261126.service'
if os.environ.get(c.KEY)==c.FASTPATH_NAME:UNIT='primus-hmd-okx-f4-fastpath-waiter-20261126.service'
if os.environ.get(c.KEY)==c.MIRROR_NAME:UNIT='primus-hmd-okx-f4-shared-mirror-waiter-20261126.service'
if os.environ.get(c.KEY) in c.CPU_CONTEXTS:UNIT='primus-hmd-okx-f4-cpu-contract-waiter-20261126.service'
if os.environ.get(c.KEY)==c.CLOSEOUT_28_NAME:UNIT='primus-hmd-okx-f4-closeout-waiter-20261128.service'
if os.environ.get(c.KEY)==c.REENTRY_NAME:UNIT='primus-hmd-okx-f4-reentry-waiter-20261201.service'


def read(path,cap=4*1024**2):return finance.read(path,cap)
def now():return int(time.time()*1000)
def sha(raw):return __import__('hashlib').sha256(raw).hexdigest()
def doc(path):return json.loads(read(path))


def bootstrap(pin,action):
    f.digest(pin);f.require(action in ('commission','follow'),'F4DATED_HOST_EXACT_ACTION')
    path=c.context()['root']/c.context()['native_pair'][0]/'source.zip'
    return c.prefix()+'import hashlib,sys;from pathlib import Path;'+\
        f'p=Path({str(path)!r});raw=p.read_bytes();assert len(raw)<=4194304 and hashlib.sha256(raw).hexdigest()=={pin!r};'+\
        'sys.path.insert(0,str(p));from tools.f4_dated_host_20261126 import dispatch;'+f'dispatch({action!r})'


def config_for(qualified,old):
    from tools.okx_overnight import f4_production18_runtime as r,f4_production18_control as ctl
    old_end=a.parent.DEADLINE if os.environ.get(c.KEY)==c.REENTRY_NAME else a.DEADLINE
    f.require(old['finite_token']==a.WORKER_TOKEN and old['first_preparation_epoch']==a.FIRST
        and old['deadline_epoch']==old_end,'F4DATED_HOST_OLD_FINANCIAL_IDENTITY')
    return dict(old,source_zip_sha256=qualified['source_zip_sha256'],source_path=str(r.STAGE/'source.zip'),
        manifest_sha256=a.MANIFEST,deadline_epoch=a.DEADLINE,
        native_profiles=ctl.native_profile_paths(c.context()['root']))


def full_admission(config,db,shared, *, fresh):
    from tools.okx_overnight import f4full_pricing as pricing,f4finish_fit as fit,f4_calendar_forecast as cal
    from tools.okx_overnight import f4_production18_runtime as r,f4window_control as window
    prices=pricing.build(config,policy=a)
    complete=fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],prep=prices['prep_debit'],
        finalization=prices['finalization'],now_ms=now(),authority=a)
    fit.require_fit(complete,authority=a);state=shared.report(now_ms=now());six=lambda v:{k:v[k] for k in cal.CAPS}
    packed=cal.pack(finite=six(prices['finite_price']),modes={k:six(v['transaction']) for k,v in prices['modes'].items()},
        finalization=six(prices['finalization']),now_ms=now(),prep_wall_millis=180000 if fresh else 480000,
        deadline_ms=a.DEADLINE*1000,current_day_charged=state['charged'],split_finite=True,
        caps=a.DAY_CAPS,dated_caps=a.DATED_CAPS,mode_order=cal.MODES,finite_costs=prices['transactions'])
    f.require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION'
        and packed['plan']['steps'][0]['name']=='canary' and packed['plan']['steps'][0]['day']==now()//86400000,
        'F4DATED_HOST_FULL_REMAINDER_FITS_CURRENT_UTC_DAY')
    window.lifetime(prices)
    worker_limit=a.worker_limit(db) if os.environ.get(c.KEY) in c.CPU_CONTEXTS else finance.WORKER_LIMIT
    f.require(all(prices['finite_price'][k]+prices['finalization'][k]+sum(v['transaction'][k]
        for v in prices['modes'].values())<=worker_limit[k] for k in worker_limit),
        'F4DATED_HOST_COMPLETE_INSIDE_UNCHANGED_WORKER_HOLD')
    if fresh:window.ensure_live_window(config,now_ms=now())
    else:exclusive_json(r.ROOT/'pre-renewal-qualified-prices.json',prices)
    exclusive_json(r.ROOT/('fresh-full-admission.json' if fresh else 'before-renewal-full-admission.json'),
                   dict(prices=prices,complete=complete,calendar=packed))
    return prices,complete


def apply_prices(config,prices,complete,db,shared):
    from tools.okx_overnight import f4_production18_control as ctl,f4_production18_runtime as r
    costs=prices['finite_cost'];exclusive_json(r.ROOT/'qualified-costs.json',costs)
    report=r.admitted_report(config,db,shared,manifest_pin=a.MANIFEST)
    limits={mode:ctl.work_limits(report['priced_subset_with_margin'],shared_caps=shared.report(now_ms=now())['caps'],
        split_utc=True,transactions=costs['transactions'],mode=mode) for mode in ('canary','scheduled')}
    value=dict(config,per_cycle_work_limits=limits['canary'],finite_cycle_work_limits=limits,
        ongoing_work_limits={mode:{k:v['transaction'][k] for k in ('cpu_millis','read_bytes','output_bytes','wall_millis')}
            for mode,v in prices['modes'].items()},finish_inclusive_price=complete['inclusive_new_price'],
        finish_prep_debit=prices['prep_debit'],finish_now_mode_prices={mode:{k:v['transaction'][k]
            for k in shared.report(now_ms=now())['caps']} for mode,v in prices['modes'].items()})
    exclusive_json(r.ROOT/'whole-cost-observation-pair700.json',costs)
    exclusive_json(r.ROOT/'whole-fit-before-admission-pair700.json',report)
    exclusive_json(r.ROOT/'finish-qualified-prices.json',prices)
    exclusive_json(r.ROOT/'complete-pipeline-and-mode-fit.json',complete)
    return value


def commission():
    from tools.check_f4_host_runtime_20261125 import check_runtime
    check_runtime() # Current process, before third-party commissioning work.
    from tools.okx_overnight import f4_production18_control as ctl,f4_production18_runtime as r
    from tools.okx_overnight import f4single_chain as chain,f4r_stop,n04_budget as daily
    from tools import f4_dated_renewal_20261126 as renewal
    from tools.okx_overnight.f4_host_profile import enforce
    f.require(a.selected() and os.getuid()==os.geteuid()==1000,'F4DATED_HOST_EXACT_BOBBY_CONTEXT')
    enforce();a.clock(time.time());qualified=ctl.qualified_source();pin=qualified['source_zip_sha256']
    f.require(not (r.ROOT/'STOP.json').exists() and not (r.ROOT/'commission-intent.json').exists(),
        'F4DATED_HOST_ONE_UNUSED_HANDOFF_NO_RETRY')
    with chain.sequence(),r.original_db() as db,daily.DailyLedger(r.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        a.pending(db,now_ms=now());a.install_executable_join(db,shared.db,executable_sha256=pin,now_ms=now())
        from tools.okx_overnight import f4cache_prefreeze
        old=doc(c.CONTROL/f4cache_prefreeze.ROOT_NAME/'production-config.json')
        config=config_for(qualified,old)
        exclusive_json(r.ROOT/'commission-intent.json',dict(financial_token=a.WORKER_TOKEN,
            executable_source_zip_sha256=pin,new_market_starts=0,new_financial_reservations=0))
        started=chain.cpu();chain.limit(60);signal.alarm(180)
        full_admission(config,db,shared,fresh=False)
        signal.alarm(0);pre=chain.cpu()-started
        f.require(pre<=60,'F4DATED_HOST_PRE_GET_FIT_CPU')
        resource.setrlimit(resource.RLIMIT_CPU,(6000,6000))
        if os.environ.get(c.KEY) in c.FASTPATH_CONTEXTS:
            a.settle_preparation(db,now_ms=now())
        else:f.settle(db,binding=a.BINDING,token=a.TOKEN,actual=a.PREP,outcome='PASS',now_ms=now())
        exclusive_json(r.ROOT/'preparation-settlement.json',dict(actual=a.PREP,
            full_failed124_debit_retained=True,basis='FULL_POSTED_PREP_NO_REFUND'))
        chain.limit(100);signal.alarm(300);started=chain.cpu()
        proof=renewal.execute(db,shared,pin)
        signal.alarm(0);f.require(chain.cpu()-started<=100,'F4DATED_HOST_RENEWAL_CPU')
        resource.setrlimit(resource.RLIMIT_CPU,(6000,6000))
        config=dict(config,source_gap_probe_proof=proof)
        chain.limit(60);signal.alarm(180);started=chain.cpu()
        prices,complete=full_admission(config,db,shared,fresh=True)
        config=apply_prices(config,prices,complete,db,shared)
        signal.alarm(0);f.require(pre+chain.cpu()-started<=60,'F4DATED_HOST_BOTH_FITS_TOTAL60CPU')
        resource.setrlimit(resource.RLIMIT_CPU,(6000,6000))
        response=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.HOST_TOKEN,)).fetchone()
        f.require(response[0]==20,'F4DATED_HOST_EXACT_UNUSED20GET')
        f.settle(db,binding=a.BINDING,token=a.HOST_TOKEN,actual=dict(a.HOST_PREP,requests=20,response_bytes=response[1]),
            outcome='PASS',now_ms=now())
        r.prepare_shared(config);exclusive_bytes(r.STAGE/'source.zip',read(ctl.NATIVE/'source.zip'))
        exclusive_json(r.ROOT/'production-config.json',config)
        exclusive_json(r.ROOT/'market-admission.json',dict(status='SAME_UNUSED_ORIGINAL_FINANCIAL_WORKER',
            token=a.WORKER_TOKEN,financial_source_zip_sha256=a.parent.terms.ORIGINAL_ZIP,
            executable_source_zip_sha256=pin,budget=(a.worker_limit(db)
                if os.environ.get(c.KEY) in c.CPU_CONTEXTS else finance.WORKER_LIMIT)))
        r.run_cycle('canary')
    receipt=doc(r.STAGE/'canary/host-cycle-result.json')
    f.require(receipt['same_finite_worker_pending'] is True,'F4DATED_HOST_REAL_CANARY_REQUIRED')
    exclusive_json(r.ROOT/'slot-held-canary-completion.json',dict(
        status='ACTUAL_CANARY_EXIT0_SAME_SLOT_NOT_SECOND_MARKET_START',
        receipt_sha256=sha(read(r.STAGE/'canary/host-cycle-result.json'))))
    print(json.dumps(dict(status='ACTUAL_DATED_CANARY_COMPLETE_NOT_FULL_COMMISSIONING')))


def launch_follow(pin):
    from tools.okx_overnight import f4_production18_runtime as r
    f.require(doc(r.ROOT/'slot-held-canary-completion.json')['status']==
        'ACTUAL_CANARY_EXIT0_SAME_SLOT_NOT_SECOND_MARKET_START','F4DATED_HOST_NO_WAITER_BEFORE_REAL_CANARY')
    argv=['sudo','-n','systemd-run','--unit='+UNIT.removesuffix('.service'),'--property=User=bobby',
        '--property=WorkingDirectory='+str(REPO),'--property=Slice=primus-build.slice','--property=CPUQuota=25%',
        '--property=MemoryMax=536870912','--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=Restart=no','--property=RuntimeMaxSec='+str(int(a.DEADLINE-time.time())),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1',
        PYTHON,'-I','-B','-c',bootstrap(pin,'follow')]
    exclusive_json(r.ROOT/'follow-launch-intent.json',dict(argv=argv,provider_requests=0,
        no_idle_build_slot=True,deadline_epoch=a.DEADLINE))
    subprocess.run(argv,check=True,timeout=20)


def dispatch(action):
    f.require(a.selected() and action in ('commission','follow'),'F4DATED_HOST_EXPLICIT_DISPATCH')
    if action=='commission':return commission()
    from tools.okx_overnight import f4now_waiter as waiter
    f.require(os.environ.get('INVOCATION_ID') and waiter.UNIT==UNIT,'F4DATED_HOST_ACTUAL_WAITER_UNIT')
    waiter.main()


if __name__=='__main__':
    import sys
    if len(sys.argv)==2:dispatch(sys.argv[1])
    else:raise ValueError('F4DATED_HOST_EXACT_ACTION')
