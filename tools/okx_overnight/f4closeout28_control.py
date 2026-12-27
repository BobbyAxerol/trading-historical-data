"""Bounded F4 closeout admission and reconciliation of existing receipts."""
import fcntl
import json
import math
import os
import resource
import signal
import stat
import time
from contextlib import closing

from tools.okx_overnight import f4closeout28 as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4dated_control as io
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

MODULE='tools/okx_overnight/f4closeout28_control.py'
CORRECTION=c.CONTROL/a.parent.ROOT_NAME/'correction'
CONTROLLER=CORRECTION.parent/'correction-controller'
FINITE_RESULT='135da7b76472dc1fa8e168a59294f730bba58257d16fa788c2a98d83f69c4d63'
OLD_ZIP='1c8cb3eb734826eb958caa1d834c52e51b83d864a526d55834a47b2e232568ed'


def doc(path):
    return json.loads(io.read(path))


def retained_wait(*,base,primary,corrected,queued,stopped):
    f.require(all(type(v) is int and v>=0 for v in (base,primary,corrected))
        and all(type(v) in (int,float) and math.isfinite(v) for v in (queued,stopped))
        and stopped>=queued,'F4C28_EXACT_HISTORICAL_WAIT_INPUTS')
    missing=math.ceil(stopped-queued)
    return dict(base=base,primary=primary,corrected=corrected,missing=missing,
        seconds=base+primary+corrected+missing)


def retained():
    stop=io.read(CONTROLLER/'STOP.json')
    f.require(io.sha(stop)==a.STOP_PIN,'F4C28_IMMUTABLE_PREDECESSOR_STOP')
    terminal=dict(row.split('=',1) for row in io.call(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-metadata-correction-native-b-matching-20261127.service',
        '--property=MainPID,ExecMainStatus,NRestarts']).decode().splitlines())
    f.require(terminal==dict(MainPID='0',ExecMainStatus='1',NRestarts='0'),'F4C28_OLD_CONTROLLER_TERMINAL')
    queued=doc(CONTROLLER/'ongoing-queue-intent.json')
    f.require(not (CONTROLLER/'ongoing-entry.json').exists()
        and not (CONTROLLER/'ongoing-queue-result.json').exists()
        and not (CORRECTION/'action-ongoing-intent.json').exists()
        and not (CORRECTION/'action-create-intent.json').exists()
        and not (CORRECTION/'commission-intent.json').exists(),'F4C28_NO_PREDECESSOR_GO_OR_MARKET')
    sum_wait=lambda root:sum(doc(p)['wait_seconds_upper'] for p in root.glob('*-wait-debit.json'))
    wait=retained_wait(base=a.parent.RETAINED_WAIT,primary=sum_wait(CORRECTION.parent/'primary-controller'),
        corrected=sum_wait(CONTROLLER),queued=queued['epoch'],stopped=json.loads(stop)['epoch'])
    f.require(wait==dict(base=14453,primary=23,corrected=1958,missing=1567,seconds=a.RETAINED_WAIT),
        'F4C28_ALL18001_WAIT_RETAINED')
    matching=CORRECTION/'full-density-clock-corrected/finite'
    f.require(io.sha(io.read(matching/'result.json'))==FINITE_RESULT,'F4C28_EXACT_RETAINED_FINITE')
    for folder in (CORRECTION/'native-142-2g',CORRECTION/'native-143-1g',matching):
        prior=doc(folder/'inspect.json')
        actual=json.loads(io.call(['sudo','-n','docker','inspect',prior['Id']]))[0]
        s=actual['State']
        f.require(actual['Id']==prior['Id'] and s['Status']=='exited' and s['Pid']==s['ExitCode']==0
            and not s['OOMKilled'] and actual['RestartCount']==0,'F4C28_ALL_THREE_ACTUAL_EXITS')
    plan=a.whole_plan()
    posts=[doc(p)['upper'] for p in CORRECTION.glob('action-*-intent.json')]
    f.require(len(posts)==5 and sum(v['cpu_millis'] for v in posts)==1380000,'F4C28_ALL_CORRECTION_POSTED')
    old_freeze=60000
    limits=(dict(cpu_millis=old_freeze,read_bytes=128*1024**2,output_bytes=16*1024**2),
        dict(cpu_millis=1000000,read_bytes=8*f.GIB,output_bytes=256*1024**2))
    combined={k:plan[k]+sum(v[k] for v in (*posts,*limits)) for k in limits[0]}
    f.require(combined['cpu_millis']==plan['total_cpu_millis']
        and all(v<=a.PREP[k] for k,v in combined.items()),'F4C28_RETAINED_AND_NEW_FULL_POSTED_FIT')
    return dict(stop_sha256=a.STOP_PIN,terminal=terminal,wait=wait,
        prior_financial_sha256=a.OLD_AUTHORITY,matching_sha256=FINITE_RESULT,
        combined_prep_upper=combined,three_actual_offline_starts=3)


def forecast(*,now_ms,shared,worker_limit,policy=a,host_renewal=False):
    """Use actual predecessor native measurements only as a clock forecast."""
    from tools.okx_overnight import f4_production18_costs as old, f4_production18_bounds as bounds
    from tools.okx_overnight import f4finish_pricing as pricing, f4_calendar_forecast as cal
    from tools.okx_overnight import f4_transaction_costs as tx, f4window_control as window
    from tools.okx_overnight.f4r_authority import OLD_MANIFEST

    paths={profile:str(CORRECTION/folder) for profile,folder in
        (('finite','native-142-2g'),('ongoing','native-143-1g'))}
    records,pin,_=old._native(old.Proofs(),dict(native_profiles=paths,source_zip_sha256=OLD_ZIP))
    density,shadow=old._old(old.Proofs(),OLD_MANIFEST)
    pins=dict(source_sha256=OLD_ZIP,manifest_sha256=policy.MANIFEST,old_density_sha256=old.OLD_RESULT,
        old_shadow_sha256=old.SHADOW_RECONCILIATION,maximum_venue_sha256=pin,
        matching_full_density_sha256=FINITE_RESULT)
    terms=old._priced(records,pin,pins,density,shadow)
    terms.update(bounds.qualified_terms({'2g':records[0]['result'],'1g':records[1]['result']}))
    terms['controller_kernel_backoff']=old._known(cpu=50000,read=80*1024**2,output=16*1024**2,
        requests=1350,response=2*(64*(2*1024**2+1)+611*(128*1024+1)),wall=2400000,
        temp=16*1024**2,pin=pin)
    bound=dict(cpu_millis=240000,read_bytes=6*f.GIB,wall_millis=240000)
    terms['old_six_family_metadata']=old._known(cpu=4*bound['cpu_millis'],
        read=4*bound['read_bytes'],wall=4*bound['wall_millis'],pin=FINITE_RESULT)
    transactions=tx.build(terms=terms,pins=pins,watermark=True)
    modes=pricing.mode_prices(records,pin,density,old_scan_bound=bound,context_name=c.CLOSEOUT_28_NAME)
    final=pricing.price(dict(cpu_millis=120000,read_bytes=f.GIB,output_bytes=64*1024**2,
        wall_millis=600000,temp_peak_bytes=128*1024**2))
    finite=transactions['full_price']
    total={k:finite[k]+final[k]+sum(v['transaction'][k] for v in modes.values()) for k in worker_limit}
    f.require(all(finite[k]<=v for k,v in policy.FINITE_COMPONENT.items())
        and all(total[k]<=v for k,v in worker_limit.items()),'F4C28_FORECAST_EXACT_ORIGINAL_WORKER_FIT')
    six=lambda v:{k:v[k] for k in cal.CAPS}
    charged=dict(shared['charged'])
    if host_renewal:
        host_reserve=dict(cpu_millis=100000,read_bytes=64*1024**2,output_bytes=32*1024**2,
            wall_millis=300000,requests=20,response_bytes=16*1024**2)
        charged={k:charged[k]+host_reserve[k] for k in cal.CAPS}
    packed=cal.pack(finite=six(finite),modes={k:six(v['transaction']) for k,v in modes.items()},
        finalization=six(final),now_ms=now_ms,
        prep_wall_millis=policy.PREP_END*1000-now_ms+480000,
        deadline_ms=policy.DEADLINE*1000,current_day_charged=charged,split_finite=True,
        caps=policy.DAY_CAPS,dated_caps=policy.DATED_CAPS,mode_order=cal.MODES,finite_costs=transactions)
    f.require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION'
        and packed['plan']['steps'][0]['day']==now_ms//86400000,'F4C28_WHOLE_CALENDAR_BEFORE_FIRST_INTENT')
    return dict(calendar=packed,finite_cpu_millis=finite['cpu_millis'],worker_total=total,
        provisional_lifetime=window.lifetime(dict(finite_price=finite,transactions=transactions)),
        price_basis='PREDECESSOR_NATIVE_AND_MINIMUM_OLD_WALL_FORECAST_ONLY')


def locked_transition():
    from tools.okx_overnight import f4_daily_audit as audit
    from tools.okx_overnight import f_finish_activation as activation
    manifest=activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'
    with open(audit.MANIFEST_LOCK,'rb',opener=lambda path,flags:os.open(path,flags|os.O_NOFOLLOW)) as lock:
        f.require(stat.S_ISREG(os.fstat(lock.fileno()).st_mode),'F4C28_ORIGINAL_REGULAR_MANIFEST_LOCK')
        fcntl.flock(lock.fileno(),fcntl.LOCK_SH|fcntl.LOCK_NB)
        current=io.read(manifest)
        previous=io.read(CORRECTION/'read-manifest.json')
        evidence=io.read(__import__('pathlib').Path(audit.AUDIT_PATH))
        return previous,current,evidence,a.reconciliation(previous,current,evidence,now_ms=int(time.time()*1000))


def begin(*,policy=a,retained_check=retained,transition=locked_transition,module=MODULE):
    from tools import f4_cpu_chain_20261126 as chain
    from tools.okx_overnight import f4commission_control as ctl, f4r_stop, n04_budget as day
    from tools.okx_overnight import f4full_measure as density, f4rewindow_control as actions
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB)
    resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(120)
    chain.authenticated();policy.clock(time.time(),initial=True)
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4C28_FRESH_ROOT_ORIGINAL_STAGE_UNUSED')
    card=io.read(repo/policy.DOC);source=io.read(repo/module)
    head=io.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(io.sha(card)==policy.PROPOSAL and io.call(['git','show',policy.CARD_COMMIT+':'+policy.DOC])==card
        and io.call(['git','show',head+':'+module])==source,'F4C28_COMMITTED_CARD_AND_SOURCE')
    facts=retained_check()
    f.require(not io.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4C28_NO_LIVE_OTHER_F4')
    host=ctl.activation.host();health=policy.health();names=density.preflight_names()
    previous,current,evidence,handoff=transition()
    with closing(ctl.original_db()) as db,day.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        state=shared.report(now_ms=ctl.now())
        a.parent.retained_preparation(db,now_ms=ctl.now(),for_successor_evidence=policy is not a)
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None
            and state['historical_stop_acknowledged'],'F4C28_RETAINED_SHARED_STOP_AND_ZERO_PENDING')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        before=[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')]
        calendar=forecast(now_ms=ctl.now(),shared=state,worker_limit=policy.worker_limit(db),
            policy=policy,host_renewal=policy is not a)
        f.require(transition()[1]==current,'F4C28_PIN_STABLE_BEFORE_FIRST_INTENT')
        policy.clock(time.time(),initial=True)
        root.mkdir(mode=0o700)
        new=dict(retained=facts,calendar=calendar,host=host,health=health,manifest=handoff,
            new_holds=0,new_market_starts=0,provider_requests=0)
        exclusive_json(root/'activation-intent.json',new)
        receipt=policy.register(db,shared.db,source_commit=head,source_sha256=io.sha(source),
            retained_sha256=io.sha(f.encoded(new)),now_ms=ctl.now())
        policy.pending(db,now_ms=ctl.now())
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            and before==[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4C28_APPEND_ONLY_NO_CHANGED_RESERVATION')
        exclusive_bytes(root/'approved-card.md',card)
        for name,raw in (('previous-read-manifest.json',previous),('read-manifest.json',current),('source-audit.json',evidence)):
            exclusive_bytes(root/name,raw)
        exclusive_json(root/'read-handoff.json',handoff)
        exclusive_json(root/'authority.json',receipt)
        exclusive_json(root/'action-plan.json',policy.plan())
        exclusive_json(root/'whole-posted-plan.json',policy.whole_plan())
        exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'memory-wait-first.json',dict(epoch=time.time()))
        actions.bootstrap_contract(root)
        exclusive_json(root/'activation-result.json',dict(status='CLOSEOUT_ADMITTED_SAME_PREP_NO_MARKET',
            authority_sha256=receipt['sha256'],new_holds=0,old_rows_unchanged=True))
    signal.alarm(0)
    print(json.dumps(dict(status='CLOSEOUT_ADMITTED_SAME_PREP_NO_MARKET',root=str(root))),flush=True)
