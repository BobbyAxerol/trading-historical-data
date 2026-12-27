"""One stage9 PREP; no replay, clock reset, offline N04 Work or free cost."""
import hashlib
import json
import os
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4commission_authority as a
from tools.okx_overnight import f_finish_activation as activation, f_finish_budget as finite
from tools.okx_overnight import f4r_context as c, f4r_stop, n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

if os.environ.get(c.KEY) in c.SUCCESSOR_CONTEXTS:a=c.authority_module(os.environ[c.KEY])

ROOT=activation.RUN/a.ROOT_NAME
OLD=activation.RUN/'f4-source-gap-recovery-20261120-v1'
SHARED=activation.RUN/'f4-shared'
REFUSAL='9aaa6deeb8b83bbac6fb682f17db653956f6aa69566ba159f2c5d29b5902b4a8'
def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=131072):return activation.read(path,cap)
def doc(path):return json.loads(read(path))
def now():return int(time.time()*1000)
def original_db():
    db=sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,
        isolation_level=None,timeout=0)
    db.execute('PRAGMA synchronous=FULL');return db


def whole(before):
    original=doc(activation.RUN/'f4-production-completion-20261118-v1/authority.json')
    return {k:original['whole_amended_before'][k]+before['charged'][k]
        -original['original_ledger_before']['charged'][k] for k in a.NEW}


def check_headrooms(before,used):
    finite.require(before['pending']==0 and before['stop_reason'] is None
        and before['charged']==a.RETAINED and before['per_stage']['F4']==a.RETAINED_STAGE
        and used==a.RETAINED_WHOLE and before['new_worker_starts']['F4']==8,
        'F4COMMISSION_ALL_OLD_COSTS_AND_EIGHT_STARTS_RETAINED')
    for baseline,caps in ((before['charged'],a.FINITE_CAPS),
            (before['per_stage']['F4'],dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))),
            (used,a.WHOLE_CAPS)):
        finite.require(all(baseline[k]+a.NEW[k]<=v for k,v in caps.items()),
            'F4COMMISSION_FULL_NEW_INCLUSIVE_MAX_FITS_ALL_ORIGINAL_LEDGERS')


def forecast(shared):
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    raw=read(activation.RUN/a.parent.ROOT_NAME/'remaining-pipeline-price.json')
    finite.require(sha(raw)==a.PRICE,'F4COMMISSION_EXACT_QUALIFIED_OLD_PRICE_NOT_NEW_QUALIFICATION')
    prices=json.loads(raw)
    prices['prep_debit']=dict(a.PREP)
    return calendar_fit(prices,now_ms=now(),charged=shared['charged'],
        prep_wall_millis=max(0,a.PREP_END*1000-now()),policy=a)


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_preflight as gate,f4fit_failure,f4now_day
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60))
    finite.require(os.getuid()==os.geteuid()==1000 and c.context()['name']==c.COMMISSION_NAME
        and os.environ.get('PRIMUS_HMD_F4_COMMISSIONING_APPROVED')=='approved',
        'F4COMMISSION_OWNER_APPROVED_NEW_STAGE9_ONLY')
    finite.require(a.FIRST<=time.time()<a.PREP_END-180
        and not c.context()['stage'].exists(),'F4COMMISSION_ORIGINAL_CLOCK_STAGE9_ABSENT')
    finite.require(ROOT.is_dir() and {p.name for p in ROOT.iterdir()}=={'admission-refusal.json'}
        and sha(read(ROOT/'admission-refusal.json'))==REFUSAL,
        'F4COMMISSION_RETAIN_EXACT_ORIGINAL_REFUSAL_APPEND_ONLY')
    previous=gate.inspect(repo=activation.REPO,control=c.CONTROL,
        storage=activation.PHYSICAL/'storage',now_ms=now())
    finite.require(previous['status']=='STOP_RETAINED' and previous['old_worker_starts']==8,
        'F4COMMISSION_PREVIOUS_STOP_NOT_RELABELLED_PASS')
    card=read(activation.REPO/a.DOC);amend=read(activation.REPO/a.AMEND_DOC)
    finite.require(sha(card)==a.PROPOSAL and sha(amend)==a.AMEND_SHA,
        'F4COMMISSION_BOTH_EXACT_OWNER_APPROVED_CARDS')
    for commit,name,raw in ((a.CARD_COMMIT,a.DOC,card),(a.AMEND_COMMIT,a.AMEND_DOC,amend)):
        finite.require(subprocess.check_output(['git','show',commit+':'+name],timeout=15)==raw,
            'F4COMMISSION_APPROVAL_CARDS_COMMITTED_UNCHANGED')
    name='tools/okx_overnight/f4commission_control.py';source=read(activation.REPO/name)
    finite.require(subprocess.check_output(['git','show','HEAD:'+name],timeout=15)==source,
        'F4COMMISSION_ACTIVATION_SOURCE_COMMITTED')
    host=activation.host();health=a.health()
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',f4fit_failure.CID],timeout=15))[0]
    old_terminal=f4fit_failure.terminal(actual)
    units={u:f4fit_failure.show(u) for u in (f4fit_failure.UNIT,f4fit_failure.HOST_UNIT)}
    with original_db() as db,daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        check_headrooms(before,whole(before));a.predecessor(db)
        prior=shared.report(now_ms=now())
        finite.require(prior['pending_reservations']==0 and prior['stop_reason'] is None
            and prior['historical_stop_acknowledged'],'F4COMMISSION_SHARED_QUIESCENT_KEEP_STOP_ACK')
        from tools.okx_overnight.f4commission_network import retained_links
        retained_links(list(shared.db.execute('SELECT * FROM f4_finite_links ORDER BY token')),
            require_renewal=False)
        packed=forecast(prior)
        exclusive_json(ROOT/'activation-intent.json',dict(profile=profile,host=host,health=health,
            old_terminal=old_terminal,old_units=units,finite_before=before,shared_before=prior,
            whole_before=whole(before),forecast=packed,planning_start_epoch=a.FIRST,
            authority_correction_owner=a.AMEND_OWNER,source_sha256=sha(source),provider_requests=0,
            market_started=False,original_refusal_sha256=REFUSAL))
        exclusive_bytes(ROOT/'approved-card.md',card)
        exclusive_bytes(ROOT/'approved-authority-correction.md',amend)
        receipt=a.install(db,proposal_raw=card,amendment_raw=amend,source_sha256=sha(source),now_ms=now())
        exclusive_json(ROOT/'authority.json',receipt)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=sha(source),budget=a.PREP,now_ms=now(),temp_peak_bytes=4*finite.GIB)
        f4now_day.install(shared.db,receipt)
        after=shared.report(now_ms=now())
        finite.require(after['charged']==prior['charged'] and after['pending_reservations']==0
            and after['growth_highwater_bytes']==prior['growth_highwater_bytes'],
            'F4COMMISSION_OFFLINE_PREP_NOT_FABRICATED_SHARED_WORK')
        exclusive_json(ROOT/'activation-result.json',dict(status='STAGE9_PREP_RESERVED_NO_MARKET',
            finite=finite.status(db,binding=a.BINDING,now_ms=now()),shared=after,
            old_stage8_failed_retained=True,full_prep_obligation_posted_once=True))
    print(json.dumps(dict(status='STAGE9_PREP_RESERVED_NO_MARKET',root=str(ROOT))))


def reserve_renewal_shared_work(shared):
    limits=daily.costs(cpu_millis=100000,read_bytes=64*1024**2,
        output_bytes=32*1024**2,wall_millis=300000)
    cycle=(sha(a.TOKEN.encode()) if os.environ.get(c.KEY) in c.SUCCESSOR_CONTEXTS else sha(b'F4-COMMISSION-RENEWAL-20261122'))
    start=now();lease=shared.reserve(kind='work',cycle=cycle,
        item=sha(b'ONE-20-GET-RENEWAL-ACTUAL-WORK-NOT-OFFLINE-PREP'),limits=limits,now_ms=start)
    exclusive_json(ROOT/'renewal-shared-work.json',dict(lease=lease,started_ms=start))


def settle_shared_preparation(shared):
    value=doc(ROOT/'renewal-shared-work.json');lease=value['lease']
    row=shared.db.execute('SELECT state,reserved FROM reservations WHERE id=?',(lease['token'],)).fetchone()
    finite.require(row is not None and row['state']=='PENDING' and json.loads(row['reserved'])==lease['limits'],
        'F4COMMISSION_RENEWAL_WORK_SETTLE_ONCE')
    actual=dict(lease['limits'],wall_millis=now()-value['started_ms'])
    state=shared.report(now_ms=now())
    result=shared.settle(lease['token'],actual=actual,growth_bytes=state['growth_highwater_bytes'],now_ms=now())
    exclusive_json(ROOT/'renewal-shared-settlement.json',dict(result=result,actual=actual,
        offline_prep_excluded=True,network_separately_charged=True))


def actual_prep(db):
    if os.environ.get(c.KEY) in (c.PRODUCER_NAME,*c.REWINDOW_CONTEXTS):
        return {k:sum(v[k] for _,v in a.prep_holds(db)) for k in a.PREP}
    row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
    finite.require(row is not None,'F4COMMISSION_ORIGINAL_PREP_PRESENT')
    return dict(a.PREP,requests=row[0],response_bytes=row[1])


def failed_preparation():
    """Only after genuine terminal observations; never settle a live writer."""
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=finite.GIB);resource.setrlimit(resource.RLIMIT_CPU,(55,60))
    finite.require(os.getuid()==os.geteuid()==1000 and c.context()['name'] in c.COMMISSION_CONTEXTS
        and not (ROOT/'failed-preparation-closeout.json').exists()
        and not (c.context()['stage']/'canary').exists(),'F4COMMISSION_PRE_MARKET_FAILURE_ONLY_ONCE')
    terminals=[]
    create_pattern=('precreate*/create.json' if c.context()['name'] in c.CLOCK_CONTEXTS
        else 'precreate/create.json')
    for pattern,filename in (('native-*-*g/launch.json','container_id'),
            ('full-density-*/*/created.json','container_id'),(create_pattern,'container_id')):
        for path in ROOT.glob(pattern):
            cid=doc(path)[filename]
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
            finite.require(actual['Id']==cid and not actual['State']['Running']
                and actual['State']['Pid']==0 and actual['RestartCount']==0,
                'F4COMMISSION_NO_LIVE_WRITER_SETTLEMENT')
            terminals.append(dict(cid=cid,status=actual['State']['Status'],
                exit_code=actual['State']['ExitCode'],oom=actual['State']['OOMKilled']))
    with original_db() as db,daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        a.authority(db)
        finite.require(not db.execute('SELECT 1 FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone(),
            'F4COMMISSION_STAGE9_MARKET_NOT_STARTED')
        state=shared.report(now_ms=now())
        if (ROOT/'renewal-shared-work.json').exists() and not (ROOT/'renewal-shared-settlement.json').exists():
            lease=doc(ROOT/'renewal-shared-work.json')['lease']
            pending=shared.db.execute("SELECT id FROM reservations WHERE state='PENDING'").fetchall()
            finite.require(len(pending)==1 and pending[0]['id']==lease['token'],
                'F4COMMISSION_ONLY_KNOWN_RENEWAL_WORK_PENDING_NO_NETWORK_LEASE')
            settle_shared_preparation(shared)
        else:finite.require(state['pending_reservations']==0,'F4COMMISSION_NO_UNKNOWN_SHARED_PENDING')
        actual=actual_prep(db)
        finite.settle(db,binding=a.BINDING,token=a.TOKEN,actual=actual,outcome='FAILED',
            fault='COMMISSIONING_PREPARATION_FAILED_RETAINED',now_ms=now(),temp_peak_bytes=4*finite.GIB)
        exclusive_json(ROOT/'failed-preparation-closeout.json',dict(status='STOP_RETAINED_NO_MARKET_RETRY',
            full_prep_debit=actual,terminals=terminals,finite=finite.status(db,binding=a.BINDING,now_ms=now()),
            shared=shared.report(now_ms=now()),stage8_failed_retained=True,old_costs_reset=False))


if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif sys.argv[1:]==['failed-preparation']:failed_preparation()
    else:finite.require(False,'F4COMMISSION_EXACT_APPROVED_OPERATION_ONLY')
