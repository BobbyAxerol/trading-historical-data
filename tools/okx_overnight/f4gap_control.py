"""One approved source-gap PREP and one durable native probe, not commissioning.

Freeze this source and a separate config before activation. Uses the original
financial DBs, exact old terminal receipts and existing N04 wire/normalizers.
There is no retry, canonical writer, installer or timer entry point here.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4gap_authority as a, f4gap_probe as p
from tools.okx_overnight import f_finish_activation as activation, f_finish_budget as finite
from tools.okx_overnight import n04_budget as daily, f4r_stop
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission
from tools.okx_overnight.f4full_manifest import compare
from tools.okx_overnight.n02_bundle import closure,pack

ROOT=activation.RUN/a.ROOT_NAME
OLD=activation.RUN/'f4-pin-contract-final-20261120-v1'
SHARED=activation.RUN/'f4-shared'
CONFIG=activation.REPO/'configs/okx_f4_source_gap_probe_20261121.json'
PYTHON=Path('/home/bobby/pool_alpha/.venv-hmd-reader/bin/python')
MIB=1024**2
ROOTS=('tools/okx_overnight/f4gap_control.py','tests/test_okx_f4gap.py')


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=6*MIB):return activation.read(Path(path),cap)
def doc(path):return json.loads(read(path))
def now():return int(time.time()*1000)
def git(*args):return subprocess.check_output(['git',*args],cwd=activation.REPO,timeout=20)


def source():return pack(closure(activation.REPO,ROOTS,expanded_cap=6*MIB),expanded_cap=6*MIB)


def candidate_config():
    body,pins=source()
    scope=doc(OLD/'production-config.json')['scope_sha256']
    from tools.okx_overnight.f_finish_f4_meter import binding,policy
    assert binding(a.BINDING,scope)==f4r_stop.SHARED_BINDING
    assert policy(scope)==f4r_stop.SHARED_POLICY
    return dict(schema='HMD_F4_SOURCE_GAP_FROZEN_PROBE_CONFIG_V1',
        source_commit=git('rev-parse','HEAD').decode().strip(),source_sha256=pins,
        source_zip_sha256=sha(body),proposal_sha256=a.PROPOSAL,amendment_sha256=a.AMENDMENT_SHA,
        manifest_sha256=a.MANIFEST,scope_sha256=scope,probe_plan=p.plan(now()))


def config():
    raw=read(CONFIG);value=json.loads(raw)
    assert git('show','HEAD:configs/'+CONFIG.name)==raw
    assert set(value)=={'schema','source_commit','source_sha256','source_zip_sha256',
        'proposal_sha256','amendment_sha256','manifest_sha256','scope_sha256','probe_plan'}
    assert value['schema']=='HMD_F4_SOURCE_GAP_FROZEN_PROBE_CONFIG_V1'
    assert (value['proposal_sha256'],value['amendment_sha256'],value['manifest_sha256'])==(
        a.PROPOSAL,a.AMENDMENT_SHA,a.MANIFEST)
    p.validate_plan(value['probe_plan']);assert len(value['source_sha256'])<=1024
    body,pins=source();assert pins==value['source_sha256'] and sha(body)==value['source_zip_sha256']
    for name,pin in pins.items():
        assert sha(git('show',value['source_commit']+':'+name))==pin
        assert sha(git('show','HEAD:'+name))==pin
    return value,raw,body


def common():
    assert os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
    assert os.environ.get('PRIMUS_HMD_F4_SOURCE_GAP_APPROVED')=='approved'
    assert a.FIRST<=time.time()<a.PREP_END-180
    assert sha(read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST
    from tools.okx_overnight.f_finish_f2m_monitor import snapshot
    health=snapshot(activation.RUNTIME/'state/monitoring/discord_monitor.json')
    assert health['healthy'], 'F4GAP_CURRENT_MONITOR_NOT_HEALTHY'
    return health


def quiescent():
    units={}
    for name in ('primus-hmd-okx-f4-full-waiter-20261119.service',
            'primus-hmd-okx-f4-full-canary-1-20261119.service'):
        raw=subprocess.check_output(['sudo','-n','systemctl','show',name,
            '-pMainPID','-pActiveState','-pNRestarts','-pResult'],timeout=15)
        value=dict(v.split('=',1) for v in raw.decode().splitlines())
        assert value['MainPID']=='0' and value['ActiveState']=='failed'
        assert value['NRestarts']=='0' and value['Result']=='exit-code';units[name]=value
    closeout=read(OLD/'failed-canary-closeout.json');assert sha(closeout)==a.PREDECESSOR_CLOSEOUT
    receipt=json.loads(closeout)
    assert receipt['status']=='FAILED_CANARY_FULL_CONSERVATIVE_DEBITS_RETAINED_NO_RETRY'
    cid=receipt['proof_sha256']
    intent=doc(OLD/'failed-canary-closeout-intent.json')
    assert sha(read(OLD/'failed-canary-closeout-intent.json'))==cid
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',intent['container_id']],timeout=15))[0]
    state=actual['State']
    assert actual['Id']==intent['container_id'] and state['Status']=='exited' and state['ExitCode']==1
    assert state['Pid']==0 and not state['Running'] and not state['OOMKilled'] and actual['RestartCount']==0
    assert not subprocess.check_output(['sudo','-n','docker','ps','--filter',
        'name=primus-hmd-okx-f4','--format','{{.ID}}'],timeout=15).strip()
    assert not Path('/etc/primus-hmd-volume/okx-f4-v1').exists()
    return dict(units=units,container_id=actual['Id'],state=state,restarts=0,
        predecessor_closeout_sha256=a.PREDECESSOR_CLOSEOUT)


def original_db():
    db=sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',
        uri=True,timeout=0,isolation_level=None)
    db.execute('PRAGMA synchronous=FULL');return db


def remaining_fit(state):
    prior=doc(activation.RUN/'f4-production-completion-20261118-v1/authority.json')
    whole={k:prior['whole_amended_before'][k]+state['charged'][k]
        -prior['original_ledger_before']['charged'][k] for k in a.WHOLE_CAPS}
    assert all(whole[k]+a.NEW[k]<=a.WHOLE_CAPS[k] for k in whole)
    assert all(state['charged'][k]+a.NEW[k]<=a.FINITE_CAPS[k] for k in a.NEW)
    assert all(state['per_stage']['F4'][k]+a.NEW[k]<=v for k,v in
        zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))
    return whole


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(150)
    health=common();cfg,cfg_raw,bundle=config();assert not ROOT.exists()
    cards=[]
    for name,commit,pin in ((a.DOC,a.CARD_COMMIT,a.PROPOSAL),
            (a.AMENDMENT,a.AMENDMENT_COMMIT,a.AMENDMENT_SHA)):
        raw=read(activation.REPO/name);assert sha(raw)==pin and git('show',commit+':'+name)==raw
        cards.append(raw)
    host=activation.host();host_admission(bulk=activation.PHYSICAL,local=Path('/'),headroom=False)
    proof=quiescent()
    old_manifest=read(OLD/'read-manifest.json')
    manifest=read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    bridge=compare(old_manifest,manifest,old_pin=a.OLD_MANIFEST,new_pin=a.MANIFEST)
    audit=read(activation.RUNTIME/'state/audits/binance_daily_matrix_phase_e.json')
    assert sha(audit)==json.loads(manifest)['datasets'][5]['audit_sha256']
    with original_db() as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        assert before['pending']==0 and before['stop_reason'] is None
        a.closed_old(db);whole=remaining_fit(before)
        with sqlite3.connect((SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as ro:
            assert ro.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==0
        ROOT.mkdir(mode=0o700)
        for name,raw in [('approved-card.md',cards[0]),('approved-amendment.md',cards[1]),
                ('read-manifest.json',manifest),('previous-read-manifest.json',old_manifest),
                ('probe-source.zip',bundle),('probe-config.json',cfg_raw)]:exclusive_bytes(ROOT/name,raw)
        exclusive_json(ROOT/'predecessor-proof.json',proof)
        exclusive_json(ROOT/'manifest-bridge.json',bridge)
        exclusive_json(ROOT/'activation-intent.json',dict(actual_profile=profile,host=host,
            health=health,finite_before=before,whole_before=whole,source_commit=cfg['source_commit'],
            scope_sha256=cfg['scope_sha256'],source_zip_sha256=cfg['source_zip_sha256'],
            planning_debit_included_in_prep=True,provider_requests=0,worker_admitted=False))
        receipt=a.install(db,proposal_raw=cards[0],amendment_raw=cards[1],
            source_sha256=cfg['source_zip_sha256'],predecessor_proof_sha256=sha(read(ROOT/'predecessor-proof.json')),
            manifest_bridge_sha256=sha(read(ROOT/'manifest-bridge.json')),now_ms=now())
        exclusive_json(ROOT/'authority.json',receipt)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=cfg['source_zip_sha256'],budget=a.PREP,now_ms=now(),temp_peak_bytes=4*finite.GIB)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='F4_SOURCE_GAP_PREP_RESERVED_NO_MARKET_START',root=str(ROOT),provider_requests=0)))


def run_probe():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce(memory_bytes=finite.GIB)
    resource.setrlimit(resource.RLIMIT_CPU,(285,300))
    health=common();cfg,raw,_=config();assert read(ROOT/'probe-config.json')==raw
    assert now()-cfg['probe_plan']['frozen_ms']<30*60000,'F4GAP_PROBE_FROZEN_CLOCK_TOO_OLD'
    assert not (ROOT/'probe-intent.json').exists()
    folder=ROOT/'probe';folder.mkdir(mode=0o700);wire_root=folder/'wire';wire_root.mkdir(mode=0o700)
    started=time.monotonic();wall_end=min(time.time()+840,a.PREP_END-60)
    def alarm(*_):raise TimeoutError('F4GAP_PROBE_FIXED_WALL_STOP_NO_RETRY')
    signal.signal(signal.SIGALRM,alarm);signal.alarm(max(1,math.floor(wall_end-time.time())))
    cg=Path('/sys/fs/cgroup'+profile['cgroup'])
    def growth():
        baseline=doc(SHARED/'baseline.json')['allocation_bytes']
        # Original cumulative high-water is retained; this private bounded
        # output is added conservatively, without rescanning the whole market.
        with sqlite3.connect((SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as ro:
            previous=ro.execute('SELECT growth_highwater FROM meta').fetchone()[0]
        allocated=sum(f.stat().st_blocks*512 for f in ROOT.rglob('*') if f.is_file())
        assert type(baseline) is int and baseline>=0
        return max(previous,doc(ROOT/'probe-intent.json')['growth_before']+allocated)
    last_host=0
    def guard(response_bound=0):
        nonlocal last_host
        assert time.time()<wall_end and time.monotonic()-started<840
        cpu=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])
        assert cpu<280000000
        io=dict(v.split(':',1) for v in Path('/proc/self/io').read_text().splitlines())
        assert int(io['rchar'])<a.PROBE['read_bytes']-16*MIB
        assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024<finite.GIB
        assert sum(f.stat().st_blocks*512 for f in folder.rglob('*') if f.is_file())+response_bound<120*MIB
        assert dict(v.split() for v in (cg/'memory.events').read_text().splitlines())['oom_kill']=='0'
        if time.monotonic()-last_host>10:
            common();activation.host();last_host=time.monotonic()
    with original_db() as db, daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        body,_=a.authority(db);assert body['source_sha256']==cfg['source_zip_sha256']
        assert shared.report(now_ms=now())['pending_reservations']==0
        intent=dict(profile=profile,source_zip_sha256=cfg['source_zip_sha256'],
            frozen_plan_sha256=sha(finite.encoded(cfg['probe_plan'])),started_ms=now(),
            growth_before=shared.report(now_ms=now())['growth_highwater_bytes'],health=health)
        exclusive_json(ROOT/'probe-intent.json',intent)
        finite.reserve(db,binding=a.BINDING,token=a.PROBE_TOKEN,stage='F4',kind='PROBE',
            source_sha=cfg['source_zip_sha256'],budget=a.PROBE,now_ms=now(),temp_peak_bytes=4*finite.GIB)
        meter=p.ProbeLedger(shared,db,activation=a.BINDING,token=a.PROBE_TOKEN,
            scope=cfg['scope_sha256'],now_ms=now())
        cycle=sha(finite.encoded(['F4GAP_PROBE_ONCE',cfg['source_zip_sha256'],cfg['probe_plan']]))
        work=shared.reserve(kind='work',cycle=cycle,item=cfg['source_zip_sha256'],
            limits=daily.costs(cpu_millis=300000,read_bytes=2*finite.GIB,output_bytes=128*MIB,wall_millis=900000),now_ms=now())
        exclusive_json(folder/'work-reservation.json',work)
        wire=p.ProbeWire(probe_plan=cfg['probe_plan'],ledger=meter,root=wire_root,cycle=cycle,
            clock_ms=now,guard=guard,growth=growth)
        records=[];error=None
        try:
            for item in cfg['probe_plan']['requests']:
                guard()
                latest=shared.db.execute('SELECT last_get_ms FROM meta').fetchone()[0]
                delay=max(0,(latest+1011-now())/1000)
                if delay:time.sleep(delay)
                result=wire.get(item['path'],item['params'])
                record=p.inspect(item,result);records.append(record)
                exclusive_json(folder/('observation-'+str(len(records))+'.json'),record)
            proof=p.source_proof(records,now_ms=now());exclusive_json(folder/'source-proof.json',proof)
            if proof['faults']:error='RECENT_SOURCE_PROOF_INCOMPLETE'
        except Exception as exc:
            error=type(exc).__name__
            exclusive_json(folder/'failure.json',dict(reason=error,observations=len(records),automatic_retry=False))
        finally:
            signal.alarm(0)
            row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.PROBE_TOKEN,)).fetchone()
            pending_get=shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND state='PENDING'").fetchone()[0]
            actual=dict(a.PROBE,requests=row[0],response_bytes=a.PROBE['response_bytes'] if pending_get else row[1])
            shared.settle(work['token'],actual=daily.costs(cpu_millis=300000,read_bytes=2*finite.GIB,
                output_bytes=128*MIB,wall_millis=900000),growth_bytes=growth(),now_ms=now())
            finite.settle(db,binding=a.BINDING,token=a.PROBE_TOKEN,actual=actual,
                outcome='FAILED' if error else 'PASS',fault=error,now_ms=now(),temp_peak_bytes=4*finite.GIB)
            if error:
                finite.settle(db,binding=a.BINDING,token=a.TOKEN,actual=a.PREP,outcome='FAILED',
                    fault='SOURCE_PROOF_STOP_RETAINED',now_ms=now(),temp_peak_bytes=4*finite.GIB)
            report=dict(status='STOP_SOURCE_PROOF_RETAINED_NO_RETRY' if error else 'SOURCE_PROBE_PASS_NOT_COMMISSIONING',
                error=error,observations=len(records),requests=row[0],response_bytes=row[1],
                financial_debit_not_measured_usage=actual,finite=finite.status(db,binding=a.BINDING,now_ms=now()),
                shared=shared.report(now_ms=now()),pending_unknown_gets=pending_get,
                elapsed_wall_seconds=time.monotonic()-started,process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                manifest_changed=False,consumer_released=False,updater_commissioned=False)
            exclusive_json(folder/'completion.json',report)
    print(json.dumps({k:report[k] for k in ('status','observations','requests','response_bytes','error')}))
    return 2 if error else 0


if __name__=='__main__':
    args=argparse.ArgumentParser();args.add_argument('action',choices=('print-config','begin','probe'))
    action=args.parse_args().action
    if action=='print-config':print(json.dumps(candidate_config(),sort_keys=True,separators=(',',':')))
    elif action=='begin':begin()
    else:raise SystemExit(run_probe())
