"""One exact failed stage7 closeout; no recovery, retry, refund or publication."""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4pin_authority as a,f4r_context as c,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_json

CID='05d6d3deffc897225ac24d090a9544a7d940e0228d19b8e79bb686b0fe390cb8'
SOURCE='19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16'
CYCLE='0b40fa160745ab5ec998dd93d9876303cc586bfcf93303a810d93409edf255bd'
WORK='689e936a0f9457ba985d5ec04372a3edad79b0d8648c5a64131f29e3504a141c'
UNITS=('primus-hmd-okx-f4-full-waiter-20261119.service',
       'primus-hmd-okx-f4-full-canary-1-20261119.service')
ROOT=c.CONTROL/'f4-pin-contract-final-20261120-v1'
FOLDER=c.CONTROL/'f4-stage-7/canary'
FAULT='SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED'

def read(path,cap=1024**2):
    path=Path(path);assert path.is_file() and not path.is_symlink() and path.resolve()==path
    assert path.stat().st_size<=cap
    return path.read_bytes()

def doc(path):return json.loads(read(path))
def sha(raw):return hashlib.sha256(raw).hexdigest()
def stamp():return int(time.time()*1000)

def terminal(actual,units,reg,progress):
    state=actual['State']
    assert actual['Id']==CID and state['Status']=='exited' and state['ExitCode']==1
    assert state['Pid']==0 and not state['Running'] and not state['OOMKilled'] and not state['Error']
    assert actual['RestartCount']==0 and set(units)==set(UNITS)
    assert all(v['MainPID']=='0' and v['ActiveState']=='failed' and v['NRestarts']=='0'
        and v['Result']=='exit-code' for v in units.values())
    assert reg['source_zip_sha256']==progress['source_zip_sha256']==SOURCE
    assert reg['cycle_sha256']==CYCLE and reg['daily_work_token']==WORK and reg['finite_token']==a.WORKER_TOKEN
    assert progress['container_id']==CID and progress['registration_sha256']==sha(read(FOLDER/'registration.json'))
    return dict(container_id=CID,state=state,restart_count=0,units=units,source_zip_sha256=SOURCE,
        cycle=CYCLE,shared_work_token=WORK,finite_worker_token=a.WORKER_TOKEN)

def close():
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(24,25))
    assert c.context()['name']==c.PIN_NAME and os.getuid()==os.geteuid()==1000 and time.time()<a.PREP_END-60
    assert Path.cwd()==Path('/srv/primus/src/historical-market-data')
    name='tools/okx_overnight/f4pin_failed_closeout.py'
    assert read(Path.cwd()/name)==subprocess.check_output(['git','show','HEAD:'+name],timeout=15)
    assert not (ROOT/'failed-canary-closeout-intent.json').exists()
    assert not (c.CONTROL/'f4-stage-7/scheduled').exists()
    assert not (ROOT/'installation-observed.json').exists() and not Path('/etc/primus-hmd-volume/okx-f4-v1').exists()
    units={}
    for unit in UNITS:
        raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,
            '-pMainPID','-pActiveState','-pNRestarts','-pResult'],text=True,timeout=15)
        units[unit]=dict(v.split('=',1) for v in raw.splitlines())
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',CID],timeout=15))[0]
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    assert actual['Image']==IMAGE
    assert not subprocess.check_output(['sudo','-n','docker','ps','--filter',
        'name=primus-hmd-okx-f4-full-stage7-','--format','{{.ID}}'],timeout=15).strip()
    reg=doc(FOLDER/'registration.json');progress=doc(FOLDER/'worker-progress.json')
    proved=terminal(actual,units,reg,progress)
    assert doc(ROOT/'waiter/terminal.json')['status']=='STOP_RETAINED_NO_RETRY'
    assert doc(FOLDER/'production-failure.json')['reason']=='F4_SUPERVISOR_NONZERO_ACTUAL_EXIT_RETAIN_NO_RETRY'
    manifest=Path('/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json')
    assert sha(read(manifest))==a.MANIFEST
    network=[]
    for path in sorted((FOLDER/'wire').glob('*/request.json')):
        request_raw=read(path);request=json.loads(request_raw);receipt=doc(path.with_name('received.json'))
        body=read(path.with_name('response.bin'),2*1024**2)
        assert request['cycle']==CYCLE and request['token']==path.parent.name
        assert receipt['request_sha256']==sha(request_raw) and receipt['response_sha256']==sha(body)
        assert receipt['bytes']==len(body) and receipt['http_status']==200
        network.append(dict(token=request['token'],bytes=len(body),sha256=sha(body)))
    assert len(network)==9 and sum(v['bytes'] for v in network)==137521
    from tools.okx_overnight import f4_production18_runtime as runtime
    allocation=runtime.allocation()
    baseline=doc(c.CONTROL/'f4-shared/baseline.json')['allocation_bytes']
    growth=max(0,allocation['output_bytes']-baseline)
    assert growth<=daily.GROWTH_CAP
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        a.authority(db)
        row=f4r_stop.row_body(db,a.WORKER_TOKEN,shared=False)
        assert row['state']=='PENDING' and row['source_sha']==SOURCE and row['gets']==9 and row['response']==137521
        assert json.loads(row['reserved'])==doc(ROOT/'market-admission.json')['budget']
        budget=dict(json.loads(row['reserved']),requests=row['gets'],response_bytes=row['response'])
        with daily.DailyLedger(c.CONTROL/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=stamp()) as shared:
            work=f4r_stop.row_body(shared.db,WORK,shared=True)
            assert work['state']=='PENDING' and work['kind']=='work' and work['cycle']==CYCLE
            assert json.loads(work['reserved'])==reg['work_limits']
            gets=shared.db.execute("SELECT id,state,actual FROM reservations WHERE kind='get' AND cycle=?",(CYCLE,)).fetchall()
            assert len(gets)==9 and {v['id'] for v in gets}=={v['token'] for v in network}
            assert all(v['state']=='SETTLED' for v in gets)
            assert sum(json.loads(v['actual'])['response_bytes'] for v in gets)==137521
            assert shared.report(now_ms=stamp())['pending_reservations']==1
            assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
            proved.update(network=network,manifest_sha256=a.MANIFEST,financial_debit_not_measured_usage=budget,
                shared_full_work_debit_not_measured_usage=json.loads(work['reserved']),
                growth_upper_bound_bytes=growth,physical_allocation=allocation,market_retry=False)
            exclusive_json(ROOT/'failed-canary-closeout-intent.json',proved)
            settled=shared.settle(WORK,actual=json.loads(work['reserved']),growth_bytes=growth,now_ms=stamp())
            finite.settle(db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=budget,
                outcome='FAILED',fault=FAULT,now_ms=stamp(),temp_peak_bytes=4*1024**3)
            report=dict(status='FAILED_CANARY_FULL_CONSERVATIVE_DEBITS_RETAINED_NO_RETRY',
                finite_after=finite.status(db,binding=a.BINDING,now_ms=stamp()),
                shared_after=shared.report(now_ms=stamp()),shared_settlement=settled,
                proof_sha256=sha(read(ROOT/'failed-canary-closeout-intent.json')),
                source_zip_sha256=SOURCE,manifest_changed=False,provider_requests=9,response_bytes=137521,
                data_accepted=False,updater_commissioned=False,old_costs_reset=False,automatic_retry=False)
            exclusive_json(ROOT/'failed-canary-closeout.json',report)
    print(json.dumps(dict(status=report['status'],finite_pending=report['finite_after']['pending'],
        shared_pending=report['shared_after']['pending_reservations'],provider_requests=9,manifest_changed=False)))

if __name__=='__main__':close()
