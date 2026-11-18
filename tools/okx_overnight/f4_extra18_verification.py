"""Exactly one owner-approved SOURCE-ONLY extra verification, 18Nov2026.

No provider, canonical mount, market start, publication or retry. Reuses the
retained 272-member native suite; the original F4 ledger owns every cost.
"""
import hashlib
import io
import json
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import zipfile

from tools.okx_overnight import f_finish_activation as a, f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.n02_tests import normal_slot

ROOT=a.RUN/'f4-extra-verification-20261118-v1'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
PROPOSAL='OKX_F4_PREP23_EXTRA_VERIFICATION_PROPOSAL_20261117.md'
DOC='OKX_F4_EXTRA_VERIFICATION_EXECUTION_20261118.md'
NAME='primus-hmd-f4-extra-verification-20261118-v1'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(name):return json.loads((ROOT/name).read_bytes())
def call(argv):return subprocess.check_output(argv,timeout=20)


def freeze():
    r=read('reservation.json');assert time.time()<r['deadline_epoch']-100
    old=json.loads((a.RUN/'f4-prep23-integrated-host-density-20261117/native-r2/config.json').read_bytes())
    commit=call(['git','rev-parse','HEAD']).decode().strip();members={}
    for name in sorted(old['source_sha256']):
        assert not Path(name).is_absolute() and '..' not in Path(name).parts
        members[name]=call(['git','show',commit+':'+name])
    assert len(members)==272 and sum(map(len,members.values()))<=4*1024**2
    buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as z:
        for name,raw in members.items():z.writestr(name,raw)
    raw=buffer.getvalue();pin=sha(raw);argv=list(old['command'])
    argv[argv.index('--name')+1]=NAME
    mi=argv.index('--mount')+1
    argv[mi]='type=bind,src='+str(ROOT/'source.zip')+',dst=/source.zip,readonly'
    argv[-1]=argv[-1].replace(old['source_zip_sha256'],pin).replace(
        str(old['deadline_epoch']),str(r['deadline_epoch'])).replace('F4_PREP23_R2','F4_EXTRA18')
    assert argv.count('--mount')==1 and old['source_zip_sha256'] not in argv[-1]
    config=dict(source_commit=commit,source_sha256={n:sha(v) for n,v in members.items()},
        source_zip_sha256=pin,command=argv,expected_tests=199,reservation=r,
        proposal_sha256=sha((a.REPO/PROPOSAL).read_bytes()),canonical_mounted=False,
        max_starts=1,max_retries=0,native_cpu_soft=40,native_cpu_hard=45,
        native_wall_seconds=180,native_read_cap_bytes=1024**3)
    exclusive_bytes(ROOT/'source.zip',raw);exclusive_json(ROOT/'config.json',config)
    print(json.dumps(dict(source_commit=commit,source_zip_sha256=pin,
        config_sha256=sha((ROOT/'config.json').read_bytes()),deadline_epoch=r['deadline_epoch'])))


def run():
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(15,20))
    config=read('config.json');r=read('reservation.json');raw=(ROOT/'config.json').read_bytes()
    committed=call(['git','show','HEAD:'+DOC]).decode()
    assert sha(raw) in committed and config['source_zip_sha256'] in committed
    assert sha((ROOT/'source.zip').read_bytes())==config['source_zip_sha256']
    assert sha((a.REPO/PROPOSAL).read_bytes())==r['proposal_sha256']==config['proposal_sha256']
    assert not (ROOT/'start-intent.json').exists()
    def guard():
        assert time.time()<r['deadline_epoch']-20,'EXTRA18_FIXED_INCLUSIVE_CLOCK'
        host_admission(bulk=a.RUN,local=a.RUNTIME/'logs')
    guard();a.host()
    db=sqlite3.connect(a.RUN/'budget.sqlite',isolation_level=None)
    row=db.execute('SELECT kind,state,reserved FROM reservations WHERE token=?',(r['token'],)).fetchone()
    assert row and row[:2]==('PREP','PENDING') and json.loads(row[2])==r['budget']
    assert db.execute("SELECT count(*) FROM reservations WHERE stage='F4' AND kind='WORKER'").fetchone()[0]==0
    failure=None;result=None;actual=None;cid=None;start=time.monotonic()
    try:
        exclusive_json(ROOT/'start-intent.json',dict(epoch=time.time(),max_starts=1,
            command_sha256=sha(f.encoded(config['command'])),config_sha256=sha(raw)))
        cid=call(config['command']).decode().strip()
        assert len(cid)==64 and all(c in '0123456789abcdef' for c in cid)
        exclusive_json(ROOT/'launch.json',dict(container_id=cid,epoch=time.time()))
        while True:
            guard();actual=json.loads(call(['sudo','-n','docker','inspect',cid]))[0]
            assert actual['Id']==cid and actual['Image']==IMAGE
            if not actual['State']['Running']:break
            assert time.monotonic()-start<210
            time.sleep(5)
        logs=subprocess.run(['sudo','-n','docker','logs',cid],capture_output=True,timeout=20)
        assert logs.returncode==0 and len(logs.stdout)+len(logs.stderr)<16*1024**2
        exclusive_bytes(ROOT/'stdout.log',logs.stdout);exclusive_bytes(ROOT/'stderr.log',logs.stderr)
        exclusive_json(ROOT/'inspect.json',actual)
        state=actual['State'];hc=actual['HostConfig']
        assert state['Status']=='exited' and state['ExitCode']==state['Pid']==0
        assert all(state[k] is False for k in ('OOMKilled','Dead','Restarting','Paused','Running'))
        assert not state['Error'] and actual['RestartCount']==0
        assert hc['NanoCpus']==10**9 and hc['Memory']==hc['MemorySwap']==2*1024**3
        assert hc['PidsLimit']==128 and hc['ReadonlyRootfs'] and hc['NetworkMode']=='none'
        assert hc['RestartPolicy']['Name']=='no' and hc['CgroupParent']=='primus-build.slice'
        assert hc['CapDrop']==['ALL'] and 'no-new-privileges' in hc['SecurityOpt']
        assert actual['Config']['User']=='1000:1000' and len(actual['Mounts'])==1
        mount=actual['Mounts'][0]
        assert mount['Source']==str(ROOT/'source.zip') and mount['Destination']=='/source.zip' and not mount['RW']
        lines=[line for line in logs.stdout.decode().splitlines() if line.startswith('F4_EXTRA18_RESULT ')]
        assert len(lines)==1;result=json.loads(lines[0].split(' ',1)[1])
        assert result['status']=='PASS' and result['tests_run']==199
        assert result['failures']==result['errors']==result['skips']==0
        assert result['cpu_seconds']<45 and result['read_charged_bytes']<=1024**3
        assert result['source_zip_sha256']==config['source_zip_sha256']
        exclusive_json(ROOT/'result.json',result);guard()
    except BaseException as error:failure=repr(error)
    finally:
        # Conservative full debit includes preparation, queue, kernel work,
        # retained logs and this finalization. No missing counter becomes zero.
        f.settle(db,binding=r['binding'],token=r['token'],actual=r['budget'],
            outcome='PASS' if failure is None else 'FAILED',fault=None if failure is None else 'HARNESS',
            now_ms=int(time.time()*1000),temp_peak_bytes=r['temp_peak_bytes'])
        report=f.status(db,binding=r['binding'],now_ms=int(time.time()*1000))
        exclusive_json(ROOT/'terminal.json',dict(status='PASS_OFFLINE_NOT_COMMISSIONING' if failure is None else 'STOP_RETAINED',
            failure=failure,container_id=cid,result=result,actual_state=None if actual is None else actual['State'],
            charged_full_budget=r['budget'],original_budget=report,finished_epoch=time.time(),
            manifest_pin_not_updated=True,market_worker_started=False,provider_requests=0,
            consumer_released=False,updater_commissioned=False))
        print(json.dumps(dict(status='PASS' if failure is None else 'FAILED',failure=failure,
            tests=None if result is None else result['tests_run'],root=str(ROOT))))
    if failure is not None:raise RuntimeError(failure)


if __name__=='__main__':
    assert len(sys.argv)==2 and sys.argv[1] in ('freeze','run')
    (freeze if sys.argv[1]=='freeze' else run)()
