"""One host-ONLY bootstrap correction; reuse the actual 200-test/density PASS.

Original failed PREP is fully settled, never reopened. This source is bounded
by a new INTERNAL F4 PREP and the unchanged old measurement deadline. No GET,
native container retry, alias/bind of canonical, publication or updater.
"""
import io
import json
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import zipfile
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f4_whole_old_measure18 as old
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission
from tools.okx_overnight.n02_tests import normal_slot

ROOT=a.RUN/'f4-whole-old-shadow-correction-20261118-v1'
DOC='OKX_F4_WHOLE_OLD_SHADOW_CORRECTION_20261118.md'
FINAL=a.RUN/'f4-whole-old-shadow-final-20261118-v1'
FINAL_DOC='OKX_F4_WHOLE_OLD_SHADOW_FINAL_20261118.md'
GIB=1024**3


def doc(name,root=ROOT):return json.loads((root/name).read_bytes())
def freeze(root=ROOT):
    assert root in {ROOT,FINAL}
    r=doc('reservation.json',root);old.authority();config=old.doc('config.json');members={}
    commit=old.call(['git','rev-parse','HEAD']).decode().strip()
    for name in sorted(set(config['source_sha256'])|{'tools/okx_overnight/f4_shadow_recovery18.py'}):
        members[name]=old.call(['git','show',commit+':'+name])
    assert sum(map(len,members.values()))<=4*1024**2
    buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as z:
        for name,raw in members.items():z.writestr(name,raw)
    raw=buffer.getvalue();pin=old.sha(raw);p=dict(config['params'],host_output=str(root))
    argv=list(config['host_command']);unit='primus-hmd-f4-old-shadow-'+('final' if root==FINAL else 'correction')+'-20261118-v1'
    argv[argv.index('--unit='+config['host_unit'])]='--unit='+unit
    argv[argv.index('--setenv=TMPDIR='+str(old.ROOT/'_tmp'))]='--setenv=TMPDIR='+str(root/'_tmp')
    if root==FINAL:argv[argv.index('--property=RuntimeMaxSec=180')]='--property=RuntimeMaxSec=360'
    argv[-1]=old.bootstrap(pin,'shadow',p).replace(str(old.ROOT/'source.zip'),str(root/'source.zip')).replace(
        str(old.ROOT/'_tmp/source'),str(root/'_tmp/source'))
    (root/'_tmp').mkdir(mode=0o700);exclusive_bytes(root/'source.zip',raw)
    exclusive_json(root/'config.json',dict(source_commit=commit,source_sha256={n:old.sha(v) for n,v in members.items()},
        source_zip_sha256=pin,command=argv,unit=unit,params=p,reservation=r,
        native_reused_not_reexecuted=True,market_starts=0,provider_requests=0))
    print(json.dumps(dict(source_commit=commit,members=len(members),source_zip_sha256=pin,
        config_sha256=old.sha((root/'config.json').read_bytes()),deadline_epoch=r['deadline_epoch'])))


def run(root=ROOT):
    assert root in {ROOT,FINAL}
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU,(13,15) if root==FINAL else (8,10))
    r=doc('reservation.json',root);config=doc('config.json',root)
    old.authority();assert time.time()<r['deadline_epoch']-240
    committed=old.call(['git','show','HEAD:'+(FINAL_DOC if root==FINAL else DOC)]).decode()
    assert old.sha((root/'config.json').read_bytes()) in committed and config['source_zip_sha256'] in committed
    assert old.sha((root/'source.zip').read_bytes())==config['source_zip_sha256']
    previous=old.doc('terminal.json');assert old.sha((old.ROOT/'terminal.json').read_bytes())==r['predecessor_terminal_sha256']
    assert previous['reports']['native']['status']=='PASS_OLD_COST_ONLY'
    if root==FINAL:
        predecessor=doc('terminal.json')
        assert old.sha((ROOT/'terminal.json').read_bytes())==r['correction_terminal_sha256']
        assert predecessor['status']=='STOP_RETAINED' and predecessor['original_budget']['pending']==0
        assert 'core-dump' in predecessor['failure'] and predecessor['market_starts']==0
    db=sqlite3.connect(a.RUN/'budget.sqlite',isolation_level=None)
    row=db.execute('SELECT kind,state,reserved FROM reservations WHERE token=?',(r['token'],)).fetchone()
    assert row[:2]==('PREP','PENDING') and json.loads(row[2])==r['budget']
    failure=None;report=None
    try:
        a.host();host_admission(bulk=root,local=a.RUNTIME/'logs');old.authority()
        unit=config['unit']+'.service'
        assert old.call(['sudo','-n','systemctl','show',unit,'-p','LoadState']).decode().strip()=='LoadState=not-found'
        exclusive_json(root/'start-intent.json',dict(unit=unit,epoch=time.time(),no_retry=True))
        result=subprocess.run(config['command'],capture_output=True,timeout=400 if root==FINAL else 220)
        exclusive_bytes(root/'stdout.log',result.stdout);exclusive_bytes(root/'stderr.log',result.stderr)
        raw=old.call(['sudo','-n','systemctl','show',unit,'-p','MainPID','-p','Result','-p','ExecMainStatus',
            '-p','ActiveState','-p','SubState','-p','CPUUsageNSec','-p','MemoryPeak','-p','MemoryMax',
            '-p','MemorySwapMax','-p','CPUQuotaPerSecUSec','-p','TasksMax','-p','PrivateNetwork',
            '-p','NoNewPrivileges','-p','CapabilityBoundingSet','-p','Restart','-p','Slice'])
        exclusive_bytes(root/'actual-unit.txt',raw);facts=dict(line.split('=',1) for line in raw.decode().splitlines())
        assert result.returncode==0 and facts['MainPID']=='0' and facts['Result']=='success' and facts['ExecMainStatus']=='0',facts
        assert facts['MemoryMax']==str(2*GIB) and facts['MemorySwapMax']=='0' and facts['TasksMax']=='128'
        assert facts['NoNewPrivileges']==facts['PrivateNetwork']=='yes' and facts['CapabilityBoundingSet']==''
        assert facts['Restart']=='no' and facts['Slice']=='primus-build.slice' and facts['CPUQuotaPerSecUSec']=='1s'
        report=doc('shadow-result.json',root);assert report['status']=='PASS_OLD_COST_ONLY',report['failure']
        old.authority()
    except BaseException as error:failure=repr(error)
    finally:
        f.settle(db,binding=r['binding'],token=r['token'],actual=r['budget'],outcome='PASS' if failure is None else 'FAILED',
            fault=None if failure is None else 'HARNESS',now_ms=int(time.time()*1000),temp_peak_bytes=2*GIB)
        status=f.status(db,binding=r['binding'],now_ms=int(time.time()*1000))
        exclusive_json(root/'terminal.json',dict(status='PASS_OLD_SHADOW_COST_NOT_COMMISSIONING' if failure is None else 'STOP_RETAINED',
            failure=failure,report=report,full_nonrefundable_debit=r['budget'],original_budget=status,
            predecessor_terminal_sha256=r['predecessor_terminal_sha256'],native_reused_not_reexecuted=True,
            finished_epoch=time.time(),provider_requests=0,market_starts=0,consumer_released=False))
        print(json.dumps(dict(status='PASS' if failure is None else 'STOP_RETAINED',failure=failure,root=str(root))))
    if failure is not None:raise RuntimeError(failure)


if __name__=='__main__':
    assert len(sys.argv)==2 and sys.argv[1] in {'freeze','run','freeze-final','run-final'}
    (freeze if sys.argv[1].startswith('freeze') else run)(FINAL if sys.argv[1].endswith('-final') else ROOT)
