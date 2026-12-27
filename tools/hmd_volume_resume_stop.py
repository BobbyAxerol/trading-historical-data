"""Pause only the approved resumed worker, including mount-loss service stop.

Write the tested cooperative marker through its already-pinned Docker mount;
never signal/kill the bootstrap or force/reset accounting. No auto-restart.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

ART=Path('/srv/primus/historical-market-data/state/volume_migration/20261110/checkpoint-first')
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME='checkpoint-orchestration-20261110'


def valid_target(receipt,info):
    name=receipt['container']
    if (not re.fullmatch(r'primus-hmd-okx-derivatives30-volume-20261110-a[0-9]+',name)
            or info['Name']!='/'+name or info['Image']!=IMAGE
            or info['Config']['User']!='1000:1000'
            or info['Args']!=['-I','-B','/output/'+NAME+'/bootstrap.py','run']):
        raise RuntimeError('refuse pause outside the exact approved resumed worker')


def docker(*args):
    return subprocess.check_output(['/usr/bin/docker',*args],text=True,timeout=30)


def main():
    if os.getuid()!=0:raise SystemExit('root project stop helper required')
    receipt=ART/'resume-started.json'
    if not receipt.exists():return
    d=json.loads(receipt.read_text());name=d['container']
    info=json.loads(docker('inspect',name))[0];valid_target(d,info)
    if not info['State']['Running']:return
    # /output is the existing container bind, so this works even if a host
    # canonical bind disappears. Source and grant remain independently pinned.
    program="""import hashlib,json,os,pathlib,sys
r=pathlib.Path('/output');name='checkpoint-orchestration-20261110'
assert json.loads((r/name/'source.json').read_text())['sha256']==sys.argv[1]
assert hashlib.sha256((r/name/'source.zip').read_bytes()).hexdigest()==sys.argv[1]
p=r/'checkpoint-pause.request.json';temp=p.with_name(p.name+'.service-new')
body=dict(reason='OWNER_REQUESTED',grant_sha256=hashlib.sha256((r/(name+'.json')).read_bytes()).hexdigest())
if not p.exists():
 with temp.open('x') as f:json.dump(body,f,sort_keys=True);f.flush();os.fsync(f.fileno())
 os.replace(temp,p)
"""
    docker('exec','--user','1000:1000',name,'python','-I','-B','-c',program,d['source_sha256'])
    until=time.monotonic()+300
    while time.monotonic()<until:
        info=json.loads(docker('inspect',name))[0];valid_target(d,info)
        if not info['State']['Running']:
            if info['State']['OOMKilled']:raise RuntimeError('unclean OOM; retain and investigate')
            p=ART/'resume-service-stop.json';temp=p.with_name(p.name+'.new')
            temp.write_text(json.dumps(dict(status='WORKER_EXITED_AFTER_COOPERATIVE_PAUSE',
                container=name,exit_code=info['State']['ExitCode'],forced_signal=False,
                accounting_verification='required from original receipt before any later resume'))+'\n')
            os.replace(temp,p);return
        time.sleep(1)
    raise RuntimeError('pause did not settle within300s; no forced signal')


if __name__=='__main__':main()
