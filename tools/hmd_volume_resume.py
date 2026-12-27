"""Finite same60-input background resume on guarded volume, with short leases.

All original grants/source remain intact. Narrow metadata pins are append-only;
only scheduled clean yields may auto-resume; errors/operator pauses stop here.
"""
import argparse
import ast
import copy
import datetime as dt
import fcntl
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
ROOT=RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
ART=RUNTIME/'state/volume_migration/20261110/checkpoint-first'
NAME='checkpoint-orchestration-20261110'
FOLDER=ROOT/NAME
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
FROZEN='e4a7163af771de4e890fb306bb23d4faacca2308d9314d57589454cf48f7a2cd'
sys.path.insert(0,str(REPO))
if len(sys.argv)>1 and sys.argv[1]=='run':
    source=FOLDER/'source.zip';expected=json.loads((FOLDER/'source.json').read_text())['sha256']
    if hashlib.sha256(source.read_bytes()).hexdigest()!=expected:
        raise RuntimeError('frozen host import source changed')
    sys.path.insert(0,str(source))
from collectors.okx.numeric_archive import sha,atomic_json
from collectors.okx.derivative_batch import output_ledger,digest_json
from collectors.okx.checkpoint_orchestration import metadata_pin,LEASE


def timestamp():return dt.datetime.now(dt.timezone.utc).isoformat()


def once(path,body):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        if path.read_bytes()!=body:raise RuntimeError('immutable artifact differs: '+str(path))
    else:
        with path.open('xb') as f:f.write(body);f.flush();os.fsync(f.fileno())
    os.chown(path,0,1000);os.chmod(path,0o640)


def docker(*args):
    return subprocess.check_output(['/usr/bin/docker',*args],text=True,timeout=30)


def prepare():
    FOLDER.mkdir(exist_ok=True);os.chown(FOLDER,0,1000);os.chmod(FOLDER,0o750)
    old=ROOT/'manifest-read-pin-20261110/source.zip'
    if sha(old)!=FROZEN:raise RuntimeError('original frozen worker changed')
    with zipfile.ZipFile(old) as z:names={n:z.read(n) for n in z.namelist()}
    previous=ast.parse(names['collectors/okx/derivative_batch.py'])
    current=ast.parse((REPO/'collectors/okx/derivative_batch.py').read_bytes())
    def frozen_nodes(tree):
        return [ast.dump(n,include_attributes=False) for n in tree.body
                if not (isinstance(n,ast.FunctionDef) and n.name in ('output_ledger','run_batch'))]
    if frozen_nodes(previous)!=frozen_nodes(current):
        raise RuntimeError('normalizer/native audit/candidate/ledger class must stay frozen')
    additions=('collectors/okx/derivative_batch.py','collectors/okx/checkpoint_orchestration.py',
        'tests/test_okx_checkpoint_pause.py','tests/test_okx_checkpoint_leases.py',
        'tools/resume_okx_derivatives30_20261110.py')
    for n in additions:names[n]=(REPO/n).read_bytes()
    b=io.BytesIO()
    with zipfile.ZipFile(b,'w',zipfile.ZIP_DEFLATED) as z:
        for n,body in sorted(names.items()):
            info=zipfile.ZipInfo(n,(1980,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
            z.writestr(info,body)
    once(FOLDER/'source.zip',b.getvalue())
    once(FOLDER/'source.json',(json.dumps(dict(sha256=sha(FOLDER/'source.zip'),
        frozen_zip_sha256=FROZEN,allowed_changed_modules=list(additions),
        host_controller_sha256=sha(Path(__file__)),normalizer_native_audit_schema_frozen=True),sort_keys=True)+'\n').encode())
    from tools.resume_okx_derivatives30_20261110 import BOOTSTRAP
    bootstrap=BOOTSTRAP.replace(
        "pin=json.loads((output/'manifest-read-pin-20261110.json').read_text())",
        "pin=json.loads((output/'"+NAME+"/source.json').read_text())")
    bootstrap=bootstrap.replace("payload=output/'manifest-read-pin-20261110/source.zip'",
        "payload=output/'"+NAME+"/source.zip'")
    bootstrap=bootstrap.replace("pin['evidence_sha256']['manifest-read-pin-20261110/source.zip']","pin['sha256']")
    bootstrap=bootstrap.replace("'tests.test_okx_derivative_recovery'];r=",
        "'tests.test_okx_derivative_recovery','tests.test_okx_checkpoint_pause','tests.test_okx_checkpoint_leases'];r=")
    if 'tests.test_okx_checkpoint_leases' not in bootstrap:
        raise RuntimeError('new bootstrap must actually run scoped pause/lease tests')
    compile(bootstrap,'reviewed_lease_bootstrap','exec')
    once(FOLDER/'bootstrap.py',bootstrap.encode())
    checkdir=FOLDER/'check';checkdir.mkdir(exist_ok=True);os.chown(checkdir,1000,1000);os.chmod(checkdir,0o750)


def command(test,attempt=0):
    name='primus-hmd-okx-derivatives30-volume-20261110'+('-check' if test else f'-a{attempt}')
    argv=['/usr/bin/docker','run','-d','--name',name,'--pull','never','--restart','no',
        '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1' if test else '2',
        '--memory','1g' if test else '4g','--memory-swap','1g' if test else '4g',
        '--pids-limit','128','--tmpfs','/tmp:rw,exec,nosuid,size=768m',
        '--log-driver','local','--log-opt','max-size=16m','--log-opt','max-file=3',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1']
    mounts=[(ROOT,'/output',test),(RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse','/wheelhouse',True)]
    if test:mounts.append((FOLDER/'check','/check',False))
    else:
        packet=json.loads((ROOT/'packet.json').read_text())
        mounts.extend([(RUNTIME/'storage','/storage',True),(RUNTIME/'state/okx_historical','/input',True),
            (RUNTIME/'state/monitoring','/monitor',True)])
        mounts.extend((Path(p),f'/locks/{i}.lock',False) for i,p in enumerate(packet['locks']))
    for src,dst,ro in mounts:
        argv.extend(['--mount',f'type=bind,src={src},dst={dst}'+(',readonly' if ro else '')])
    argv.extend(['--entrypoint','python',IMAGE,'-I','-B','/output/'+NAME+'/bootstrap.py','check' if test else 'run'])
    return name,argv


def inspect(name):return json.loads(docker('inspect',name))[0]


def check():
    prepare();name,argv=command(True)
    subprocess.run(argv,check=True,timeout=30)
    until=time.monotonic()+600
    while time.monotonic()<until:
        info=inspect(name)
        if not info['State']['Running']:break
        pid=info['State']['Pid']
        rel=next(line.split(':',2)[2] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines()
                 if line.startswith('0::'))
        usage=Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat'
        used=int(dict(line.split() for line in usage.read_text().splitlines())['usage_usec'])/1e6
        if used>300:
            docker('stop','--timeout','0',name)
            raise RuntimeError('isolated test300CPU-s bound')
        time.sleep(1)
    if info['State']['Running']:
        docker('stop','--timeout','0',name)  # Isolated fixture test only.
        raise RuntimeError('finite isolated source-test deadline')
    once(FOLDER/'source-tests.log',docker('logs',name).encode())
    result=json.loads((FOLDER/'check/result.json').read_text()) if (FOLDER/'check/result.json').exists() else {}
    if info['State']['ExitCode'] or not result.get('passed') or result.get('skipped'):
        raise RuntimeError('new immutable pause/lease source tests failed')
    once(FOLDER/'source-tests.json',(json.dumps(dict(**result,source_sha256=sha(FOLDER/'source.zip'),
        host_controller_sha256=sha(Path(__file__)),image=IMAGE,at=timestamp()),sort_keys=True)+'\n').encode())
    print(json.dumps(result),flush=True)


def activate_grant():
    tests=json.loads((FOLDER/'source-tests.json').read_text())
    if not tests['passed'] or tests['host_controller_sha256']!=sha(Path(__file__)):
        raise RuntimeError('matching host/source tests required')
    settled=(ART/'settled-ledger.json').read_bytes()
    once(FOLDER/'settled-ledger.json',settled)
    once(FOLDER/'manifest-base.json',(ROOT/'manifest-read-pin-20261110/manifest.json').read_bytes())
    names=[NAME+'/'+n for n in ('source.zip','bootstrap.py','source-tests.json','settled-ledger.json','manifest-base.json')]
    packet=json.loads((ROOT/'packet.json').read_text())
    grant=dict(status='OWNER_APPROVED_CHECKPOINT_VOLUME_20261110',
        approval_reference='Owner approved test clean stop -> migration -> validate -> background resume,10Nov2026',
        original_plan_sha256=digest_json(packet),lease=dict(LEASE),
        evidence_sha256={n:sha(ROOT/n) for n in names},scope_changed=False,budgets_reset=False,
        new_provider_requests=0,shared_manifest_written=False)
    once(ROOT/(NAME+'.json'),(json.dumps(grant,sort_keys=True,indent=2)+'\n').encode())


def refresh_pin():
    ledger=output_ledger(ROOT)
    pins=sorted(FOLDER.glob('pin-*.json'))
    previous=(FOLDER/(f'pin-{len(pins):04d}/manifest.json' if pins else 'manifest-base.json')).read_bytes()
    current=(RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()
    if current==previous:return ledger
    audit=(RUNTIME/'state/audits/binance_daily_matrix_phase_e.json').read_bytes()
    new_sha=metadata_pin(previous,current,audit)
    number=len(pins)+1;folder=FOLDER/f'pin-{number:04d}';folder.mkdir()
    os.chown(folder,0,1000);os.chmod(folder,0o750)
    for n,body in [('previous-manifest.json',previous),('manifest.json',current),('audit.json',audit)]:once(folder/n,body)
    pin=dict(previous_manifest_sha256=hashlib.sha256(previous).hexdigest(),manifest_sha256=new_sha,
        evidence_sha256={n:sha(folder/n) for n in ('previous-manifest.json','manifest.json','audit.json')},
        at=timestamp(),shared_manifest_written=False)
    once(FOLDER/f'pin-{number:04d}.json',(json.dumps(pin,sort_keys=True)+'\n').encode())
    return output_ledger(ROOT)


def active():
    subprocess.run(['/usr/bin/python3','-I','-B','/etc/primus-hmd-volume/guard.py',
        '--require-active'],check=True,stdout=subprocess.DEVNULL,timeout=15)
    if not (ART/'canonical-cutover-accepted.json').exists():
        raise RuntimeError('real reader/cutover acceptance required before resume')
    from collectors.okx.core30 import monitor_health
    health=monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())
    if not health['healthy']:raise RuntimeError('fresh monitor gate blocked: '+str(health))


def wait_locks(packet):
    until=time.monotonic()+600
    while time.monotonic()<until:
        handles=[]
        try:
            for p in packet['locks']:
                f=Path(p).open('a');handles.append(f);fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            return
        except BlockingIOError:time.sleep(2)
        finally:
            for f in handles:f.close()
    raise RuntimeError('maintenance catch-up still holds lock after600s; no automatic budget extension')


def run():
    active();activate_grant()
    with (ART/'resume-controller.lock').open('a') as controller_lock:
        fcntl.flock(controller_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        while True:
            active();ledger=refresh_pin()
            if ledger.state['status']=='COMPLETE':
                print('SAME60_COMPLETE',flush=True);return
            if ledger.state['status']!='STOPPED':raise RuntimeError('only settled STOPPED may resume')
            if (ROOT/'checkpoint-pause.request.json').exists():
                print('OWNER_PAUSE_REQUEST_PRESENT; not auto-resuming',flush=True);return
            if time.time()>=ledger.packet['deadline_epoch']:raise RuntimeError('original absolute deadline expired')
            for p in (RUNTIME,ROOT):
                if shutil.disk_usage(p).free<105*1024**3:raise RuntimeError('original two-FS reserve')
            # Global serialization remains in the bootstrap. Give maintenance
            # a bounded opportunity before launching each separate lease.
            wait_locks(ledger.packet);ledger=refresh_pin();active()
            attempt=ledger.state['attempts']+1;name,argv=command(False,attempt)
            once(ROOT/f'volume-launch-attempt-{attempt}.json',(json.dumps(dict(container=name,
                argv=argv,source_sha256=sha(FOLDER/'source.zip'),prior_completed=len(ledger.state['completed']),
                prior_cpu_seconds=ledger.state['cpu_seconds'],at=timestamp()),sort_keys=True)+'\n').encode())
            subprocess.run(argv,check=True,timeout=30)
            atomic_json(ART/'resume-started.json',dict(status='RESUME_STARTED',at=timestamp(),
                container=name,attempt=attempt,prior_completed=len(ledger.state['completed']),
                source_sha256=sha(FOLDER/'source.zip'),original_plan_sha256=ledger.binding,
                original_deadline_utc=ledger.packet['deadline_utc'],limits=ledger.packet['limits']))
            print('RESUME_STARTED',name,'from',len(ledger.state['completed']),flush=True)
            until=ledger.packet['deadline_epoch']+5
            while time.time()<until:
                info=inspect(name)
                if not info['State']['Running']:break
                time.sleep(10)
            if info['State']['Running']:raise RuntimeError('worker still running beyond original deadline; investigate without force')
            once(ROOT/f'volume-attempt-{attempt}.log',docker('logs',name).encode())
            settled=output_ledger(ROOT)
            receipt=json.loads((ROOT/'attempt-result.json').read_text())
            if receipt.get('attempt')!=attempt or info['State']['OOMKilled']:
                raise RuntimeError('unclean worker/receipt; no retry or ledger reset')
            if settled.state['status']=='COMPLETE':
                print('SAME60_COMPLETE',len(settled.state['completed']),flush=True);return
            if (settled.state['status']!='STOPPED' or not receipt.get('error','').startswith(
                    'CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD')):
                raise RuntimeError('not a scheduled clean yield; retain and investigate: '+str(receipt))
            print('LEASE_SETTLED',attempt,'completed',len(settled.state['completed']),flush=True)
            time.sleep(30)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('check','run','request-pause'));args=p.parse_args()
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('fixed owner-approved root checkpoint packet required')
    os.umask(0o027)
    if args.action=='check':check()
    elif args.action=='request-pause':
        ledger=json.loads((ROOT/'ledger.json').read_text())
        if ledger['status']!='RUNNING':raise RuntimeError('no running worker to pause')
        atomic_json(ROOT/'checkpoint-pause.request.json',dict(reason='OWNER_REQUESTED',
            grant_sha256=sha(ROOT/(NAME+'.json'))))
    else:run()


if __name__=='__main__':main()
