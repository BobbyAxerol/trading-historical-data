"""Fixed approved recovery: preserve original packet, counters and completed days."""
import argparse
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
ROOT=RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
RECOVERY=ROOT/'manifest-read-pin-20261110'
ORIGINAL_PLAN='7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511'
FROZEN={'packet.json':'e6a4be12b9aa77098c2c9b0a5815f5eb0b62578926dfae4a0be7c931ac21f634',
 'source.zip':'430d14b48ce4fbd7f51363bf6b9ffe22b981dddbce03fbc2048226321a933cc0',
 'recovery-20261110/prior-ledger.json':'962ec125fe13cb12dd401151722daa946c3623e15b7e3cc8368b821a80286eda',
 'recovery-20261110/prior-attempt-result.json':'04fa608498567e407d17cd2cab3750c2f1dbc62f380ee5e6c2fedbddc91f82e9',
 'attempt-1.log':'fb90edb35d372694ffc2c70d756756b07fa4ef8ec261ac54b10d2bac274f4abc'}
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
sys.path.insert(0,str(REPO))
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.derivative_batch import digest_json, READ_PIN_OLD, READ_PIN_NEW

BOOTSTRAP=r'''
import fcntl,hashlib,json,os,pathlib,subprocess,sys,time,venv,zipfile
output=pathlib.Path('/output');test=sys.argv[1]=='check'
grant=json.loads((output/'budget-extension-20261110.json').read_text())
pin=json.loads((output/'manifest-read-pin-20261110.json').read_text())
payload=output/'manifest-read-pin-20261110/source.zip'
if hashlib.sha256(payload.read_bytes()).hexdigest()!=pin['evidence_sha256']['manifest-read-pin-20261110/source.zip']:
    raise RuntimeError('reviewed recovery source changed')
locks=[]
if not test:
    for path in sorted(pathlib.Path('/locks').iterdir()):
        handle=path.open('a');fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB);locks.append(handle)
source=pathlib.Path('/tmp/reviewed');source.mkdir()
with zipfile.ZipFile(payload) as archive:
    for name in archive.namelist():
        rel=pathlib.Path(name)
        if rel.is_absolute() or '..' in rel.parts:raise RuntimeError('unsafe recovery ZIP')
        target=source/rel;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(archive.read(name))
sys.path.insert(0,str(source))
from collectors.okx.derivative_batch import output_ledger,cgroup_cpu_seconds
from collectors.okx.numeric_archive import atomic_json
ledger=None
if not test:
    ledger=output_ledger(output);remaining=ledger.begin();packet=ledger.packet;attempt=ledger.state['attempts']
started=time.monotonic();child_started=False
try:
    venv.EnvBuilder(with_pip=True).create('/tmp/batch-env');python='/tmp/batch-env/bin/python'
    subprocess.run([python,'-m','pip','install','--no-index','--no-cache-dir','--disable-pip-version-check',
        '--find-links','/wheelhouse','--require-hashes','-r',str(source/'requirements-reader.lock'),
        '-r',str(source/'requirements-build.lock')],check=True,timeout=180)
    if test:
        program="import sys;sys.path.insert(0,'/tmp/reviewed');import unittest,json;names=['tests.test_okx_derivative_batch','tests.test_okx_derivative_books','tests.test_okx_core30','tests.test_okx_derivative_recovery'];r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(names));passed=r.wasSuccessful() and not r.skipped;open('/check/result.json','w').write(json.dumps(dict(passed=passed,tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))));sys.exit(0 if passed else 1)"
        subprocess.run([python,'-I','-B','-c',program],check=True,timeout=120)
    else:
        if time.monotonic()-started>packet['limits']['setup_wall_seconds']:raise RuntimeError('finite setup budget')
        atomic_json(output/'progress.json',dict(status='RUNNING',attempt=attempt,completed=len(ledger.state['completed']),total=60,phase='RESUME_VERIFY',updated_at=__import__('datetime').datetime.now(__import__('datetime').timezone.utc).isoformat()))
        program="import sys;sys.path.insert(0,'/tmp/reviewed');from collectors.okx.derivative_batch import run_batch;run_batch('/output',attempt="+str(attempt)+")"
        child_started=True
        subprocess.run([python,'-I','-B','-c',program],check=True,
            timeout=min(remaining['wall_seconds']-(time.monotonic()-started),packet['deadline_epoch']-time.time()))
finally:
    if not test and ledger is not None:
        result=output/'attempt-result.json';doc=json.loads(result.read_text()) if result.exists() else {}
        current=output_ledger(output,active_attempt=attempt)
        if doc.get('attempt')==attempt:
            current.finish(cpu_seconds=cgroup_cpu_seconds(),wall_seconds=time.monotonic()-started,
                           expanded_bytes=doc['expanded_bytes'],success=doc['success'])
        elif not child_started:
            current.finish(cpu_seconds=cgroup_cpu_seconds(),wall_seconds=time.monotonic()-started,
                           expanded_bytes=current.state['expanded_bytes'],success=False)
        else:print('UNCLEAN_WORKER_STOP: retain RUNNING ledger; investigate, no reset',flush=True)
'''

def write_once(path,body):
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        if path.read_bytes()!=body:raise RuntimeError('immutable recovery artifact differs: '+str(path))
    else:
        with path.open('xb') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())

def prepare():
    RECOVERY.mkdir(parents=True,exist_ok=True)
    for relative,expected in FROZEN.items():
        if sha(ROOT/relative)!=expected:raise RuntimeError('prior evidence mismatch: '+relative)
    if (sha(ROOT/'budget-extension-20261110.json') !=
            '008a706e14edb845a78263675ddd7010d309a2e067b3d3c3e3a1c3497c9d618d'
            or sha(ROOT/'recovery-20261110/source.zip') !=
            '364ffdb8c2f78ac6783417c016f0d9c9d0501cbd27d5939608c2648f132eb3de'):
        raise RuntimeError('original recovery source/budget grant changed')
    # Reconstruct the already-reviewed old authority and prove the exact two
    # metadata-only differences. Never write or roll back the shared manifest.
    old=json.loads((RUNTIME/'state/okx_historical/phase_h05_h10/20261109T075201Z/'
        'derivatives-shadow/_primus_metadata/release_manifest.json').read_text())
    old['datasets']=[d for d in old['datasets'] if d['dataset_id']!='okx_eth_coin_derivatives_v1']
    old_bytes=(json.dumps(old,indent=2,sort_keys=True)+'\n').encode()
    current_bytes=(RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()
    if (hashlib.sha256(old_bytes).hexdigest()!=READ_PIN_OLD
            or hashlib.sha256(current_bytes).hexdigest()!=READ_PIN_NEW):
        raise RuntimeError('only the owner-approved exact old/new authority is admitted')
    expected=json.loads(old_bytes)
    next(d for d in expected['datasets'] if d['dataset_id']=='binance_daily_matrix')['audit_sha256']=(
        'c073cca5a2a59265374540932f28a517dbe868a7a1ecdb218ba0a9f7c7080439')
    expected['updated_at']='2026-11-10T01:11:47+00:00'
    if expected!=json.loads(current_bytes):raise RuntimeError('unreviewed manifest differences')
    write_once(RECOVERY/'previous-manifest.json',old_bytes)
    write_once(RECOVERY/'manifest.json',current_bytes)
    with zipfile.ZipFile(ROOT/'recovery-20261110/source.zip') as prior:
        names={n:prior.read(n) for n in prior.namelist()}
    # Amend only read-pin validation and its tests. Preserve the tested frozen
    # normalizer/profile/readers/dependency locks and the original recovery ZIP.
    names['collectors/okx/derivative_batch.py']=(REPO/'collectors/okx/derivative_batch.py').read_bytes()
    names['tests/test_okx_derivative_recovery.py']=(REPO/'tests/test_okx_derivative_recovery.py').read_bytes()
    buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',compression=zipfile.ZIP_DEFLATED) as archive:
        for name,body in sorted(names.items()):
            info=zipfile.ZipInfo(name,(1980,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
            archive.writestr(info,body)
    write_once(RECOVERY/'source.zip',buffer.getvalue())
    write_once(RECOVERY/'bootstrap.py',BOOTSTRAP.encode())
    names=['budget-extension-20261110.json','recovery-20261110/source.zip']
    names+=['manifest-read-pin-20261110/'+n for n in
            ('source.zip','bootstrap.py','previous-manifest.json','manifest.json')]
    pin=dict(status='OWNER_APPROVED_MANIFEST_READ_PIN_20261110',
        approval_reference='Owner explicitly approved 7e556427 to 37e2dcbc read pin and resume; no scope/budget change.',
        original_plan_sha256=ORIGINAL_PLAN,previous_manifest_sha256=READ_PIN_OLD,
        manifest_sha256=READ_PIN_NEW,evidence_sha256={n:sha(ROOT/n) for n in names},
        changed_fields=['/datasets/binance_daily_matrix/audit_sha256','/updated_at'],
        shared_manifest_write=False,scope_changed=False,budget_changed=False)
    write_once(ROOT/'manifest-read-pin-20261110.json',(json.dumps(pin,indent=2,sort_keys=True)+'\n').encode())
    return pin

def command(check,packet,attempt):
    name='primus-hmd-okx-derivatives30-readpin-20261110'+('-check' if check else f'-a{attempt}')
    cmd=['sudo','-n','docker','run','--name',name,'--pull','never','--restart','no',
         '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL',
         '--security-opt','no-new-privileges','--cpus','1' if check else '2',
         '--memory','2g' if check else '4g','--memory-swap','2g' if check else '4g',
         '--pids-limit','128','--tmpfs','/tmp:rw,exec,nosuid,size=768m',
         '--log-driver','local','--log-opt','max-size=16m','--log-opt','max-file=3',
         '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1']
    mounts=[(ROOT,'/output',check),(RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse','/wheelhouse',True)]
    if check:mounts.append((RECOVERY/'check','/check',False))
    else:
        mounts.extend([(RUNTIME/'state/okx_historical','/input',True),(RUNTIME/'storage','/storage',True),
                       (RUNTIME/'state/monitoring','/monitor',True)])
        mounts.extend((Path(p),f'/locks/{i}.lock',False) for i,p in enumerate(packet['locks']))
    for src,dst,ro in mounts:
        cmd+=['--mount',f'type=bind,src={src},dst={dst}'+(',readonly' if ro else '')]
    cmd+=['--entrypoint','python',IMAGE,'-I','-B','/output/manifest-read-pin-20261110/bootstrap.py','check' if check else 'run']
    return cmd,name

def main():
    parser=argparse.ArgumentParser();mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check',action='store_true');mode.add_argument('--run',action='store_true');args=parser.parse_args()
    if (os.getuid()!=1000 or Path.cwd().resolve()!=REPO or
            os.environ.get('PRIMUS_HMD_DERIVATIVES30_RECOVERY_20261110_APPROVED')!='approved' or
            os.environ.get('PRIMUS_HMD_MANIFEST_READ_PIN_20261110_APPROVED')!='approved'):
        raise SystemExit('fixed owner-approved recovery required')
    os.umask(0o027);pin=prepare();packet=json.loads((ROOT/'packet.json').read_text())
    if digest_json(packet)!=ORIGINAL_PLAN:raise RuntimeError('original plan mismatch')
    if args.check:
        (RECOVERY/'check').mkdir(exist_ok=True);cmd,name=command(True,packet,0)
        result=subprocess.run(cmd,capture_output=True,text=True,timeout=300)
        write_once(RECOVERY/'check/test.log',(result.stdout+result.stderr).encode())
        result.check_returncode()
        tests=json.loads((RECOVERY/'check/result.json').read_text())
        if not tests['passed'] or tests['skipped']:raise RuntimeError('matching source tests failed')
        atomic_json(RECOVERY/'tests-pass.json',dict(**tests,grant_sha256=sha(ROOT/'budget-extension-20261110.json'),
            source_sha256=sha(RECOVERY/'source.zip'),read_pin_sha256=sha(ROOT/'manifest-read-pin-20261110.json'),image=IMAGE))
        print(json.dumps(tests),flush=True);return
    tests=json.loads((RECOVERY/'tests-pass.json').read_text())
    if (not tests['passed'] or tests['source_sha256']!=sha(RECOVERY/'source.zip') or
            tests['grant_sha256']!=sha(ROOT/'budget-extension-20261110.json')):raise RuntimeError('matching-source tests required')
    if tests['read_pin_sha256']!=sha(ROOT/'manifest-read-pin-20261110.json'):
        raise RuntimeError('matching read-pin tests required')
    if not (RUNTIME/'releases/maintenance-heartbeat/20261110-container-preserving/deployed.json').exists():
        raise RuntimeError('two maintenance heartbeat fixes must deploy first')
    from collectors.okx.core30 import monitor_health
    from collectors.okx.derivative_batch import output_ledger
    health=monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',dt.datetime.now(dt.timezone.utc).timestamp())
    if not health['healthy']:raise RuntimeError('monitor blocked: '+str(health))
    if shutil.disk_usage(ROOT).free < packet['limits']['free_floor_bytes']+packet['limits']['output_bytes']:
        raise RuntimeError('reserve plus full output cap must fit')
    ledger=output_ledger(ROOT)
    if sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')!=ledger.packet['manifest_sha256']:
        raise RuntimeError('shared authority changed; stop')
    if ledger.state['status']!='STOPPED':raise RuntimeError('only graceful STOPPED may resume')
    if dt.datetime.now(dt.timezone.utc).timestamp()>=ledger.packet['deadline_epoch']:raise RuntimeError('recovery deadline expired')
    for path in packet['locks']:
        with Path(path).open('a') as handle:fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
    attempt=ledger.state['attempts']+1;cmd,name=command(False,packet,attempt)
    atomic_json(ROOT/f'launch-attempt-{attempt}.json',dict(container=name,argv=cmd,
        grant_sha256=sha(ROOT/'budget-extension-20261110.json'),
        read_pin_sha256=sha(ROOT/'manifest-read-pin-20261110.json')))
    print('RESUMING',name,'completed',len(ledger.state['completed']),'priorCPU',ledger.state['cpu_seconds'],flush=True)
    with (ROOT/f'attempt-{attempt}.log').open('xb') as log:result=subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT)
    print('EXIT',result.returncode,flush=True);raise SystemExit(result.returncode)

if __name__=='__main__':main()
