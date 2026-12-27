"""Owner-approved Nov10 transaction. Each stage is receipt-backed/fail-closed.

No generic batch/host command execution interface. Production pause is exactly
one verified child SIGINT, never a Docker stop/kill/pause or a ledger edit.
"""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
ART = RUNTIME/'state/volume_migration/20261110/checkpoint-first'
CONTAINER = 'primus-hmd-okx-derivatives30-readpin-20261110-a2'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
ZIP_SHA = 'e4a7163af771de4e890fb306bb23d4faacca2308d9314d57589454cf48f7a2cd'
sys.path.insert(0, str(REPO))
from collectors.okx.numeric_archive import sha, atomic_json


def stamp(): return dt.datetime.now(dt.timezone.utc).isoformat()


def docker(*args):
    return subprocess.check_output(['sudo','-n','docker',*args], text=True, timeout=20)


def inspect_container(name=CONTAINER):
    return json.loads(docker('inspect',name))[0]


def once(path, data):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.read_bytes() != data: raise RuntimeError('immutable artifact differs: '+str(path))
    else:
        with path.open('xb') as stream:
            stream.write(data); stream.flush(); os.fsync(stream.fileno())


def cgroup_cpu(pid):
    rel = next(line.split(':',2)[2] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines()
               if line.startswith('0::'))
    path = Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat'
    return int(dict(line.split() for line in path.read_text().splitlines())['usage_usec'])/1e6


CHECK = r'''
import hashlib,json,pathlib,resource,subprocess,sys,venv,zipfile
art=pathlib.Path('/artifact')
expected=json.loads((art/'source.json').read_text())
payload=art/'source.zip'
assert hashlib.sha256(payload.read_bytes()).hexdigest()==expected['sha256']
source=pathlib.Path('/tmp/reviewed');source.mkdir()
with zipfile.ZipFile(payload) as z:
    for name in z.namelist():
        p=pathlib.Path(name)
        assert not p.is_absolute() and '..' not in p.parts
        target=source/p;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(z.read(name))
venv.EnvBuilder(with_pip=True).create('/tmp/test-env')
python='/tmp/test-env/bin/python'
subprocess.run([python,'-m','pip','install','--no-index','--no-cache-dir','--disable-pip-version-check',
    '--find-links','/wheelhouse','--require-hashes','-r',str(source/'requirements-reader.lock'),
    '-r',str(source/'requirements-build.lock')],check=True,timeout=180)
program="""import sys;sys.path.insert(0,'/tmp/reviewed')
import unittest,json
names=['tests.test_okx_derivative_batch','tests.test_okx_derivative_books','tests.test_okx_core30',
       'tests.test_okx_derivative_recovery','tests.test_okx_checkpoint_pause']
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(names))
passed=r.wasSuccessful() and not r.skipped
open('/artifact/tests.json','x').write(json.dumps(dict(passed=passed,tests=r.testsRun,
    failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
sys.exit(0 if passed else 1)
"""
subprocess.run([python,'-I','-B','-c',program],check=True,timeout=300)
'''


def prepare_tests():
    source = ROOT/'manifest-read-pin-20261110/source.zip'
    if sha(source) != ZIP_SHA: raise RuntimeError('frozen worker source changed')
    from tools.resume_okx_derivatives30_20261110 import BOOTSTRAP
    if (ROOT/'manifest-read-pin-20261110/bootstrap.py').read_bytes() != BOOTSTRAP.encode():
        raise RuntimeError('test must use the exact running bootstrap finally')
    with zipfile.ZipFile(source) as archive:
        names = {n:archive.read(n) for n in archive.namelist()}
    for name in ('tests/test_okx_checkpoint_pause.py','tools/resume_okx_derivatives30_20261110.py'):
        names[name] = (REPO/name).read_bytes()
    stream = io.BytesIO()
    with zipfile.ZipFile(stream,'w',compression=zipfile.ZIP_DEFLATED) as archive:
        for name,body in sorted(names.items()):
            info = zipfile.ZipInfo(name,(1980,1,1,0,0,0)); info.compress_type=zipfile.ZIP_DEFLATED
            archive.writestr(info,body)
    once(ART/'source.zip',stream.getvalue())
    once(ART/'source.json',(json.dumps(dict(sha256=sha(ART/'source.zip'),
        frozen_zip_sha256=ZIP_SHA, controller_sha256=sha(Path(__file__)),
        pause_tests_sha256=sha(REPO/'tests/test_okx_checkpoint_pause.py')),sort_keys=True)+'\n').encode())
    once(ART/'check.py',CHECK.encode())


def check():
    prepare_tests()
    name = 'primus-hmd-checkpoint-pause-test-20261110'
    argv = ['sudo','-n','docker','run','-d','--name',name,'--pull','never','--restart','no',
        '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','1g','--memory-swap','1g',
        '--pids-limit','128','--tmpfs','/tmp:rw,exec,nosuid,size=768m',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={ART},dst=/artifact',
        '--mount',f'type=bind,src={RUNTIME}/releases/okx-core30/20261109T055910Z/wheelhouse,dst=/wheelhouse,readonly',
        '--entrypoint','python',IMAGE,'-I','-B','/artifact/check.py']
    subprocess.run(argv,check=True,timeout=30)
    began = time.monotonic(); cpu = 0
    while True:
        info = inspect_container(name)
        if not info['State']['Running']: break
        cpu = cgroup_cpu(info['State']['Pid'])
        if time.monotonic()-began > 600 or cpu > 300:
            # Terminate ONLY the isolated test fixture on its approved bound.
            docker('stop','--timeout','0',name)
            raise RuntimeError('isolated fixture resource bound; retained failure')
        if sum(p.stat().st_size for p in ART.rglob('*') if p.is_file()) > 64*1024**2:
            docker('stop','--timeout','0',name)
            raise RuntimeError('isolated fixture output bound')
        time.sleep(1)
    once(ART/'test.log',docker('logs',name).encode())
    result = json.loads((ART/'tests.json').read_text()) if (ART/'tests.json').exists() else {}
    if info['State']['ExitCode'] or not result.get('passed') or result.get('skipped'):
        raise RuntimeError('pause tests failed; inspect retained test.log')
    atomic_json(ART/'tests-pass.json',dict(**result,source_sha256=sha(ART/'source.zip'),
        frozen_zip_sha256=ZIP_SHA,controller_sha256=sha(Path(__file__)),
        elapsed_seconds=time.monotonic()-began,observed_cpu_seconds=cpu,image=IMAGE,at=stamp()))
    print(json.dumps(result),flush=True)


def pause():
    if os.getuid()!=0: raise RuntimeError('scoped host process inspection needs root')
    checks=json.loads((ART/'tests-pass.json').read_text())
    if (not checks['passed'] or checks['frozen_zip_sha256']!=ZIP_SHA
            or checks['controller_sha256']!=sha(Path(__file__))
            or checks['source_sha256']!=sha(ART/'source.zip')):
        raise RuntimeError('matching reviewed controller/worker tests required')
    if (ART/'pause-intent.json').exists(): raise RuntimeError('pause intent consumed; investigate, never signal twice')
    info=inspect_container()
    if (info['Image']!=IMAGE or info['State']['Status']!='running'
            or info['State']['StartedAt']!='2026-11-10T09:32:35.997393019Z'
            or info['RestartCount'] or info['State']['OOMKilled']):
        raise RuntimeError('exact healthy attempt2 identity required')
    from collectors.okx.derivative_batch import output_ledger,verified_day
    ledger=output_ledger(ROOT,active_attempt=2)
    if ledger.state['status']!='RUNNING' or ledger.state['attempts']!=2:
        raise RuntimeError('only running attempt2 may be paused')
    parent=info['State']['Pid']
    children=Path(f'/proc/{parent}/task/{parent}/children').read_text().split()
    if len(children)!=1: raise RuntimeError('unique worker child required')
    child=int(children[0]); cmd=Path(f'/proc/{child}/cmdline').read_bytes().split(b'\0')
    expected=b"import sys;sys.path.insert(0,'/tmp/reviewed');from collectors.okx.derivative_batch import run_batch;run_batch('/output',attempt=2)"
    if cmd[:4]!=[b'/tmp/batch-env/bin/python',b'-I',b'-B',b'-c'] or cmd[4]!=expected:
        raise RuntimeError('worker command mismatch')
    if Path(f'/proc/{parent}/cgroup').read_bytes()!=Path(f'/proc/{child}/cgroup').read_bytes():
        raise RuntimeError('child cgroup mismatch')
    status=dict(line.split(':',1) for line in Path(f'/proc/{child}/status').read_text().splitlines() if ':' in line)
    if (int(status['PPid'])!=parent or int(status['Uid'].split()[0])!=1000
            or int(status['SigIgn'].strip(),16)&(1<<(signal.SIGINT-1))):
        raise RuntimeError('child owner/parent/SIGINT handler mismatch')
    before=dict(ledger.state); observed_cpu=cgroup_cpu(parent)
    once(ART/'prior-running-ledger.json',(ROOT/'ledger.json').read_bytes())
    with os.fdopen(os.pidfd_open(child), 'rb', closefd=True) as pidfd:
        once(ART/'pause-intent.json',(json.dumps(dict(at=stamp(),container=CONTAINER,
            container_id=info['Id'],image=IMAGE,parent_pid=parent,child_pid=child,
            observed_cgroup_cpu_seconds=observed_cpu,reason='OWNER_APPROVED_VOLUME_MIGRATION',
            tests_sha256=sha(ART/'tests-pass.json')),sort_keys=True)+'\n').encode())
        signal.pidfd_send_signal(pidfd.fileno(),signal.SIGINT)
    began=time.monotonic()
    while time.monotonic()-began < 300:
        info=inspect_container()
        if not info['State']['Running']: break
        time.sleep(1)
    if info['State']['Running']: raise RuntimeError('not settled within300s; no signal escalation/copy')
    receipt=json.loads((ROOT/'attempt-result.json').read_text()); ledger=output_ledger(ROOT)
    if (info['State']['OOMKilled'] or ledger.state['status']!='STOPPED'
            or receipt.get('attempt')!=2 or receipt.get('success') is not False
            or 'KeyboardInterrupt' not in receipt.get('error','')
            or ledger.state['expanded_bytes']!=receipt['expanded_bytes']
            or ledger.state['cpu_seconds']<before['cpu_seconds']+observed_cpu-1
            or ledger.state['wall_seconds']<=before['wall_seconds']):
        raise RuntimeError('unclean/mismatched pause receipt; no copy/reset')
    inputs={x['product']+'-'+x['day']:x for x in ledger.packet['inputs']}
    for key,prior in ledger.state['completed'].items():
        verified_day(ROOT/'days'/key,inputs[key],prior['receipt_sha256'],prior['qualification_sha256'])
    once(ART/'settled-ledger.json',(ROOT/'ledger.json').read_bytes())
    once(ART/'settled-attempt-result.json',(ROOT/'attempt-result.json').read_bytes())
    atomic_json(ART/'pause-settled.json',dict(status='PAUSE_SETTLED',at=stamp(),
        container=CONTAINER,container_id=info['Id'],exit_code=info['State']['ExitCode'],
        batch_locks_released_by_process_exit=True,completed=len(ledger.state['completed']),
        settled_ledger_sha256=sha(ART/'settled-ledger.json'),
        settled_attempt_sha256=sha(ART/'settled-attempt-result.json'),
        cpu_seconds=ledger.state['cpu_seconds'],wall_seconds=ledger.state['wall_seconds'],
        expanded_bytes=ledger.state['expanded_bytes'],wait_seconds=time.monotonic()-began,
        retained_partials=True,raw_deleted=0))
    print((ART/'pause-settled.json').read_text(),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check',action='store_true');mode.add_argument('--pause',action='store_true')
    args=parser.parse_args()
    if os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('exact owner-approved checkpoint/volume packet required')
    if Path.cwd().resolve()!=REPO: raise SystemExit('fixed project checkout required')
    os.umask(0o027)
    check() if args.check else pause()


if __name__=='__main__': main()
