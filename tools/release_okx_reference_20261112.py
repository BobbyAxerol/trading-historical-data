"""One new owner-requested OFFLINE QR release; never reuse Q network quota."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
JOB=RUNTIME/'state/okx_historical/phase_reference_release/20261112-QR-v1'
PRIOR='c4bb04619848eab6a2506388b66c012290fb83c7e1deec0015b4bb90500e504d'
POLICY='40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
UNIT='primus-hmd-reference-qr-20261112'
sys.path.insert(0,str(REPO))
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.core30 import monitor_health
from collectors.okx.reference_release import Q_RESULT,Q_REGISTRATION
import time


def main():
    parser=argparse.ArgumentParser();group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    assert os.getuid()==1000 and Path.cwd().resolve()==REPO,'exact Bobby checkout required'
    assert subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion'
    assert not JOB.exists(),'one QR registration consumed; no automatic retry'
    assert sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==PRIOR,'new QR prior drift; no automatic repin'
    assert sha('/etc/primus-hmd-volume/policy.json')==POLICY,'volume policy drift'
    assert monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']
    q=RUNTIME/'state/okx_historical/phase_reference_q/20261112-v1/resume-r1'
    assert sha(q/'result.json')==Q_RESULT and sha(q/'registration.json')==Q_REGISTRATION
    inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',
        'primus-hmd-reference-q-20261112-v1-r1'],text=True,timeout=20))[0]
    assert inspected['Id']=='bbf749ada138d849d1bbbd3a51d1d4f83b4786ba089a26d024ec53950c24316b'
    assert inspected['State']['Status']=='exited' and inspected['State']['ExitCode']==0 and not inspected['State']['OOMKilled']
    guard=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    assert guard['status']=='ACTIVE_BINDINGS_VERIFIED'
    if args.check:
        print(json.dumps(dict(status='QR_READ_ONLY_PREFLIGHT_PASS',prior_sha256=PRIOR,
            network_requests=0,one_use_job=str(JOB),limits=dict(cpu=1,ram_gib=1,wall_seconds=900,
            aggregate_cpu_seconds=600,metadata_mib=256))));return
    assert os.getenv('PRIMUS_HMD_REFERENCE_RELEASE_20261112_APPROVED')=='approved','exact QR request required'
    assert '/primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text(), 'normal primus-build slot required'
    os.umask(0o027);JOB.mkdir(parents=True,exist_ok=False)
    source=JOB/'source';source.mkdir();names=[]
    for folder in ('loaders','primus','collectors/okx','tests','configs'):
        names += [p for p in (REPO/folder).rglob('*') if p.is_file() and p.suffix in {'.py','.json'}]
    names += [REPO/n for n in ('data_loader.py','storage_manifest.py','pyproject.toml','README.md',
        'requirements-build.lock','collectors/__init__.py','collectors/common/__init__.py',
        'collectors/common/storage_manifest.py','tools/reference_release_worker.py',
        'tools/reference_release_smoke.py','tools/release_okx_reference_20261112.py')]
    pins={}
    for origin in sorted(set(names)):
        assert not origin.is_symlink(),'source symlink'
        relative=str(origin.relative_to(REPO));body=origin.read_bytes()
        target=source/relative;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
        pins[relative]=hashlib.sha256(body).hexdigest()
    assert sum(p.stat().st_size for p in source.rglob('*') if p.is_file())<16*1024**2
    atomic_json(JOB/'registration.json',dict(status='OWNER_REQUESTED_ONE_OFFLINE_REFERENCE_RELEASE',
        prior_sha256=PRIOR,policy_sha256=POLICY,q_result_sha256=Q_RESULT,q_registration_sha256=Q_REGISTRATION,
        source_sha256=pins,head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        dirty_source=True,unit=UNIT,network_requests=0,prior_Q_budget_reset=False,
        limits=dict(wall_seconds=900,cpu_seconds=600,metadata_bytes=256*1024**2)))
    cmd=['sudo','-n','systemd-run','--unit='+UNIT,'--wait','--pipe','--collect','--uid=1000','--gid=1000',
        '--working-directory='+str(source),'--property=Slice=primus-build.slice',
        '--property=CPUQuota=100%','--property=MemoryHigh=768M','--property=MemoryMax=1G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec=900',
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=ReadOnlyPaths='+str(REPO),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B',str(source/'tools/reference_release_worker.py')]
    atomic_json(JOB/'launch-argv.json',cmd)
    result=subprocess.run(cmd,timeout=920)
    raise SystemExit(result.returncode)


if __name__=='__main__':main()
