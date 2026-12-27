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
ORIGINAL=RUNTIME/'state/okx_historical/phase_reference_release/20261112-QR-v1'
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
    group.add_argument('--resume-approved',action='store_true')
    group.add_argument('--check-recovery',action='store_true')
    args=parser.parse_args()
    recovery=args.resume_approved or args.check_recovery
    job=ORIGINAL.parent/'20261112-QR-v1-r1' if recovery else ORIGINAL
    unit=UNIT+'-r1' if recovery else UNIT
    wall=899 if recovery else 900
    cpu=599 if recovery else 600
    assert os.getuid()==1000 and Path.cwd().resolve()==REPO,'exact Bobby checkout required'
    assert subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion'
    assert not job.exists(),'one QR registration consumed; no automatic retry'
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
    if args.check or args.check_recovery:
        print(json.dumps(dict(status='QR_READ_ONLY_PREFLIGHT_PASS',prior_sha256=PRIOR,
            network_requests=0,one_use_job=str(job),limits=dict(cpu=1,ram_gib=1,wall_seconds=wall,
            remaining_cpu_seconds=cpu,aggregate_cpu_seconds=600,metadata_mib=256))));return
    approval='PRIMUS_HMD_REFERENCE_QR_R1_20261112_APPROVED' if recovery else 'PRIMUS_HMD_REFERENCE_RELEASE_20261112_APPROVED'
    assert os.getenv(approval)=='approved','exact QR request/recovery required'
    assert '/primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text(), 'normal primus-build slot required'
    previous={}
    if recovery:
        original=json.loads((ORIGINAL/'registration.json').read_text())
        assert original['prior_sha256']==PRIOR and original['unit']==UNIT
        assert original['limits']==dict(wall_seconds=900,cpu_seconds=600,metadata_bytes=256*1024**2)
        assert all(sha(ORIGINAL/'source'/n)==h for n,h in original['source_sha256'].items())
        assert all(not (ORIGINAL/n).exists() for n in ('backend','wheel','installed','shadow','audit.json','publication.json'))
        journal=subprocess.check_output(['sudo','-n','journalctl','-u',UNIT+'.service',
            '--no-pager','-o','short-iso','--since','2026-11-12 01:55:00 UTC',
            '--until','2026-11-12 01:56:00 UTC'],text=True,timeout=20)
        assert 'status=1/FAILURE' in journal and 'Failed with result' in journal
        evidence=dict(status='BOOTSTRAP_FAILURE_RETAINED_BEFORE_BUILD_AUDIT_PUBLICATION',
            original_registration_sha256=sha(ORIGINAL/'registration.json'),
            original_launch_sha256=sha(ORIGINAL/'launch-argv.json'),original_source_unchanged=True,
            manifest_sha256=PRIOR,manifest_unchanged=True,no_work_artifacts=True,
            failure='PermissionError reading /proc/1/ns/net; original systemd-run exit1',
            journal=journal,charged_cpu_seconds=1,charged_wall_seconds=1,
            charge_basis='Conservative ceil of observed bootstrap CPU176ms/runtime182ms',
            recovery_approved_once=True)
        receipt=ORIGINAL/'bootstrap-failure-attestation.json'
        assert not receipt.exists(),'recovery registration already consumed'
        atomic_json(receipt,evidence)
        previous=dict(job=str(ORIGINAL),receipt_sha256=sha(receipt),
            registration_sha256=sha(ORIGINAL/'registration.json'),cpu_seconds=1,wall_seconds=1)
    os.umask(0o027);job.mkdir(parents=True,exist_ok=False)
    source=job/'source';source.mkdir();names=[]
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
    atomic_json(job/'registration.json',dict(status='OWNER_APPROVED_ONE_OFFLINE_QR_RECOVERY' if recovery else 'OWNER_REQUESTED_ONE_OFFLINE_REFERENCE_RELEASE',
        prior_sha256=PRIOR,policy_sha256=POLICY,q_result_sha256=Q_RESULT,q_registration_sha256=Q_REGISTRATION,
        source_sha256=pins,head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        dirty_source=True,unit=unit,network_requests=0,prior_Q_budget_reset=False,previous=previous,
        host_network_namespace=os.readlink('/proc/self/ns/net'),
        limits=dict(wall_seconds=wall,cpu_seconds=cpu,metadata_bytes=256*1024**2)))
    cmd=['sudo','-n','systemd-run','--unit='+unit,'--wait','--pipe','--collect','--uid=1000','--gid=1000',
        '--working-directory='+str(source),'--property=Slice=primus-build.slice',
        '--property=CPUQuota=100%','--property=MemoryHigh=768M','--property=MemoryMax=1G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(wall),
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=ReadOnlyPaths='+str(REPO),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B',str(source/'tools/reference_release_worker.py')]
    atomic_json(job/'launch-argv.json',cmd)
    result=subprocess.run(cmd,timeout=wall+20)
    raise SystemExit(result.returncode)


if __name__=='__main__':main()
