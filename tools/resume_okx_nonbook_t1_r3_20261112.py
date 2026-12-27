"""Exact ONE owner-approved R3; normal regression BEFORE the90-minute activation."""
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

from tools.run_okx_nonbook_t1_20261112 import (REPO,RUNTIME,S1,OUTPUT,NAME,IMAGE,MANIFEST,
    POLICY,IDENTITY,LEASES,SOURCES as BASE_SOURCES)
from collectors.okx.history_ingest import encoded
from collectors.okx.numeric_archive import sha,atomic_json,sync_dir
from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_recovery import PINS
from collectors.okx.nonbook_deadline import amendment_sha
from collectors.okx.nonbook_r3 import (PRIOR_CPU,R2_CID,amendment,observe_terminal,
    review_terminal,require_authority,r3_cmd,unused)
from collectors.okx.nonbook_t1 import require

SOURCES=[*BASE_SOURCES,*[f'collectors/okx/{n}.py' for n in ('nonbook_deadline','nonbook_recovery',
    'nonbook_resume','nonbook_r2','nonbook_precision_resume','nonbook_r3')],
    'tools/nonbook_t1_r3_worker.py','tools/resume_okx_nonbook_t1_r3_20261112.py',
    'tools/okx_nonbook_t1_status.py']
TESTS=['tests.'+n for n in ('test_okx_nonbook_precision','test_okx_nonbook_precision_resume',
    'test_okx_nonbook_acceptance','test_okx_nonbook_reader','test_okx_history_operations',
    'test_okx_nonbook_contract','test_okx_history_snapshot','test_okx_nonbook_archive',
    'test_okx_history_ingest','test_okx_history_storage','test_okx_history_batching','test_okx_core_history',
    'test_okx_reference_reader','test_okx_reference_release','test_okx_snapshot_catalog','test_okx_supplement_plan',
    'test_okx_supplement_s1','test_storage_manifest','test_data_loader_parquet','test_okx_nonbook_t1',
    'test_okx_nonbook_transport','test_okx_nonbook_archive_plan','test_okx_nonbook_recovery',
    'test_okx_nonbook_resume','test_okx_nonbook_status','test_okx_nonbook_deadline','test_okx_nonbook_r2',
    'test_okx_core30','test_okx_nonbook_r3')]
# Pin additive acceptance/readers as well as every file frozen into the worker.
VERIFIED=list(dict.fromkeys([*SOURCES,*[f'collectors/okx/{n}.py' for n in
    ('nonbook_acceptance','history_operations','history_snapshot')],
    'loaders/okx_nonbook.py','loaders/okx_nonbook_schema.py']))


def hash_files(names):return {n:sha(REPO/n) for n in names}


def regression():
    before=hash_files(VERIFIED)
    test_hashes=hash_files([n.replace('.','/')+'.py' for n in TESTS])
    command=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python',
        '-B','-m','unittest',*TESTS]
    tested=subprocess.run(command,text=True,capture_output=True,timeout=600)
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr)
    tested.check_returncode()
    require(before==hash_files(VERIFIED) and test_hashes==hash_files(test_hashes),'T1_R3_TESTED_SOURCE_DRIFT')
    return before,dict(command=command,returncode=0,stdout=tested.stdout,stderr=tested.stderr,
        test_sha256=test_hashes,verified_source_sha256=before)


def locked(stack):
    for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
        handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)


def bundle(pins):
    data=io.BytesIO()
    with zipfile.ZipFile(data,'w',zipfile.ZIP_DEFLATED) as archive:
        for name in SOURCES:
            path=REPO/name
            require(path.resolve()==path and path.stat().st_size<=1024**2,'T1_R3_SAFE_SOURCE')
            raw=path.read_bytes()
            require(hashlib.sha256(raw).hexdigest()==pins[name],'T1_R3_FROZEN_SOURCE_DRIFT')
            archive.writestr(name,raw)
    require(data.tell()<=4*1024**2,'T1_R3_SOURCE_ZIP_CAP')
    return data.getvalue()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check',action='store_true');modes.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'T1_R3_EXACT_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()==
        'feat/option-ingestion','T1_R3_BRANCH')
    if args.run_approved:require(os.environ.get('PRIMUS_HMD_T1_R3_20261112_APPROVED')=='approved','T1_R3_OWNER_GRANT')
    unused(OUTPUT)
    require(sha(OUTPUT/'registration.json')==PINS['registration.json'],'T1_R3_ORIGINAL_PIN')
    old=json.loads((OUTPUT/'registration.json').read_bytes());last=0
    def observation():
        item=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',R2_CID],text=True,timeout=20))[0]
        return observe_terminal(item)
    observed=observation()
    def guard(force=False):
        nonlocal last
        if not force and time.monotonic()-last<1:return
        require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==old['manifest_sha256']==MANIFEST
            and sha('/etc/primus-hmd-volume/policy.json')==old['policy_sha256']==POLICY
            and sha(IDENTITY)==old['identity_sha256'] and OUTPUT.stat().st_dev==old['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==old['clock_domain']
            and monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'T1_R3_AUTHORITY_MOUNT_CLOCK_FRESH_MONITOR')
        for path,floor in ((OUTPUT,305),(RUNTIME/'logs',105)):
            st=os.statvfs(path)
            require(st.f_bavail*st.f_frsize>=floor*1024**3 and st.f_favail>=100000,'T1_R3_DISK_INODE_FLOOR')
        require(sum(p.stat().st_size for p in OUTPUT.rglob('*') if p.is_file())<
            12*1024**3-512*1024**2,'T1_R3_ALL_OUTPUT_RESERVE')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=
            4*1024**3,'T1_R3_HOST_MEMORY_FLOOR')
        last=time.monotonic()
    guard(True)
    def mount_guard():
        mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
            '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
        require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','T1_R3_ACTIVE_VOLUME')
    mount_guard()
    with ExitStack() as stack:
        locked(stack);actual=review_terminal(OUTPUT,old,guard=guard)
    if args.check:
        print(json.dumps(dict(status='T1_R3_READ_ONLY_PREFLIGHT_PASS',review=actual,
            reusable_files=87,cpu_seconds_remaining=5000-PRIOR_CPU,runtime_writes=0)));return
    # No runtime authority file or activation clock exists before this full pass.
    verified,test_receipt=regression()
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    guard(True);mount_guard();require(observation()==observed,'T1_R3_TERMINAL_DRIFT')
    with ExitStack() as stack:
        locked(stack);unused(OUTPUT)
        require(review_terminal(OUTPUT,old,guard=guard)==actual,'T1_R3_REVIEW_DRIFT')
        require(verified==hash_files(VERIFIED),'T1_R3_VERIFIED_SOURCE_DRIFT')
        raw=bundle(verified);document=amendment(time.time())
        registration=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R3',review=actual,image=IMAGE,
            source_sha256={n:verified[n] for n in SOURCES},source_zip_sha256=hashlib.sha256(raw).hexdigest(),
            deadline_epoch=document['deadline_epoch'],original_deadline_epoch=old['deadline_epoch'],
            deadline_amendment=document,deadline_amendment_sha256=amendment_sha(document),
            prior_cpu_seconds_charged=PRIOR_CPU,old_budgets_reset=False,raw_deleted=0,
            r2_container_observation=observed,registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),
            head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=subprocess.run(['git','diff','--quiet','HEAD','--',*VERIFIED]).returncode!=0,
            test_receipt=test_receipt)
        require_authority(registration,old,now=time.time())
        os.umask(0o027)
        for filename,payload in (('deadline-amendment.json',encoded(document)),('source.zip',raw),
                ('registration.json',encoded(registration))):
            with (OUTPUT/('recovery-r3-'+filename)).open('xb') as stream:
                stream.write(payload);stream.flush();os.fsync(stream.fileno())
            sync_dir(OUTPUT)
    # Host releases locks before detached child acquires the same five locks.
    name=NAME+'-r3'
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',name,'--restart','no','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory','2g',
        '--memory-swap','2g','--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=1m','--log-opt','max-file=2','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={OUTPUT},dst=/output','--mount',f'type=bind,src={S1},dst=/s1,readonly',
        '--mount',f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount',f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/locks,dst=/locks',
        '--mount',f'type=bind,src={IDENTITY},dst=/identity.json,readonly',
        '--mount','type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly']
    for i,path in enumerate(LEASES):argv+=['--mount',f'type=bind,src={path},dst=/lease-{i}.lock']
    argv+=['--entrypoint','python',IMAGE,*r3_cmd(registration['source_zip_sha256'])]
    atomic_json(OUTPUT/'recovery-r3-argv.json',argv)
    cid=subprocess.check_output(argv,text=True,timeout=45).strip()
    atomic_json(OUTPUT/'recovery-r3-launch.json',dict(container_id=cid,name=name,restart=False))
    print(json.dumps(dict(status='STARTED_ONE_T1_R3_ORIGINAL_QUOTA_90MIN',
        deadline_epoch=document['deadline_epoch'],container_id=cid,output=str(OUTPUT))))


if __name__=='__main__':main()
