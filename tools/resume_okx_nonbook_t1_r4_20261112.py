"""ONE approved R4; optional finite wait never stops R3 or starts the R4 clock."""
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

from tools.run_okx_nonbook_t1_20261112 import REPO,RUNTIME,S1,OUTPUT,NAME,IMAGE,MANIFEST,POLICY,IDENTITY,LEASES
from tools.resume_okx_nonbook_t1_r3_20261112 import SOURCES as R3_SOURCES, TESTS as R3_TESTS, VERIFIED as R3_VERIFIED
from collectors.okx.history_ingest import encoded
from collectors.okx.numeric_archive import sha,atomic_json,sync_dir
from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_completion import PINS,R3_ID,observation
from collectors.okx.nonbook_deadline import amendment_sha
from collectors.okx.nonbook_r4 import (TOTAL_CPU,amendment,observe_terminal,
    review_terminal,require_authority,r4_cmd,unused)
from collectors.okx.nonbook_t1 import require

SOURCES=list(dict.fromkeys([*R3_SOURCES,'collectors/okx/nonbook_completion.py',
    'collectors/okx/nonbook_r4.py','tools/nonbook_t1_r4_worker.py',
    'tools/resume_okx_nonbook_t1_r4_20261112.py']))
TESTS=[*R3_TESTS,'tests.test_okx_nonbook_completion','tests.test_okx_nonbook_r4',
    'tests.test_okx_nonbook_r4_sqlite']
VERIFIED=list(dict.fromkeys([*R3_VERIFIED,*SOURCES]))


def hash_files(names):return {n:sha(REPO/n) for n in names}


def regression():
    before=hash_files(VERIFIED)
    test_hashes=hash_files([n.replace('.','/')+'.py' for n in TESTS])
    command=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python',
        '-B','-m','unittest',*TESTS]
    tested=subprocess.run(command,text=True,capture_output=True,timeout=600)
    print(tested.stdout,end='',flush=True);print(tested.stderr,end='',file=sys.stderr,flush=True)
    tested.check_returncode()
    require(before==hash_files(VERIFIED) and test_hashes==hash_files(test_hashes),'T1_R4_TESTED_SOURCE_DRIFT')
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
            require(path.resolve()==path and path.stat().st_size<=1024**2,'T1_R4_SAFE_SOURCE')
            raw=path.read_bytes()
            require(hashlib.sha256(raw).hexdigest()==pins[name],'T1_R4_FROZEN_SOURCE_DRIFT')
            archive.writestr(name,raw)
    require(data.tell()<=4*1024**2,'T1_R4_SOURCE_ZIP_CAP')
    return data.getvalue()


def settled_observation(*,wait,clock=time.time,sleep=time.sleep,inspect=None):
    """Finite metadata wait only. No locks/test slot/deadline grant held here."""
    require(sha(OUTPUT/'recovery-r3-registration.json')==PINS['recovery-r3-registration.json'],
        'T1_R4_PINNED_R3_REGISTRATION')
    reg=json.loads((OUTPUT/'recovery-r3-registration.json').read_bytes())
    end=reg['deadline_epoch']+60
    if inspect is None:
        def inspect():
            return json.loads(subprocess.check_output(
                ['sudo','-n','docker','inspect',R3_ID],text=True,timeout=20))[0]
    while True:
        doc=inspect();actual=observation(doc)
        if actual['running']:
            if not wait:return None
            require(clock()<end and not actual['oom_killed'],'T1_R4_WAIT_EXPIRED_OR_UNCLEAN_R3')
            print(json.dumps(dict(status='WAIT_R3_NO_STOP_NO_R4_ACTIVATION',
                wait_deadline_epoch=end,container_id=R3_ID)),flush=True)
            sleep(min(30,max(0,end-clock())));continue
        if actual['exit_code']==0 and actual['oom_killed'] is False:
            from collectors.okx.nonbook_completion import inspect_completion
            ready=inspect_completion(OUTPUT,actual,now=clock(),guard=lambda:None)
            require(ready['status']=='READY_FOR_BOUNDED_ACCEPTANCE_NOT_YET_ACCEPTED',
                'T1_R4_STOPPED_SUCCESS_NOT_COMPLETE')
            print(json.dumps(dict(status='ALL248_CLEAN_NO_R4_NEEDED',next_gate=ready['next_gate'])),flush=True)
            return 'complete'
        return observe_terminal(doc)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check',action='store_true');modes.add_argument('--run-approved',action='store_true')
    parser.add_argument('--wait-for-r3',action='store_true')
    parser.add_argument('--sqlite-repair',action='store_true',help='separately approved exact R3 SQLite failure only')
    args=parser.parse_args()
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'T1_R4_EXACT_BOBBY_CHECKOUT')
    require(not args.wait_for_r3 or args.run_approved,'T1_R4_WAIT_REQUIRES_OWNER_GRANT')
    require(not (args.sqlite_repair and args.wait_for_r3),'T1_R4_SQLITE_SETTLED_ONLY')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()==
        'feat/option-ingestion','T1_R4_BRANCH')
    if args.run_approved:require(os.environ.get('PRIMUS_HMD_T1_R4_20261112_APPROVED')=='approved','T1_R4_OWNER_GRANT')
    if args.run_approved and args.sqlite_repair:
        require(os.environ.get('PRIMUS_HMD_T1_R4_SQLITE_20261112_APPROVED')=='approved',
            'T1_R4_SQLITE_SEPARATE_OWNER_GRANT')
    unused(OUTPUT)
    require(sha(OUTPUT/'registration.json')==PINS['registration.json'],'T1_R4_ORIGINAL_PIN')
    old=json.loads((OUTPUT/'registration.json').read_bytes());last=0
    def guard(force=False):
        nonlocal last
        if not force and time.monotonic()-last<1:return
        require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==old['manifest_sha256']==MANIFEST
            and sha('/etc/primus-hmd-volume/policy.json')==old['policy_sha256']==POLICY
            and sha(IDENTITY)==old['identity_sha256'] and OUTPUT.stat().st_dev==old['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==old['clock_domain']
            and monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'T1_R4_AUTHORITY_MOUNT_CLOCK_FRESH_MONITOR')
        for path,floor in ((OUTPUT,305),(RUNTIME/'logs',105)):
            st=os.statvfs(path)
            require(st.f_bavail*st.f_frsize>=floor*1024**3 and st.f_favail>=100000,'T1_R4_DISK_INODE_FLOOR')
        require(sum(p.stat().st_size for p in OUTPUT.rglob('*') if p.is_file())<
            12*1024**3-512*1024**2,'T1_R4_ALL_OUTPUT_RESERVE')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=
            4*1024**3,'T1_R4_HOST_MEMORY_FLOOR')
        last=time.monotonic()
    def mount_guard():
        mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
            '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
        require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','T1_R4_ACTIVE_VOLUME')
    guard(True);mount_guard()
    if args.check:
        observed=settled_observation(wait=False)
        if observed is None:
            print(json.dumps(dict(status='WAIT_R3_RUNNING_R4_NOT_ACTIVATED',runtime_writes=0)));return
        if observed=='complete':return
        with ExitStack() as stack:
            locked(stack);actual=review_terminal(OUTPUT,old,observed,guard=guard,sqlite_repair=args.sqlite_repair)
        print(json.dumps(dict(status='T1_R4_READ_ONLY_PREFLIGHT_PASS',review=actual,
            cpu_seconds_remaining=TOTAL_CPU-actual['prior_cpu_seconds_charged'],runtime_writes=0)));return
    # Normal regression may run while R3 writes; no live-store acceptance scan.
    # Neither test-slot waiting nor R3 waiting starts the FIVE-hour R4 clock.
    verified,test_receipt=regression()
    observed=settled_observation(wait=args.wait_for_r3)
    if observed=='complete':return
    require(observed is not None,'T1_R4_R3_STILL_RUNNING_NO_ACTIVATION')
    guard(True);mount_guard()
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    with ExitStack() as stack:
        locked(stack);unused(OUTPUT)
        actual=review_terminal(OUTPUT,old,observed,guard=guard,sqlite_repair=args.sqlite_repair)
        require(settled_observation(wait=False)==observed,'T1_R4_TERMINAL_DRIFT')
        require(verified==hash_files(VERIFIED),'T1_R4_VERIFIED_SOURCE_DRIFT')
        raw=bundle(verified);document=amendment(time.time(),actual)
        registration=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R4',review=actual,image=IMAGE,
            source_sha256={n:verified[n] for n in SOURCES},source_zip_sha256=hashlib.sha256(raw).hexdigest(),
            deadline_epoch=document['deadline_epoch'],original_deadline_epoch=old['deadline_epoch'],
            deadline_amendment=document,deadline_amendment_sha256=amendment_sha(document),
            prior_cpu_seconds_charged=actual['prior_cpu_seconds_charged'],old_budgets_reset=False,raw_deleted=0,
            r3_container_observation=observed,registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),
            head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=subprocess.run(['git','diff','--quiet','HEAD','--',*VERIFIED]).returncode!=0,
            test_receipt=test_receipt)
        if args.sqlite_repair:registration['sqlite_repair']=True
        require_authority(registration,old,now=time.time())
        os.umask(0o027)
        for filename,payload in (('deadline-amendment.json',encoded(document)),('source.zip',raw),
                ('registration.json',encoded(registration))):
            with (OUTPUT/('recovery-r4-'+filename)).open('xb') as stream:
                stream.write(payload);stream.flush();os.fsync(stream.fileno())
            sync_dir(OUTPUT)
    name=NAME+'-r4'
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
    argv+=['--entrypoint','python',IMAGE,*r4_cmd(registration['source_zip_sha256'])]
    atomic_json(OUTPUT/'recovery-r4-argv.json',argv)
    cid=subprocess.check_output(argv,text=True,timeout=45).strip()
    atomic_json(OUTPUT/'recovery-r4-launch.json',dict(container_id=cid,name=name,restart=False))
    print(json.dumps(dict(status='STARTED_ONE_T1_R4_20000_TOTAL_CPU_5H',
        reused_files=actual['completed_files'],prior_cpu_seconds_charged=actual['prior_cpu_seconds_charged'],
        deadline_epoch=document['deadline_epoch'],container_id=cid,output=str(OUTPUT))),flush=True)


if __name__=='__main__':main()
