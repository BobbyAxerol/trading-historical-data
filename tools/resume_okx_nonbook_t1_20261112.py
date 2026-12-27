"""One approved T1 recovery generation plus separately pinned time amendment."""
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


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--attempt',choices=('r1','r2'),default='r1')
    parser.add_argument('--final-test-exception',action='store_true',
        help='owner-approved ONE replacement 119s offline r2 test unit; normal admission remains default')
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check',action='store_true');modes.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    if args.final_test_exception and (args.attempt!='r2' or not args.run_approved):
        parser.error('final-test exception is only for the approved r2 activation')
    repo=Path('/srv/primus/src/historical-market-data');sys.path.insert(0,str(repo))
    from tools.run_okx_nonbook_t1_20261112 import RUNTIME,S1,OUTPUT,NAME,IMAGE,MANIFEST,POLICY,IDENTITY,LEASES,SOURCES,TESTS
    from collectors.okx.history_ingest import encoded
    from collectors.okx.numeric_archive import sha,atomic_json,sync_dir
    from collectors.okx.core30 import monitor_health
    from collectors.okx.nonbook_recovery import review
    from collectors.okx.nonbook_resume import evidence_sha,require_retry_authority
    from collectors.okx.nonbook_deadline import APPROVED_AMENDMENT,APPROVED_R2_AMENDMENT,amendment_sha,effective_deadline
    from collectors.okx.nonbook_t1 import INVENTORY
    from collectors.okx.nonbook_r2 import review_r2,r2_evidence_sha,recovery_cmd,R1_PINS
    attempt=args.attempt;prefix='recovery-'+attempt;prior=220 if attempt=='r1' else 413
    signature=r2_evidence_sha if attempt=='r2' else evidence_sha
    if os.getuid()!=1000 or Path.cwd().resolve()!=repo:raise SystemExit('exact Bobby checkout required')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    if args.run_approved and os.environ.get(f'PRIMUS_HMD_T1_{attempt.upper()}_20261112_APPROVED')!='approved':
        raise SystemExit('explicit one-use T1-'+attempt+' approval required')
    if args.run_approved and attempt=='r1' and os.environ.get('PRIMUS_HMD_T1_R1_DEADLINE_1600_APPROVED')!='approved':
        raise SystemExit('separate deadline-only16:00VN approval required')
    if args.run_approved and attempt=='r2' and os.environ.get('PRIMUS_HMD_T1_R2_DEADLINE_1800_APPROVED')!='approved':
        raise SystemExit('separate deadline-only18:00VN approval required')
    markers=[f'{prefix}-registration.json',f'{prefix}-source.zip','numeric-recovery-v'+attempt[1:]]
    markers.append(f'{prefix}-deadline-amendment.json')
    if any((OUTPUT/name).exists() or (OUTPUT/name).is_symlink() for name in markers):
        raise SystemExit(prefix+' already registered/partial; no automatic next retry')
    old=json.loads((OUTPUT/'registration.json').read_bytes())
    amendment=dict(APPROVED_AMENDMENT if attempt=='r1' else APPROVED_R2_AMENDMENT)
    deadline=effective_deadline(old['deadline_epoch'],amendment,
        packet_sha256=sha(OUTPUT/'registration.json'),inventory_sha256=INVENTORY,now=time.time())
    def observe(name):
        item=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=20))[0]
        state,config,host=item['State'],item['Config'],item['HostConfig']
        return dict(container_id=item['Id'],running=state['Running'],exit_code=state['ExitCode'],
            oom_killed=state['OOMKilled'],restart=host['RestartPolicy']['Name'],image=item['Image'],
            cpu_nanos=host['NanoCpus'],memory=host['Memory'],memory_swap=host['MemorySwap'],pids=host['PidsLimit'],
            user=config['User'],readonly_rootfs=host['ReadonlyRootfs'],cap_drop=host['CapDrop'],
            security_opt=host['SecurityOpt'],entrypoint=config['Entrypoint'],cmd_sha256=hashlib.sha256(encoded(config['Cmd'])).hexdigest())
    observation=observe(NAME+'-capture')
    r1_observation=observe(NAME+'-r1') if attempt=='r2' else None
    last=0
    def guard(force=False):
        nonlocal last
        if not force and time.monotonic()-last<1:return
        if (sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')!=MANIFEST
            or sha('/etc/primus-hmd-volume/policy.json')!=POLICY or sha(IDENTITY)!=old['identity_sha256']
            or OUTPUT.stat().st_dev!=old['output_device'] or time.time()>=deadline-60
            or not monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']):
            raise SystemExit('T1-r1 authority/device/deadline/fresh-monitor gate')
        for path,floor in ((OUTPUT,305),(RUNTIME/'logs',105)):
            stat=os.statvfs(path)
            if stat.f_bavail*stat.f_frsize<floor*1024**3 or stat.f_favail<100000:
                raise SystemExit('T1-r1 disk/inode floor')
        last=time.monotonic()
    guard(True)
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    if mount['status']!='ACTIVE_BINDINGS_VERIFIED':raise SystemExit('exact active volume required')
    if int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024<4*1024**3:
        raise SystemExit('host MemAvailable floor4GiB')
    def checked_review():
        options=dict(now=time.time(),clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),guard=guard)
        return (review_r2(OUTPUT,observation,r1_observation,**options) if attempt=='r2'
            else review(OUTPUT,observation,**options))
    with ExitStack() as stack:
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        actual=checked_review()
    if signature(actual)!=amendment['review_evidence_sha256']:
        raise SystemExit('T1 approved amendment evidence drift')
    if args.check:
        print(json.dumps(dict(status=f'T1_{attempt.upper()}_READ_ONLY_PREFLIGHT_PASS',reusable_files=5,rest_proofs=6,
            cpu_seconds_remaining=actual['cpu_seconds_remaining'],http_attempts_remaining=actual['http_attempts_remaining'],
            original_deadline_epoch=actual['deadline_epoch'],deadline_epoch=deadline,
            deadline_amendment_sha256=amendment_sha(amendment),
            review_evidence_sha256=signature(actual),runtime_writes=0)));return
    sources=[*SOURCES,'collectors/okx/nonbook_deadline.py','collectors/okx/nonbook_recovery.py','collectors/okx/nonbook_resume.py',
        'collectors/okx/nonbook_r2.py','tools/nonbook_t1_r2_worker.py',
        'tools/nonbook_t1_recovery_worker.py','tools/resume_okx_nonbook_t1_20261112.py',
        'tools/okx_nonbook_t1_status.py']
    if args.final_test_exception:sources.append('tools/nonbook_t1_final_test.py')
    tests=[*TESTS,'tests.test_okx_nonbook_recovery','tests.test_okx_nonbook_resume',
        'tests.test_okx_nonbook_status','tests.test_okx_nonbook_deadline',
        'tests.test_okx_nonbook_r2','tests.test_okx_core30']
    before={n:sha(repo/n) for n in sources}
    test_sha={n.replace('.','/')+'.py':sha(repo/(n.replace('.','/')+'.py')) for n in tests}
    command=['/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python','-B','-m','unittest',*tests]
    if args.final_test_exception:
        from tools.nonbook_t1_final_test import TESTS as EXCEPTION_TESTS,run_exception
        if tuple(tests)!=EXCEPTION_TESTS:raise SystemExit('exception test allowlist drift')
        tested=run_exception(before,test_sha);command=tested.args
    else:
        tested=subprocess.run(command,text=True,capture_output=True,
            timeout=max(1,min(600,int(deadline-time.time()-60))))
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
    if before!={n:sha(repo/n) for n in sources} or test_sha!={n:sha(repo/n) for n in test_sha}:
        raise SystemExit('T1-r1 source/tests drift')
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    guard(True)
    with ExitStack() as stack:
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        actual=checked_review()
        data=io.BytesIO()
        with zipfile.ZipFile(data,'w',zipfile.ZIP_DEFLATED) as archive:
            for name in sources:
                path=repo/name
                if path.is_symlink() or path.stat().st_size>1024**2:raise SystemExit('unsafe source')
                archive.writestr(name,path.read_bytes())
        raw=data.getvalue();registration=dict(status=f'OWNER_APPROVED_ONE_RETRY_T1_{attempt.upper()}',
            original_receipt_pins=actual['original_receipt_pins'],image=IMAGE,source_sha256=before,
            source_zip_sha256=hashlib.sha256(raw).hexdigest(),deadline_epoch=deadline,
            original_deadline_epoch=old['deadline_epoch'],deadline_amendment=amendment,
            deadline_amendment_sha256=amendment_sha(amendment),
            prior_cpu_seconds_charged=prior,old_budgets_reset=False,raw_deleted=0,
            review_evidence_sha256=signature(actual),failed_container_observation=observation,
            registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),
            head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=subprocess.run(['git','diff','--quiet','HEAD','--',*sources]).returncode!=0,
            test_receipt=dict(command=command,returncode=0,stdout=tested.stdout,stderr=tested.stderr,test_sha256=test_sha))
        if attempt=='r2':registration.update(r1_receipt_pins=dict(R1_PINS),r1_container_observation=r1_observation)
        require_retry_authority(registration,old,actual,now=time.time())
        os.umask(0o027)
        with (OUTPUT/f'{prefix}-deadline-amendment.json').open('xb') as stream:
            stream.write(encoded(amendment));stream.flush();os.fsync(stream.fileno())
        sync_dir(OUTPUT)
        with (OUTPUT/f'{prefix}-source.zip').open('xb') as stream:
            stream.write(raw);stream.flush();os.fsync(stream.fileno())
        with (OUTPUT/f'{prefix}-registration.json').open('xb') as stream:
            stream.write(encoded(registration));stream.flush();os.fsync(stream.fileno())
        sync_dir(OUTPUT)
    name=NAME+'-'+attempt
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',name,'--restart','no','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory','2g',
        '--memory-swap','2g','--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=1m','--log-opt','max-file=2','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '--mount',f'type=bind,src={OUTPUT},dst=/output',
        '--mount',f'type=bind,src={S1},dst=/s1,readonly',
        '--mount',f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount',f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount',f'type=bind,src={RUNTIME}/state/locks,dst=/locks',
        '--mount',f'type=bind,src={IDENTITY},dst=/identity.json,readonly',
        '--mount','type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly']
    for i,path in enumerate(LEASES):argv+=['--mount',f'type=bind,src={path},dst=/lease-{i}.lock']
    argv+=['--entrypoint','python',IMAGE,*recovery_cmd(attempt,registration['source_zip_sha256'])]
    atomic_json(OUTPUT/f'{prefix}-argv.json',argv)
    cid=subprocess.check_output(argv,text=True,timeout=45).strip()
    atomic_json(OUTPUT/f'{prefix}-launch.json',dict(container_id=cid,name=name,restart=False))
    print(json.dumps(dict(status=f'STARTED_ONE_T1_{attempt.upper()}_ORIGINAL_QUOTA_AMENDED_DEADLINE',
        deadline_epoch=deadline,container_id=cid,output=str(OUTPUT))))


if __name__=='__main__':main()
