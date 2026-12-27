"""ONE approved precision recovery; frozen source, cumulative quotas, no publish."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.nonbook_recovery import PINS
from collectors.okx.nonbook_r3 import PRIOR_CPU,R2_PINS,review_terminal,require_authority
from collectors.okx.nonbook_r2 import RecoveryMonitor
from collectors.okx.nonbook_deadline import amendment_sha
from collectors.okx.nonbook_precision_resume import review_completed_prefix,continue_verified_prefix
from collectors.okx.nonbook_t1 import inventory,INVENTORY,require
from collectors.okx.nonbook_transport import ArchiveDownloads,CEILINGS,public_archive_opener


def main():
    os.umask(0o027);root=Path('/output');started=time.monotonic();last=0;completed=87;monitor=None
    original=json.loads((root/'registration.json').read_bytes())
    registration=json.loads((root/'recovery-r3-registration.json').read_bytes())
    prior=PRIOR_CPU;deadline=registration['deadline_epoch']
    resource.setrlimit(resource.RLIMIT_CPU,(5000-prior,5001-prior))
    resource.setrlimit(resource.RLIMIT_FSIZE,(512*1024**2,512*1024**2))
    def expired(*_):raise TimeoutError('T1_R3 absolute deadline')
    signal.signal(signal.SIGALRM,expired)
    signal.alarm(max(1,int(deadline-time.time())))

    def hard_guard(force=False):
        nonlocal last
        require(time.time()<deadline-10,'T1_WALL_FINALIZATION_RESERVE')
        usage=resource.getrusage(resource.RUSAGE_SELF);cpu=prior+usage.ru_utime+usage.ru_stime
        require(cpu<4990,'T1_TOTAL_CPU_FINALIZATION_RESERVE')
        if not force and time.monotonic()-last<2:return
        require(sha('/canonical/release_manifest.json')==original['manifest_sha256']
            and sha('/identity.json')==original['identity_sha256']
            and sha('/policy.json')==original['policy_sha256']
            and root.stat().st_dev==original['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==original['clock_domain'],
            'T1_AUTHORITY_MOUNT_OR_CLOCK_DRIFT')
        for path,floor in ((root,305),(Path('/local-check'),105)):
            stat=os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize>=floor*1024**3 and stat.f_favail>=100000,'T1_DISK_INODE_FLOOR')
        total=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        require(total<12*1024**3-512*1024**2,'T1_ALL_OUTPUT_FINALIZATION_RESERVE')
        checkpoint=root/'recovery-r3-checkpoint.json'
        count=len(json.loads(checkpoint.read_bytes())['files']) if checkpoint.exists() else completed
        paused=monitor is not None and monitor.gate.last is not None and not monitor.gate.last['healthy']
        atomic_json(root/'recovery-r3-progress.json',dict(status=('PAUSED_MONITOR_T1_R3'
            if paused else 'RUNNING_FINITE_T1_R3'),completed_files=count,output_bytes=total,
            total_cpu_seconds_charged=cpu,updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),
            deadline_epoch=deadline,original_deadline_epoch=original['deadline_epoch']))
        last=time.monotonic()

    def event(value):
        atomic_json(root/'recovery-r3-monitor.json',value)
        print(json.dumps(value,sort_keys=True),flush=True)

    monitor=RecoveryMonitor(Path('/monitor/discord_monitor.json'),hard_guard,event)
    guard=monitor.check
    try:
        require(sha(root/'registration.json')==PINS['registration.json'],'T1_R3_ORIGINAL_PIN')
        require_authority(registration,original,now=time.time())
        require(sha(root/'recovery-r3-source.zip')==registration['source_zip_sha256'],'T1_R3_SOURCE_ZIP')
        amended=json.loads((root/'recovery-r3-deadline-amendment.json').read_bytes())
        require(amended==registration['deadline_amendment'] and
            sha(root/'recovery-r3-deadline-amendment.json')==amendment_sha(amended)==
            registration['deadline_amendment_sha256'],'T1_R3_DURABLE_AMENDMENT')
        for name,pin in registration['source_sha256'].items():
            candidate=Path('/tmp/source')/name
            require(not Path(name).is_absolute() and '..' not in Path(name).parts
                and candidate.resolve()==candidate and sha(candidate)==pin,'T1_R3_FROZEN_SOURCE_PIN')
        guard(True)
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{n}.lock' for n in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            actual=review_terminal(root,original,guard=guard)
            require(actual==registration['review'],'T1_R3_REVIEW_DRIFT')
            plan,tasks,urls,_=inventory('/s1',original['catalog_sha256'])
            require(tasks==original['tasks'],'T1_R3_TASK_PIN')
            # Exactly ONE full87-file payload review; launcher only read metadata.
            prefix=review_completed_prefix(root,plan,
                checkpoint_sha256=R2_PINS['recovery-r2-checkpoint.json'],
                qualification_sha256=R2_PINS['recovery-r2-qualification.json'],guard=guard)
            atomic_json(root/'recovery-r3-review.json',dict(terminal=actual,complete_prefix=prefix))
            require_authority(registration,original,now=time.time())
            with ArchiveDownloads(root/'download',tasks,packet_sha256=PINS['registration.json'],
                    inventory_sha256=INVENTORY,limits=dict(CEILINGS,interval_seconds=1.01),
                    deadline_epoch=original['deadline_epoch'],clock_domain=original['clock_domain'],
                    guard=guard,deadline_amendment=amended) as ledger:
                refs=continue_verified_prefix(root,plan,prefix,ledger,urls,
                    opener=public_archive_opener(),guard=guard,
                    emit=lambda value:print(json.dumps(value,sort_keys=True),flush=True))
                guard(True);usage=resource.getrusage(resource.RUSAGE_SELF)
                result=dict(status='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES',files=refs,**ledger.summary(),
                    total_cpu_seconds_charged=prior+usage.ru_utime+usage.ru_stime,
                    wall_seconds_this_attempt=time.monotonic()-started,peak_rss_kib=usage.ru_maxrss,
                    manifest_unchanged=sha('/canonical/release_manifest.json')==original['manifest_sha256'])
                atomic_json(root/'recovery-r3-result.json',result)
                print(json.dumps(dict(status='T1_R3_COMPLETE',completed_files=len(refs),**ledger.summary())),flush=True)
    except Exception as exc:
        checkpoint=root/'recovery-r3-checkpoint.json'
        if checkpoint.exists():completed=len(json.loads(checkpoint.read_bytes())['files'])
        usage=resource.getrusage(resource.RUSAGE_SELF)
        failure=dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',completed_files=completed,
            error_type=type(exc).__name__,reason=str(exc)[:240] if type(exc).__name__ in
                {'QualificationError','TimeoutError','BlockingIOError','ArchiveError'} else 'T1_R3_CAPTURE_FAILURE',
            total_cpu_seconds_charged=prior+usage.ru_utime+usage.ru_stime,
            wall_seconds_this_attempt=time.monotonic()-started,peak_rss_kib=usage.ru_maxrss,
            raw_deleted=0,consumer_released=False)
        atomic_json(root/'recovery-r3-failure.json',failure);print(json.dumps(failure,sort_keys=True),flush=True)
        raise SystemExit(1)
    finally:signal.alarm(0)


if __name__=='__main__':main()
