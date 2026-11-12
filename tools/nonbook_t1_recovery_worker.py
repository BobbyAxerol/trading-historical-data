"""ONE approved recovery, old accounting and explicit time amendment, no restart."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.nonbook_recovery import review
from collectors.okx.nonbook_resume import evidence_sha,require_retry_authority,continue_files
from collectors.okx.nonbook_deadline import effective_deadline,amendment_sha
from collectors.okx.nonbook_t1 import inventory,INVENTORY,require
from collectors.okx.nonbook_transport import ArchiveDownloads,CEILINGS,public_archive_opener


def main():
    os.umask(0o027);root=Path('/output');started=time.monotonic();last=0;completed=5
    original=json.loads((root/'registration.json').read_bytes())
    recovery=json.loads((root/'recovery-r1-registration.json').read_bytes())
    require(sha(root/'recovery-r1-source.zip')==recovery['source_zip_sha256'],'T1_R1_SOURCE_ZIP')
    prior=recovery['prior_cpu_seconds_charged']
    amendment=json.loads((root/'recovery-r1-deadline-amendment.json').read_bytes())
    require(amendment==recovery['deadline_amendment']
        and sha(root/'recovery-r1-deadline-amendment.json')==recovery['deadline_amendment_sha256']
        ==amendment_sha(amendment),'T1_R1_DURABLE_TIME_AMENDMENT')
    deadline=effective_deadline(original['deadline_epoch'],amendment,
        packet_sha256=sha(root/'registration.json'),inventory_sha256=INVENTORY,now=time.time())
    require(prior==220 and recovery['deadline_epoch']==deadline
        and recovery['original_deadline_epoch']==original['deadline_epoch'],'T1_R1_ORIGINAL_COSTS')
    resource.setrlimit(resource.RLIMIT_CPU,(5000-prior,5001-prior))
    resource.setrlimit(resource.RLIMIT_FSIZE,(512*1024**2,512*1024**2))
    def expired(*_):raise TimeoutError('T1 explicitly amended absolute deadline')
    signal.signal(signal.SIGALRM,expired)
    signal.alarm(max(1,int(deadline-time.time())))
    def guard(force=False):
        nonlocal last
        require(time.time()<deadline-10,'T1_WALL_FINALIZATION_RESERVE')
        usage=resource.getrusage(resource.RUSAGE_SELF);cpu=prior+usage.ru_utime+usage.ru_stime
        require(cpu<4990,'T1_TOTAL_CPU_FINALIZATION_RESERVE')
        if not force and time.monotonic()-last<2:return
        require(sha('/canonical/release_manifest.json')==original['manifest_sha256']
            and sha('/identity.json')==original['identity_sha256']
            and sha('/policy.json')==original['policy_sha256']
            and root.stat().st_dev==original['output_device'],'T1_AUTHORITY_OR_MOUNT_DRIFT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'T1_FRESH_MONITOR')
        for path,floor in ((root,305),(Path('/local-check'),105)):
            stat=os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize>=floor*1024**3 and stat.f_favail>=100000,'T1_DISK_INODE_FLOOR')
        total=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        require(total<12*1024**3-512*1024**2,'T1_ALL_OUTPUT_FINALIZATION_RESERVE')
        checkpoint=root/'recovery-r1-checkpoint.json'
        count=len(json.loads(checkpoint.read_bytes())['files']) if checkpoint.exists() else completed
        atomic_json(root/'recovery-r1-progress.json',dict(status='RUNNING_FINITE_T1_R1',completed_files=count,
            output_bytes=total,total_cpu_seconds_charged=cpu,
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),deadline_epoch=deadline,
            original_deadline_epoch=original['deadline_epoch']))
        last=time.monotonic()
    try:
        guard(True)
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{n}.lock' for n in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            actual=review(root,recovery['failed_container_observation'],now=time.time(),
                clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),guard=guard)
            require_retry_authority(recovery,original,actual,now=time.time())
            require(evidence_sha(actual)==recovery['review_evidence_sha256'],'T1_R1_REVIEW_CHANGED')
            plan,tasks,urls,_=inventory('/s1',original['catalog_sha256'])
            require(tasks==original['tasks'],'T1_TASK_PIN')
            atomic_json(root/'recovery-r1-review.json',actual)
            with ArchiveDownloads(root/'download',tasks,packet_sha256=sha(root/'registration.json'),
                    inventory_sha256=INVENTORY,limits=dict(CEILINGS,interval_seconds=1.01),
                    deadline_epoch=original['deadline_epoch'],clock_domain=original['clock_domain'],
                    guard=guard,deadline_amendment=amendment) as ledger:
                refs=continue_files(root,plan,actual,ledger,urls,opener=public_archive_opener(),guard=guard,
                    emit=lambda text:print(text,flush=True))
                guard(True);usage=resource.getrusage(resource.RUSAGE_SELF)
                atomic_json(root/'recovery-r1-result.json',dict(status='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES',
                    files=refs,**ledger.summary(),total_cpu_seconds_charged=prior+usage.ru_utime+usage.ru_stime,
                    wall_seconds_this_attempt=time.monotonic()-started,peak_rss_kib=usage.ru_maxrss,
                    manifest_unchanged=sha('/canonical/release_manifest.json')==original['manifest_sha256']))
                print(json.dumps(dict(status='T1_R1_COMPLETE',completed_files=len(refs),**ledger.summary())),flush=True)
    except Exception as exc:
        checkpoint=root/'recovery-r1-checkpoint.json'
        if checkpoint.exists():completed=len(json.loads(checkpoint.read_bytes())['files'])
        usage=resource.getrusage(resource.RUSAGE_SELF)
        failure=dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',completed_files=completed,
            error_type=type(exc).__name__,reason=str(exc)[:240] if type(exc).__name__ in
                {'QualificationError','TimeoutError','BlockingIOError'} else 'T1_R1_CAPTURE_FAILURE',
            total_cpu_seconds_charged=prior+usage.ru_utime+usage.ru_stime,
            wall_seconds_this_attempt=time.monotonic()-started,peak_rss_kib=usage.ru_maxrss,
            raw_deleted=0,consumer_released=False)
        atomic_json(root/'recovery-r1-failure.json',failure);print(json.dumps(failure,sort_keys=True),flush=True)
        raise SystemExit(1)
    finally:signal.alarm(0)


if __name__=='__main__':main()
