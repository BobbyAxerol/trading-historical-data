"""Frozen finite T1 stage. Pilot review is a clean checkpoint, not bulk approval."""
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
from collectors.okx.history_ingest import encoded
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.nonbook_t1 import inventory, inspect_zip, INVENTORY, require
from collectors.okx.nonbook_transport import ArchiveDownloads, CEILINGS, public_archive_opener


def main():
    os.umask(0o027)
    root = Path('/output')
    registration = json.loads((root/'registration.json').read_bytes())
    started = time.monotonic(); last = 0
    resource.setrlimit(resource.RLIMIT_CPU, (5000,5001))
    resource.setrlimit(resource.RLIMIT_FSIZE, (512*1024**2,512*1024**2))
    def expired(*_):
        raise TimeoutError('T1 original absolute deadline; retain checkpoint')
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(max(1,int(registration['deadline_epoch']-time.time())))
    def guard(force=False):
        nonlocal last
        require(time.time() < registration['deadline_epoch']-10, 'T1_WALL_FINALIZATION_RESERVE')
        if not force and time.monotonic()-last < 2:
            return
        require(sha('/canonical/release_manifest.json') == registration['manifest_sha256']
            and sha('/policy.json') == registration['policy_sha256']
            and sha('/identity.json') == registration['identity_sha256']
            and root.stat().st_dev == registration['output_device'], 'T1_AUTHORITY_OR_MOUNT_DRIFT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'], 'T1_FRESH_MONITOR')
        for path, floor in ((root,305),(Path('/local-check'),105)):
            s = os.statvfs(path)
            require(s.f_bavail*s.f_frsize >= floor*1024**3 and s.f_favail >= 100000, 'T1_DISK_INODE_RESERVE')
        total = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        require(total < 12*1024**3-512*1024**2, 'T1_ALL_OUTPUT_FINALIZATION_RESERVE')
        atomic_json(root/'progress.json', dict(status='RUNNING_FINITE_T1_PILOT',output_bytes=total,
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),wall_seconds=time.monotonic()-started))
        last = time.monotonic()
    failed = True
    try:
        guard(True)
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock', *[f'/lease-{n}.lock' for n in range(4)]):
                handle = stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            plan,tasks,urls,_ = inventory('/s1',registration['catalog_sha256'])
            require(tasks == registration['tasks'], 'T1_TASK_PIN')
            with ArchiveDownloads(root/'download',tasks,packet_sha256=sha(root/'registration.json'),
                    inventory_sha256=INVENTORY,limits=dict(CEILINGS,interval_seconds=1.01),
                    deadline_epoch=registration['deadline_epoch'],clock_domain=registration['clock_domain'],guard=guard) as ledger:
                reports=[]; opener=public_archive_opener()
                for key in plan['pilot_file_keys']:
                    guard(True)
                    receipt=ledger.capture(key,urls[key],opener=opener)
                    atomic_json(root/'transport-progress.json',dict(ledger.summary(),last_logical_key=key))
                    report=inspect_zip(root/'download'/receipt['path'],guard=guard)
                    report['logical_file_key']=key
                    atomic_json(root/f'inspect-{key}.json',report)
                    reports.append(dict(logical_file_key=key,report_sha256=sha(root/f'inspect-{key}.json')))
                    print(json.dumps(dict(status='PILOT_FILE_INSPECTED',completed=len(reports),**ledger.summary())),flush=True)
                result=dict(status='PILOT_REVIEW_CHECKPOINT_NOT_BULK_QUALIFIED',reports=reports,
                    **ledger.summary(),process_cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+
                        resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                    wall_seconds=time.monotonic()-started,deadline_epoch=registration['deadline_epoch'],
                    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    schema_units_qualified=False,rest_overlap_qualified=False,remaining_files_started=0,
                    manifest_unchanged=sha('/canonical/release_manifest.json')==registration['manifest_sha256'])
                atomic_json(root/'pilot-result.json',result)
                atomic_json(root/'progress.json',dict(result,updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
                print(json.dumps(result,sort_keys=True),flush=True)
                failed=False
    except Exception as exc:
        # Transport already redacts provider URL exceptions. Never log arbitrary
        # traceback/environment or HTTP response content here.
        failure=dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',error_type=type(exc).__name__,
            reason=str(exc)[:240] if type(exc).__name__ in {'QualificationError','TimeoutError','BlockingIOError'} else 'T1_WORKER_FAILURE',
            process_cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+
                resource.getrusage(resource.RUSAGE_SELF).ru_stime,
            wall_seconds=time.monotonic()-started,raw_deleted=0,consumer_released=False)
        atomic_json(root/'failure.json',failure)
        print(json.dumps(failure,sort_keys=True),flush=True)
    signal.alarm(0)
    raise SystemExit(1 if failed else 0)


if __name__ == '__main__':
    main()
