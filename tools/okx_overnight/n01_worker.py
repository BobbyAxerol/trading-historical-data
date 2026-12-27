"""Frozen N01 a1: verified168-prefix reuse, same durable download ledger."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import threading
import time

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_r2 import RecoveryMonitor
from collectors.okx.nonbook_t1 import inventory,INVENTORY,require
from collectors.okx.nonbook_transport import ArchiveDownloads,CEILINGS,public_archive_opener
from collectors.okx.numeric_archive import sha,atomic_json
from tools.okx_overnight import authority as a
from tools.okx_overnight import n01


def tree_bytes(root):
    """Size metadata only, at file boundaries/30s, never every256rows."""
    total=0
    for directory,folders,files in os.walk(root,followlinks=False):
        for name in folders+files:require(not (Path(directory)/name).is_symlink(),'N01_OUTPUT_SYMLINK')
        for name in files:total+=(Path(directory)/name).stat().st_size
    return total


def main():
    os.umask(0o027);root=Path('/output');run=Path('/n');started=time.monotonic()
    original=json.loads((root/'registration.json').read_bytes())
    activation=json.loads((run/'activation.json').read_bytes())
    reg=json.loads((run/'n01-a1-registration.json').read_bytes());amended=reg['deadline_amendment']
    prior=amended['prior_cpu_seconds_charged'];deadline=amended['deadline_epoch']
    completed=168;last=0;last_tree=-float('inf');total=0;monitor=None;watchdog_error=[];stopped=threading.Event()
    resource.setrlimit(resource.RLIMIT_CPU,(60000-prior,60001-prior))
    resource.setrlimit(resource.RLIMIT_FSIZE,(2*a.GIB,2*a.GIB))
    def expired(*_):raise TimeoutError('N01_FINALIZATION_RESERVE')
    def watchdog_stop(*_):require(False,watchdog_error[0] if watchdog_error else 'N01_WATCHDOG')
    signal.signal(signal.SIGALRM,expired);signal.signal(signal.SIGUSR1,watchdog_stop)
    signal.alarm(max(1,int(deadline-time.time()-60)))
    def cpu():
        usage=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
        return prior+usage.ru_utime+usage.ru_stime+children.ru_utime+children.ru_stime
    def fixed_guard():
        require(time.time()<deadline-60,'N01_WALL_FINALIZATION_RESERVE')
        require(cpu()<60000-60,'N01_CPU_FINALIZATION_RESERVE')
        require(sha('/canonical/release_manifest.json')==reg['manifest_sha256']
            and sha('/identity.json')==original['identity_sha256']
            and sha('/policy.json')==original['policy_sha256']
            and root.stat().st_dev==original['output_device']
            and run.stat().st_dev==root.stat().st_dev
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==original['clock_domain'],
            'N01_AUTHORITY_MOUNT_CLOCK_DRIFT')
        a.host_admission(bulk=root,local='/local-check',headroom=False)
    def hard_guard(force=False):
        nonlocal last,last_tree,total,completed
        require(time.time()<deadline-60 and cpu()<60000-60,'N01_TIME_CPU_FINALIZATION_RESERVE')
        if not force and time.monotonic()-last<2:return
        fixed_guard()
        # RecoveryMonitor forces a health check every2s; that must NOT trigger
        # a full metadata walk on every health sample. Per-file allocations
        # separately reserve the remaining aggregate output before encoding.
        if time.monotonic()-last_tree>=30:
            total=tree_bytes(root)+tree_bytes(run);last_tree=time.monotonic()
            require(total<48*a.GIB-64*1024**2,'N01_ALL_OUTPUT_FINALIZATION_RESERVE')
        checkpoint=root/'n01-a1-checkpoint.json'
        if checkpoint.exists():completed=len(json.loads(checkpoint.read_bytes())['files'])
        paused=monitor is not None and monitor.gate.last is not None and not monitor.gate.last['healthy']
        atomic_json(run/'n01-a1-progress.json',dict(status='PAUSED_MONITOR' if paused else 'RUNNING_N01_A1',
            completed_files=completed,output_bytes=total,total_cpu_seconds_charged=cpu(),
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),deadline_epoch=deadline,
            capture_complete=False,consumer_released=False))
        last=time.monotonic()
    def event(value):
        atomic_json(run/'n01-a1-monitor.json',value);print(json.dumps(value,sort_keys=True),flush=True)
    monitor=RecoveryMonitor(Path('/monitor/discord_monitor.json'),hard_guard,event);guard=monitor.check
    def watchdog():
        while not stopped.wait(10):
            try:fixed_guard()
            except Exception as exc:
                watchdog_error.append(str(exc)[:200]);os.kill(os.getpid(),signal.SIGUSR1);return
    try:
        a.validate_activation(activation,now=time.time())
        require(sha(run/'activation.json')==reg['activation_sha256']==amended['activation_sha256'],
            'N01_ACTIVATION_PIN')
        require(sha(run/'approved-packet.md')==a.PACKET_SHA and sha(run/'read-manifest.json')==reg['manifest_sha256']
            and sha(root/'registration.json')==n01.PINS['registration.json'],'N01_ORIGINAL_APPROVAL_INPUTS')
        require(sha(run/'n01-a1-source.zip')==reg['source_zip_sha256']
            and json.loads((run/'n01-a1-amendment.json').read_bytes())==amended
            and sha(run/'n01-a1-amendment.json')==reg['deadline_amendment_sha256'], 'N01_FROZEN_SOURCE_AMENDMENT')
        n01.validate_amendment(original['deadline_epoch'],amended,packet_sha256=n01.PINS['registration.json'],
            inventory_sha256=INVENTORY,now=time.time())
        for name,pin in reg['source_sha256'].items():
            path=Path('/tmp/source')/name
            require(not Path(name).is_absolute() and '..' not in Path(name).parts
                and path.resolve()==path and sha(path)==pin,'N01_EXTRACTED_SOURCE_PIN')
        guard(True);threading.Thread(target=watchdog,daemon=True).start()
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            actual=n01.review_r4(root,activation['inputs']['r4_observation_document'],guard=guard)
            require(actual==amended['terminal_review'],'N01_SETTLED_PREDECESSOR_DRIFT')
            plan,tasks,urls,_=inventory('/s1',original['catalog_sha256'])
            require(tasks==original['tasks'],'N01_ORIGINAL248_TASKS')
            prefix=n01.review_prefix(root,plan,guard=guard)
            require(prefix['read_charged_bytes']+actual['read_charged_bytes']<=64*a.GIB,'N01_HASH_READ_CAP')
            atomic_json(run/'n01-a1-prefix-review.json',prefix)
            print(json.dumps(dict(status='N01_ALL168_HASHES_VERIFIED',
                read_charged_bytes=prefix['read_charged_bytes'],reused_files=168)),flush=True)
            with ArchiveDownloads(root/'download',tasks,packet_sha256=n01.PINS['registration.json'],
                inventory_sha256=INVENTORY,limits=dict(CEILINGS,interval_seconds=1.01),
                deadline_epoch=original['deadline_epoch'],clock_domain=original['clock_domain'],
                guard=guard,deadline_amendment=amended) as ledger:
                refs=n01.continue_prefix(root,plan,prefix,ledger,urls,guard=guard,
                    opener=public_archive_opener(),observed_ms=int(time.time()*1000),
                    emit=lambda value:print(json.dumps(value,sort_keys=True),flush=True))
                guard(True);require(len(refs)==248 and ledger.summary()['captured_files']==248,'N01_EXACT248')
                result=dict(status='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES',files=refs,**ledger.summary(),
                    total_cpu_seconds_charged=cpu(),phase_started_epoch=a.ACTIVATED,
                    wall_seconds_this_attempt=time.monotonic()-started,
                    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    complete_prefix_read_bytes=prefix['read_charged_bytes'],
                    manifest_unchanged=sha('/canonical/release_manifest.json')==reg['manifest_sha256'])
                atomic_json(run/'n01-a1-result.json',result)
                print(json.dumps(dict(status='N01_CAPTURE_COMPLETE_REQUIRES_ACTUAL_CLEAN_EXIT',completed_files=248)),flush=True)
    except Exception as exc:
        checkpoint=root/'n01-a1-checkpoint.json'
        if checkpoint.exists():completed=len(json.loads(checkpoint.read_bytes())['files'])
        failure=dict(status='STOPPED_RETAINED_NO_IMPLICIT_RETRY',completed_files=completed,
            error_type=type(exc).__name__,reason=str(exc)[:240] if type(exc).__name__ in
                {'QualificationError','TimeoutError','BlockingIOError','ArchiveError'} else 'N01_CAPTURE_FAILURE',
            total_cpu_seconds_charged=cpu(),wall_seconds_this_attempt=time.monotonic()-started,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,raw_deleted=0,consumer_released=False)
        atomic_json(run/'n01-a1-failure.json',failure);print(json.dumps(failure,sort_keys=True),flush=True)
        raise SystemExit(1)
    finally:stopped.set();signal.alarm(0)


if __name__=='__main__':main()
