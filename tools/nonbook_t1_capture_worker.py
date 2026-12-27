"""One finite continuation from a clean pilot; old deadline/ledger survive."""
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
from collectors.okx.nonbook_t1 import inventory,INVENTORY,require
from collectors.okx.nonbook_t1_capture import PROFILES,select_overlap_sample,rest_crosscheck
from collectors.okx.nonbook_archive import encode_zip
from collectors.okx.nonbook_transport import ArchiveDownloads,CEILINGS,public_archive_opener
from collectors.okx.supplement_plan import START,END


def main():
    os.umask(0o027);root=Path('/output')
    registration=json.loads((root/'registration.json').read_bytes())
    continuation=json.loads((root/'capture-registration.json').read_bytes())
    require(sha(root/'registration.json')==continuation['original_registration_sha256']
        and sha(root/'pilot-result.json')==continuation['pilot_result_sha256'],'T1_CONTINUATION_RECEIPTS')
    prior_cpu=continuation['prior_cpu_seconds_charged'];last=0;started=time.monotonic();completed=[]
    resource.setrlimit(resource.RLIMIT_CPU,(5000-prior_cpu,5001-prior_cpu))
    resource.setrlimit(resource.RLIMIT_FSIZE,(512*1024**2,512*1024**2))
    def expired(*_):raise TimeoutError('T1 original absolute deadline')
    signal.signal(signal.SIGALRM,expired);signal.alarm(max(1,int(registration['deadline_epoch']-time.time())))
    def guard(force=False):
        nonlocal last
        require(time.time()<registration['deadline_epoch']-10,'T1_WALL_FINALIZATION_RESERVE')
        cpu=resource.getrusage(resource.RUSAGE_SELF)
        require(cpu.ru_utime+cpu.ru_stime+prior_cpu<4990,'T1_TOTAL_CPU_FINALIZATION_RESERVE')
        if not force and time.monotonic()-last<2:return
        require(sha('/canonical/release_manifest.json')==registration['manifest_sha256']
            and sha('/identity.json')==registration['identity_sha256'] and sha('/policy.json')==registration['policy_sha256']
            and root.stat().st_dev==registration['output_device'],'T1_AUTHORITY_OR_MOUNT_DRIFT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'T1_FRESH_MONITOR')
        for path,floor in ((root,305),(Path('/local-check'),105)):
            s=os.statvfs(path);require(s.f_bavail*s.f_frsize>=floor*1024**3 and s.f_favail>=100000,'T1_DISK_INODE_FLOOR')
        total=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        require(total<12*1024**3-512*1024**2,'T1_ALL_OUTPUT_FINALIZATION_RESERVE')
        atomic_json(root/'capture-progress.json',dict(status='RUNNING_FINITE_T1_QUALIFY_THEN_CAPTURE',
            completed_files=len(completed),output_bytes=total,total_cpu_seconds_charged=prior_cpu+cpu.ru_utime+cpu.ru_stime,
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),deadline_epoch=registration['deadline_epoch']))
        last=time.monotonic()
    failed=True
    try:
        guard(True)
        with ExitStack() as stack:
            for p in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{n}.lock' for n in range(4)]):
                h=stack.enter_context(os.fdopen(os.open(p,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
            plan,tasks,urls,_=inventory('/s1',registration['catalog_sha256'])
            require(tasks==registration['tasks'],'T1_TASK_PIN')
            items={i['logical_file_key']:i for i in plan['files']}
            (root/'numeric').mkdir(exist_ok=False)
            with ArchiveDownloads(root/'download',tasks,packet_sha256=sha(root/'registration.json'),
                    inventory_sha256=INVENTORY,limits=dict(CEILINGS,interval_seconds=1.01),
                    deadline_epoch=registration['deadline_epoch'],clock_domain=registration['clock_domain'],guard=guard) as ledger:
                opener=public_archive_opener();proofs=[]
                def process(key,pilot=False):
                    guard(True);item=items[key];receipt=ledger.capture(key,urls[key],opener=opener)
                    raw=root/'download'/receipt['path']
                    if pilot:
                        inspect=json.loads((root/f'inspect-{key}.json').read_bytes())
                        require(all(tuple(m['header'])==PROFILES[item['module']].header for m in inspect['members']),
                                'T1_PILOT_OBSERVED_HEADER_CHANGED')
                        sample=select_overlap_sample(raw,item,guard=guard)
                        rest_crosscheck(root,item,sample,ledger,opener=opener,guard=guard)
                        proofs.append(dict(logical_file_key=key,overlap_sha256=sha(root/f'overlap-{key}.json')))
                    output=root/'numeric'/key
                    used=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
                    file_output_cap=min(1536*1024**2,12*1024**3-used-64*1024**2)
                    require(file_output_cap>16*1024**2,'T1_REMAINING_OUTPUT_TOO_SMALL')
                    result=encode_zip(raw,dict(item,content_sha256=receipt['content_sha256']),output,PROFILES[item['module']],
                        start_ms=START,end_ms=END,observed_ms=int(time.time()*1000),guard=guard,output_cap=file_output_cap)
                    ref=dict(logical_file_key=key,report_sha256=sha(output/'candidate.json'),rows=result['selected_rows'],
                        parts=len(result['parts']),duplicates=result['same_value_duplicate_rows'],
                        conflicting_revisions=result['conflicting_revision_rows'])
                    completed.append(ref)
                    atomic_json(root/'capture-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',files=completed,
                        **ledger.summary(),original_deadline_epoch=registration['deadline_epoch']))
                    print(json.dumps(dict(status='T1_FILE_NUMERIC_COMMITTED',completed=len(completed),**ref,**ledger.summary())),flush=True)
                for key in plan['pilot_file_keys']:process(key,True)
                require(len(proofs)==8 and len(completed)==8,'T1_ALL_EIGHT_QUALIFICATION_GATE')
                require(all(r['conflicting_revisions']==0 for r in completed),'T1_PILOT_CONFLICT_REQUIRES_REVIEW')
                atomic_json(root/'pilot-qualification.json',dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS',
                    proofs=proofs,numeric=completed.copy(),consumer_released=False,raw_deleted=0,
                    historical_factors_known=False,full_market_completeness_claimed=False))
                for item in plan['files']:
                    if item['logical_file_key'] not in plan['pilot_file_keys']:process(item['logical_file_key'])
                atomic_json(root/'capture-result.json',dict(status='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES',
                    files=completed,**ledger.summary(),total_cpu_seconds_charged=prior_cpu+
                    resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                    manifest_unchanged=sha('/canonical/release_manifest.json')==registration['manifest_sha256']))
                failed=False
    except Exception as exc:
        failure=dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',error_type=type(exc).__name__,
            reason=str(exc)[:240] if type(exc).__name__ in {'QualificationError','TimeoutError','BlockingIOError'} else 'T1_CAPTURE_FAILURE',
            completed_files=len(completed),raw_deleted=0,consumer_released=False,
            total_cpu_seconds_charged=prior_cpu+resource.getrusage(resource.RUSAGE_SELF).ru_utime+
                resource.getrusage(resource.RUSAGE_SELF).ru_stime)
        atomic_json(root/'capture-failure.json',failure);print(json.dumps(failure,sort_keys=True),flush=True)
    signal.alarm(0);raise SystemExit(1 if failed else 0)


if __name__=='__main__':main()
