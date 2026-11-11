"""One-use R report-composition recovery. Requires a NEW explicit grant.

No payload rehash: reuse the exact fresh60 report ONLY while every file stat
still matches. Expired/changed inputs stop; never reset previous accounting.
"""
from contextlib import ExitStack
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data');sys.path.insert(0,str(REPO))
from tools import release_okx_derivatives30 as original
from tools.resume_okx_native_r_streaming_20261111 import OLD,PLAN_SHA
from tools.finalize_okx_native_r_mount_20261111 import ACCEPTED,ACCEPTANCE_SHA,PHYSICAL
from tools.okx_r_acceptance_report import merge_verified_acceptance,one_use_deadline
from collectors.okx.derivative_release import _require
from collectors.okx.derivative_publish import reader_artifact,publish,acceptance_ready
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.core30 import monitor_health

FRESH=original.ROOT/'20261111-mount-finalization-v6'
FRESH_SHA='6b9f36d53e7dd705e7dfb863bcb6ca69aa07be264126754841f9707a9cb5fad0'
# Prior605 plus FULL160s bound for the cleanly stopped156s v6 service.
PRIOR_CPU_DEBIT=765


def main():
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not sys.argv[1:] and
        os.environ.get('PRIMUS_HMD_R_ACCEPTANCE_FINALIZE_20261111_APPROVED')=='approved',
        'new exact acceptance-finalization approval required')
    # Explicit subsequent approval replaced the expired fixed20:15VN deadline
    # with ONE900s execution window. Neither CPU nor any prior spend resets.
    started_at=time.time();started_monotonic=time.monotonic()
    deadline=one_use_deadline(started_at);signal.alarm(900)
    _require(sha(OLD/'plan.json')==PLAN_SHA and sha(ACCEPTED/'acceptance.json')==ACCEPTANCE_SHA
        and sha(FRESH/'acceptance.json')==FRESH_SHA,'retained acceptance/plan pins changed')
    plan=json.loads((OLD/'plan.json').read_bytes())
    installed=json.loads((ACCEPTED/'acceptance.json').read_bytes())
    fresh=json.loads((FRESH/'acceptance.json').read_bytes())
    report=merge_verified_acceptance(installed,fresh);acceptance_ready(report,plan)
    _,pins=original.sources()
    _require(pins==json.loads((FRESH/'packet.json').read_bytes())['new_source_files'],
             'R source changed since exact fresh full60 verification')
    reader_artifact(original.READER,original.READER_SHA,source_root=REPO)
    _require(sha('/etc/primus-hmd-volume/policy.json')==original.POLICY_SHA,'volume policy changed')
    shadow=OLD/'shadow';storage=original.RUNTIME/'storage'
    physical_shadow=PHYSICAL/'state/okx_historical'/shadow.relative_to(original.RUNTIME/'state/okx_historical')
    _require(physical_shadow.samefile(shadow) and (PHYSICAL/'storage').samefile(storage),'backing namespace drift')
    authority=storage/'_primus_metadata/release_manifest.json'
    def cpu():
        own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
        return own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime
    # Count the entire current process/children lifetime, including imports and
    # preflight above; prior765CPU-s remain charged separately.
    started_cpu=0.0;last_volume=0;published=False;job=None
    def guard():
        nonlocal last_volume
        _require(time.time()<deadline and time.monotonic()-started_monotonic<900,
                 'approved one-use900s execution deadline expired; no retry/reset')
        _require(cpu()-started_cpu+PRIOR_CPU_DEBIT<1490,'original1500CPU budget stop margin')
        _require(sha(authority)==(plan['proposed_manifest_sha256'] if published else original.PRIOR_SHA),
                 'exact canonical authority drift; no latest repin')
        _require(monitor_health(original.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                 'fresh passing monitor required')
        original.host_headroom()
        if time.monotonic()-last_volume>10:
            subprocess.run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],
                           check=True,timeout=15,stdout=subprocess.DEVNULL)
            last_volume=time.monotonic()
            linked={str(shadow/p['target_relative']):p for p in plan['part_links']};total=0
            for folder in (OLD,ACCEPTED,FRESH,job) if job else (OLD,ACCEPTED,FRESH):
                for path in folder.rglob('*'):
                    _require(not path.is_symlink(),'unexpected output symlink')
                    if not path.is_file():continue
                    item=linked.get(str(path))
                    if item and path.samefile(original.CANDIDATE/item['source_relative']):continue
                    total+=path.stat().st_size
            _require(total<=512*1024**2,'original aggregate metadata cap')
    guard()
    with ExitStack() as stack:
        for name in json.loads((original.CANDIDATE/'packet.json').read_bytes())['locks']:
            handle=stack.enter_context(Path(name).open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        # Stat-only reuse of freshly hashed immutable bytes. Any drift blocks,
        # not a request to rehash again or silently refresh the signatures.
        for item in plan['part_links']:
            path=shadow/item['target_relative'];s=path.stat()
            _require(path.samefile(original.CANDIDATE/item['source_relative']) and
                [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns]==report['part_stats'][item['target_relative']],
                'fresh all60 hash proof no longer binds current payload')
        job=original.ROOT/'20261111-acceptance-finalization-v7';job.mkdir(mode=0o750)
        atomic_json(job/'packet.json',dict(owner_approved=True,prior_acceptance_sha256=ACCEPTANCE_SHA,
            fresh_all60_sha256=FRESH_SHA,plan_sha256=PLAN_SHA,prior_cpu_upper_debit=PRIOR_CPU_DEBIT,
            original_total_cpu_seconds=1500,original_deadline_utc='2026-11-11T13:03:57Z',
            superseded_unexecuted_deadline_utc='2026-11-11T13:15:00Z',
            execution_started_utc=dt.datetime.fromtimestamp(started_at,dt.timezone.utc).isoformat(),
            explicitly_approved_execution_window_seconds=900,
            explicitly_extended_deadline_utc=dt.datetime.fromtimestamp(deadline,dt.timezone.utc).isoformat(),
            full_hash_cap_bytes=64*1024**3,
            charged_full_hash_bytes=installed['hashed_bytes']+fresh['hashed_bytes'],
            new_payload_hash_bytes=0,payload_copies=0,helper_sha256=sha(__file__),
            report_merge_sha256=sha(REPO/'tools/okx_r_acceptance_report.py'),source_files=pins))
        report['prior_installed_acceptance_sha256']=ACCEPTANCE_SHA
        report['fresh_full60_acceptance_sha256']=FRESH_SHA
        atomic_json(job/'acceptance.json',report)
        names=[s['instrument'] for s in report['public_reader_smokes']]
        def acl(staged,parent):
            paths=[staged,*sorted(staged.rglob('*'))]
            for at in range(0,len(paths),100):
                subprocess.run(['setfacl','-m','g:996:r-X',*[str(p) for p in paths[at:at+100]]],check=True)
            for path in [parent,*parent.parents]:
                if path==storage/'crypto/okx':break
                subprocess.run(['setfacl','-m','g:996:r-X',str(path)],check=True)
        def users(destination):
            results={}
            for user in ('bobby','thanhvuong'):
                guard();results[user]=original.reader_probe(user,destination,plan,endpoint=False,instruments=names)
            atomic_json(job/'actual-user-acl.json',results)
        guard()
        with (original.RUNTIME/'state/locks/manifest__storage_release.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            receipt=publish(shadow,original.CANDIDATE,storage,plan,report,
                expected_manifest_sha256=original.PRIOR_SHA,guard=guard,grant_readers=acl,
                prerelease_reader_check=users,rename_namespace=(physical_shadow,PHYSICAL/'storage'))
        published=True;atomic_json(job/'publication.json',receipt)
        destination=storage/plan['entry']['canonical_components'][0];results={}
        for user in ('bobby','thanhvuong'):
            guard();results[user]=original.reader_probe(user,destination,plan,endpoint=True,instruments=names)
        guard();atomic_json(job/'actual-user-endpoints.json',results)
        receipt.update(status='PUBLISHED_NATIVE_ETH_DERIVATIVES',actual_users=['bobby','thanhvuong'],
            prior_cpu_upper_debit=PRIOR_CPU_DEBIT,finalization_cpu_seconds=cpu()-started_cpu,
            completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),payload_copies=0,
            new_payload_hash_bytes=0,shadow_reused=True)
        atomic_json(job/'publication.json',receipt);print(json.dumps(receipt,sort_keys=True))


if __name__=='__main__':
    def interrupted(*_):raise RuntimeError('finalization deadline/interruption; retain, no retry/rollback')
    signal.signal(signal.SIGTERM,interrupted);signal.signal(signal.SIGALRM,interrupted)
    main()
