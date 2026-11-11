"""One-use owner-approved physical-mount R finalization; never recapture data."""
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
from tools.resume_okx_native_r_streaming_20261111 import OLD,PLAN_SHA,DEADLINE
from collectors.okx.derivative_release import _require
from collectors.okx.derivative_publish import reader_artifact,verify_stage,publish
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.core30 import monitor_health

ACCEPTED=original.ROOT/'20261111-harness-recovery-v5'
ACCEPTANCE_SHA='be3fce72acd4b40c2c4faa25900d1ff025488374ac7292ea187b18d679ab20ce'
# Conservative entire prior lifetimes, not lost measurements:135first run +
# <=240host seconds and <=230worker seconds for accepted harness recovery.
PRIOR_CPU_DEBIT=605
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')


def main():
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not sys.argv[1:] and
        os.environ.get('PRIMUS_HMD_R_MOUNT_FINALIZE_20261111_APPROVED')=='approved','exact mount-finalization approval')
    _require(sha(OLD/'plan.json')==PLAN_SHA and sha(ACCEPTED/'acceptance.json')==ACCEPTANCE_SHA,'accepted evidence changed')
    plan=json.loads((OLD/'plan.json').read_text());accepted=json.loads((ACCEPTED/'acceptance.json').read_text())
    prior=json.loads((ACCEPTED/'packet.json').read_text())
    info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',
        'primus-hmd-okx-derivative-R-harness-20261111-v5'],text=True,timeout=10))[0]
    _require(info['Image']==original.IMAGE and not info['State']['Running'] and
        info['State']['ExitCode']==0 and not info['State']['OOMKilled'],'accepted worker must be cleanly stopped')
    _require(accepted['status']=='R_INSTALLED_SHADOW_ACCEPTANCE_PASS' and accepted['tests']==85
        and accepted['skipped']==0 and accepted['verified_parts']==60,'actual installed acceptance missing')
    _,pins=original.sources()
    _require(set(pins)==set(prior['source_files']) and
        {p for p,d in prior['source_files'].items() if pins[p]!=d}=={'collectors/okx/derivative_publish.py'},
        'only reviewed physical-namespace publisher amendment admitted')
    reader_artifact(original.READER,original.READER_SHA,source_root=REPO)
    _require(sha('/etc/primus-hmd-volume/policy.json')==original.POLICY_SHA,'volume policy changed')
    shadow=OLD/'shadow';storage=original.RUNTIME/'storage'
    physical_shadow=PHYSICAL/'state/okx_historical'/shadow.relative_to(original.RUNTIME/'state/okx_historical')
    _require(physical_shadow.samefile(shadow) and (PHYSICAL/'storage').samefile(storage),'exact backing roots differ')
    authority=storage/'_primus_metadata/release_manifest.json'
    cpu_start=time.process_time();published=False;last_volume=0;job=None
    def cpu():
        own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
        return own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime
    cpu_start=cpu()
    def guard():
        nonlocal last_volume
        _require(time.time()<DEADLINE,'ORIGINAL20:03:57VN deadline, no reset')
        _require(cpu()-cpu_start+PRIOR_CPU_DEBIT<1490,'ORIGINAL1500CPU budget stop margin')
        _require(sha(authority)==(plan['proposed_manifest_sha256'] if published else original.PRIOR_SHA),'canonical pin changed')
        _require(monitor_health(original.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'monitor stale/unhealthy')
        original.host_headroom()
        if time.monotonic()-last_volume>10:
            subprocess.run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],
                check=True,timeout=15,stdout=subprocess.DEVNULL);last_volume=time.monotonic()
            parts={str(shadow/p['target_relative']):p for p in plan['part_links']}
            total=0
            for folder in (OLD,ACCEPTED,job) if job is not None else (OLD,ACCEPTED):
                for path in folder.rglob('*'):
                    _require(not path.is_symlink(),'unexpected output symlink')
                    if not path.is_file():continue
                    item=parts.get(str(path))
                    if item and path.samefile(original.CANDIDATE/item['source_relative']):continue
                    total+=path.stat().st_size
            _require(total<=512*1024**2,'original aggregate metadata output cap')
    guard()
    signal.alarm(max(1,int(DEADLINE-time.time())))
    with ExitStack() as stack:
        for name in json.loads((original.CANDIDATE/'packet.json').read_text())['locks']:
            f=stack.enter_context(Path(name).open('r+'));fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        job=original.ROOT/'20261111-mount-finalization-v6';job.mkdir(mode=0o750)
        atomic_json(job/'packet.json',dict(owner_approved=True,prior_acceptance_sha256=ACCEPTANCE_SHA,
            plan_sha256=PLAN_SHA,prior_cpu_upper_debit=PRIOR_CPU_DEBIT,original_total_cpu_seconds=1500,
            original_deadline_utc='2026-11-11T13:03:57Z',full_hash_cap_amendment_bytes=64*1024**3,
            prior_full_hash_bytes=accepted['hashed_bytes'],new_source_files=pins,helper_sha256=sha(__file__),
            rename_namespace=[str(physical_shadow),str(PHYSICAL/'storage')],payload_copies=0))
        # ACL legitimately changed ctime after acceptance; never waive this.
        # Rehash every exact part and pin fresh before/after stat signatures.
        fresh=verify_stage(shadow,plan,guard=guard,hash_budget=64*1024**3-accepted['hashed_bytes'])
        for key in ('verified_parts','hashed_bytes','footer_rows','row_groups','plan_sha256','wheel_sha256'):
            _require(fresh[key]==accepted[key],'accepted payload identity/footer drift')
        report=dict(accepted,**fresh)
        report['prior_installed_acceptance_sha256']=ACCEPTANCE_SHA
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
        for name,digest in pins.items():_require(sha(REPO/name)==digest,'reviewed source drift')
        guard()
        with (original.RUNTIME/'state/locks/manifest__storage_release.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            receipt=publish(shadow,original.CANDIDATE,storage,plan,report,
                expected_manifest_sha256=original.PRIOR_SHA,guard=guard,grant_readers=acl,
                prerelease_reader_check=users,rename_namespace=(physical_shadow,PHYSICAL/'storage'))
        published=True;atomic_json(job/'publication.json',receipt)
        destination=storage/plan['entry']['canonical_components'][0]
        results={}
        for user in ('bobby','thanhvuong'):
            guard();results[user]=original.reader_probe(user,destination,plan,endpoint=True,instruments=names)
        guard();atomic_json(job/'actual-user-endpoints.json',results)
        receipt.update(status='PUBLISHED_NATIVE_ETH_DERIVATIVES',actual_users=['bobby','thanhvuong'],
            prior_cpu_upper_debit=PRIOR_CPU_DEBIT,finalization_cpu_seconds=cpu()-cpu_start,
            completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),shadow_reused=True,payload_copies=0)
        atomic_json(job/'publication.json',receipt);print(json.dumps(receipt,sort_keys=True))


if __name__=='__main__':
    def interrupted(*_):raise RuntimeError('finalization deadline/interruption; retain,no retry/rollback')
    signal.signal(signal.SIGTERM,interrupted);signal.signal(signal.SIGALRM,interrupted)
    main()
