"""One-use owner-approved T1 pilot. --check is strictly read-only."""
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

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
S1=RUNTIME/'state/okx_historical/phase_h06_supplement/20261112-S1-v1'
OUTPUT=RUNTIME/'state/okx_historical/phase_h06_nonbook/20261112-T1-v1'
NAME='primus-hmd-okx-nonbook-t1-20261112-v1'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MANIFEST='185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a'
POLICY='40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
IDENTITY=Path('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json')
LEASES=[RUNTIME/'state/okx_historical'/p for p in ('phase_h03_numeric30/pilot.lock',
    'phase_h03_estimate/pilot.lock','phase_h09_raw30/batch.lock','phase_h02/metadata.lock')]
SOURCES=['collectors/__init__.py','collectors/okx/__init__.py', *[f'collectors/okx/{n}.py' for n in
    ('catalog','client','numeric_archive','core30','core_history','history_storage','history_ingest',
     'supplement_plan','nonbook_archive_plan','nonbook_archive','nonbook_transport','nonbook_t1')],
    'tools/nonbook_t1_worker.py','tools/run_okx_nonbook_t1_20261112.py']
TESTS=['tests.test_okx_nonbook_t1','tests.test_okx_nonbook_transport','tests.test_okx_nonbook_archive',
    'tests.test_okx_nonbook_archive_plan','tests.test_okx_history_ingest','tests.test_okx_core_history']


def main():
    parser=argparse.ArgumentParser()
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check',action='store_true');modes.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    sys.path.insert(0,str(REPO))
    from collectors.okx.nonbook_t1 import inventory, INVENTORY
    from collectors.okx.numeric_archive import sha, atomic_json
    from collectors.okx.core30 import monitor_health
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO:
        raise SystemExit('exact Bobby checkout required')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    if OUTPUT.exists():
        raise SystemExit('T1 registered already; no second activation/reset/retry')
    plan,tasks,_,catalog_hashes=inventory(S1)
    if sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')!=MANIFEST or sha('/etc/primus-hmd-volume/policy.json')!=POLICY:
        raise SystemExit('authority/policy drift')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    if mount['status']!='ACTIVE_BINDINGS_VERIFIED' or not monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']:
        raise SystemExit('exact mount/fresh monitor required')
    if int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024 < 4*1024**3:
        raise SystemExit('host memory floor4GiB')
    for path,gib in ((RUNTIME/'storage',305),(RUNTIME/'logs',105)):
        s=os.statvfs(path)
        if s.f_bavail*s.f_frsize < gib*1024**3 or s.f_favail < 100000:
            raise SystemExit('disk/inode floor')
    with ExitStack() as stack:
        for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
            handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    facts=dict(name=NAME,output=str(OUTPUT),image=IMAGE,manifest_sha256=MANIFEST,policy_sha256=POLICY,
        identity_sha256=sha(IDENTITY),limits=plan['proposed_limits'],catalog_sha256=catalog_hashes,
        inventory_sha256=INVENTORY,tasks=tasks,pilot_file_keys=plan['pilot_file_keys'])
    if args.check:
        print(json.dumps(dict(status='PREFLIGHT_PASS_NOT_STARTED',files=248,pilot=8,
            inventory_sha256=INVENTORY,limits=plan['proposed_limits']),sort_keys=True));return
    if os.environ.get('PRIMUS_HMD_OKX_T1_20261112_APPROVED')!='approved':
        raise SystemExit('exact T1 approval required')
    before={name:sha(REPO/name) for name in SOURCES}
    test_hashes={n.replace('.','/')+'.py':sha(REPO/(n.replace('.','/')+'.py')) for n in TESTS}
    cmd=['/usr/local/bin/primus-build','--','/home/bobby/pool_alpha/.venv/bin/python','-B','-m','unittest',*TESTS]
    tested=subprocess.run(cmd,text=True,capture_output=True,timeout=120)
    print(tested.stdout,end='');print(tested.stderr,end='',file=sys.stderr);tested.check_returncode()
    if before!={n:sha(REPO/n) for n in SOURCES} or test_hashes!={n:sha(REPO/n) for n in test_hashes}:
        raise SystemExit('source/tests changed during verification')
    os.umask(0o027);OUTPUT.mkdir(parents=True,exist_ok=False)
    data=io.BytesIO()
    with zipfile.ZipFile(data,'w',zipfile.ZIP_DEFLATED) as z:
        for name in SOURCES:
            p=REPO/name
            if p.is_symlink() or p.stat().st_size>1024**2:raise RuntimeError('unsafe source')
            z.writestr(name,p.read_bytes())
    raw=data.getvalue()
    with (OUTPUT/'source.zip').open('xb') as f:
        f.write(raw);f.flush();os.fsync(f.fileno())
    registration=dict(facts,status='OWNER_APPROVED_ONE_USE_T1',source_sha256=before,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),output_device=OUTPUT.stat().st_dev,
        registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),deadline_epoch=time.time()+5400,
        clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        dirty_source=subprocess.run(['git','diff','--quiet','HEAD','--',*SOURCES]).returncode!=0,
        test_receipt=dict(command=cmd,returncode=tested.returncode,stdout=tested.stdout,stderr=tested.stderr,test_sha256=test_hashes),
        pilot_review_is_not_error_retry=True,old_budgets_reset=False,raw_deleted=0)
    atomic_json(OUTPUT/'registration.json',registration)
    bootstrap=("import hashlib,sys,zipfile,runpy;from pathlib import Path;p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={registration['source_zip_sha256']!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');runpy.run_path('/tmp/source/tools/nonbook_t1_worker.py',run_name='__main__')")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,'--restart','no','--read-only',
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
    argv+=['--entrypoint','python',IMAGE,'-I','-B','-c',bootstrap]
    atomic_json(OUTPUT/'argv.json',argv)
    cid=subprocess.check_output(argv,text=True,timeout=45).strip()
    atomic_json(OUTPUT/'launch.json',dict(container_id=cid,name=NAME,restart=False))
    print(json.dumps(dict(status='STARTED_FINITE_T1_EIGHT_FILE_PILOT',container_id=cid,output=str(OUTPUT)),sort_keys=True))


if __name__=='__main__':main()
