"""Owner-approved ONE QR-r2: reuse rc10/shadow/audit, no build or network.

Original QR and QR-r1 source/registrations/evidence remain immutable. Only
the unfinished private shadow and the additive public release can change.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import zipfile

SOURCE=Path(__file__).resolve().parents[1]
REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')
BASE=RUNTIME/'state/okx_historical/phase_reference_release'
ORIGINAL=BASE/'20261112-QR-v1';PREVIOUS=BASE/'20261112-QR-v1-r1';JOB=BASE/'20261112-QR-v1-r2'
UNIT='primus-hmd-reference-qr-20261112-r2'
PRIOR='c4bb04619848eab6a2506388b66c012290fb83c7e1deec0015b4bb90500e504d'
POLICY='40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
WHEEL='primus_historical_market_data-0.1.0rc10-py3-none-any.whl'
WHEEL_SHA='879e5fb3459a9c2d8ccd68fb2d093d847c98d88706628f707f2de9c21f186d19'
BUNDLE_SHA='fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'
PROPOSED_SHA='185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a'
PINS={
    'registration.json':'56064a49040ecef4ec5bf6a09fa6d10ef3714bf02f1c463bc632edb11e0e4656',
    'audit.json':'3e614daac03bd94f4dcb3ddcfb23f13fc94b0a6c36191c8dfa28b877dae0baff',
    'shadow-reference.json':'466d6eb08cb624111623b270a308b5a89f900aeb3f3bcc061c613bdd7b1c0ba1',
    'failure.json':'adbeb9ae567799158eaa57da0ad7dd64de7bfd571a6b99af28570dd0c79dc118',
    'proposed-manifest.json':'8ea58f08ed4887e5e5bf81dea73907f6289d4809e54c0fc143ebcdda98cea352',
}
sys.path.insert(0,str(SOURCE))
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from collectors.okx.core30 import monitor_health
from collectors.okx.reference_release import BOOK_SNAPSHOT
from collectors.okx.derivative_publish import publication_rename_paths
from storage_manifest import read_release_manifest,write_release_manifest
from tools.reference_release_worker import PREFIX,TESTS,verify_network_namespace,link_public_metadata,optional_memory_peak

PYTHON='/home/bobby/pool_alpha/.venv/bin/python'


def validate_limits(registration):
    assert registration['unit']==UNIT and registration['prior_sha256']==PRIOR
    assert registration['charged_previous']==dict(cpu_seconds=18,wall_seconds=20)
    assert registration['limits']==dict(wall_seconds=880,cpu_seconds=582,metadata_bytes=256*1024**2)
    assert registration['previous_receipts']==PINS and registration['network_requests']==0


def validate_projection(previous,proposed):
    assert len(previous['datasets'])==15 and len(proposed['datasets'])==16
    assert proposed['datasets'][:-1]==previous['datasets'],'never mutate existing dataset entries'
    assert proposed['git']==previous['git'] and proposed['build']==previous['build']
    new=proposed['datasets'][-1]
    assert new['dataset_id']=='okx_core_history_v1'
    assert new['release_index_reference']==dict(path=PREFIX+'/bundle.json',sha256=BUNDLE_SHA)
    assert new['reader_artifact_reference']==dict(path=PREFIX+'/'+WHEEL,sha256=WHEEL_SHA,version='0.1.0rc10')


def receipt_checks(*,shadow_root=None):
    assert all(sha(PREVIOUS/n)==h for n,h in PINS.items()),'retained QR-r1 receipt drift'
    reg=json.loads((PREVIOUS/'registration.json').read_text())
    assert reg['prior_sha256']==PRIOR and reg['previous']['cpu_seconds']==1
    assert all(sha(PREVIOUS/'source'/n)==h for n,h in reg['source_sha256'].items()),'old frozen source drift'
    first=reg['previous']
    assert sha(ORIGINAL/'registration.json')==first['registration_sha256']
    assert sha(ORIGINAL/'bootstrap-failure-attestation.json')==first['receipt_sha256']
    old=json.loads((ORIGINAL/'registration.json').read_text())
    assert all(sha(ORIGINAL/'source'/n)==h for n,h in old['source_sha256'].items())
    failure=json.loads((PREVIOUS/'failure.json').read_text())
    assert failure['published'] is False and failure['manifest_sha256']==PRIOR and 'Invalid cross-device link' in failure['error']
    assert not (PREVIOUS/'publication.json').exists()
    shadow_root=PREVIOUS/'shadow' if shadow_root is None else Path(shadow_root)
    assert sha(PREVIOUS/'wheel'/WHEEL)==sha(shadow_root/PREFIX/WHEEL)==WHEEL_SHA
    assert sha(shadow_root/PREFIX/'bundle.json')==BUNDLE_SHA
    with zipfile.ZipFile(PREVIOUS/'wheel'/WHEEL) as archive:
        for name in archive.namelist():
            if name.endswith('.py'):
                assert archive.read(name)==(PREVIOUS/'installed'/name).read_bytes()==(SOURCE/name).read_bytes()
    manifest=PREVIOUS/'shadow/_primus_metadata/release_manifest.json'
    assert sha(manifest)==PROPOSED_SHA
    assert json.loads(manifest.read_text())==json.loads((PREVIOUS/'proposed-manifest.json').read_text())


def run_worker():
    assert SOURCE==JOB/'source','only frozen finalization worker admitted'
    reg=json.loads((JOB/'registration.json').read_text());validate_limits(reg)
    cg=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    assert cg.parent.name=='primus-build.slice' and cg.name==UNIT+'.service'
    assert (cg/'memory.max').read_text().strip()=='1073741824'
    assert (cg/'memory.swap.max').read_text().strip()=='0'
    assert (cg/'cpu.max').read_text().split()==['100000','100000']
    verify_network_namespace(reg)
    started=time.monotonic();deadline=started+870;signal.alarm(870)
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    shadow=PREVIOUS/'shadow';staged=shadow/PREFIX;destination=RUNTIME/'storage'/PREFIX
    published=False;proposed_sha=PROPOSED_SHA;last=0
    def cpu():
        return 18+int(dict(x.split() for x in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def size():
        seen=set();total=0
        for root in (ORIGINAL,PREVIOUS,JOB,destination):
            if not root.exists():continue
            for p in root.rglob('*'):
                if not p.is_file() or p.suffix=='.parquet':continue
                s=p.stat();key=(s.st_dev,s.st_ino)
                if key not in seen:seen.add(key);total+=s.st_size
        return total
    def guard(force=False):
        nonlocal last
        assert time.monotonic()<deadline and cpu()<590,'QR total CPU/wall reserve exhausted'
        if not force and time.monotonic()-last<5:return
        last=time.monotonic()
        assert sha(authority)==(proposed_sha if published else PRIOR),'manifest drift; no repin/rollback'
        assert sha('/etc/primus-hmd-volume/policy.json')==POLICY
        assert monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']
        assert size()<256*1024**2,'metadata includes ALL three attempts'
        for p,floor in ((RUNTIME/'storage',305),(RUNTIME/'releases',105)):
            s=os.statvfs(p);assert s.f_bavail*s.f_frsize>=floor*1024**3 and s.f_favail>=100000
    def run(argv,name,timeout=180):
        guard();log=JOB/(name+'.log')
        with log.open('wb') as out:
            child=subprocess.Popen(argv,cwd=SOURCE,stdout=out,stderr=subprocess.STDOUT)
            before=time.monotonic()
            try:
                while child.poll() is None:
                    guard();assert time.monotonic()-before<timeout,'child timeout '+name;time.sleep(.2)
                assert child.returncode==0,'child failed; retained '+name+'.log'
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=2)
        guard();return log.read_text()
    def smoke(root,name,**options):
        params=dict(artifact=str(PREVIOUS/'installed'),storage=str(root),**options)
        out=run([PYTHON,'-I','-B',str(SOURCE/'tools/reference_release_smoke.py'),json.dumps(params)],name)
        result=json.loads(out.strip().splitlines()[-1]);assert result['status']=='PASS'
        atomic_json(JOB/(name+'.json'),result);return result
    try:
        guard(True);receipt_checks()
        assert all(sha(SOURCE/n)==h for n,h in reg['source_sha256'].items()),'new frozen worker drift'
        run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],'mount-guard',20)
        # receipt_checks matched EVERY reader module to the retained wheel.
        # Tests below import that installation: no rebuild or install step.
        installed=PREVIOUS/'installed'
        code='''import sys,unittest,json
sys.path[:0]=%r
import data_loader,loaders.okx_selection
assert data_loader.__file__.startswith(%r) and loaders.okx_selection.__file__.startswith(%r)
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)
'''%([str(installed),str(SOURCE)],str(installed),str(installed),TESTS)
        run([PYTHON,'-I','-B','-c',code],'installed-tests')
        with ExitStack() as stack:
            for name in ('maintenance__single_heavy.lock','manifest__storage_release.lock'):
                fd=stack.enter_context((RUNTIME/'state/locks'/name).open('a'));fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(True)
            prior=read_release_manifest(RUNTIME/'storage')
            proposed=read_release_manifest(shadow);validate_projection(prior,proposed)
            assert sha(shadow/'_primus_metadata/release_manifest.json')==proposed_sha
            bundle=json.loads((staged/'bundle.json').read_text())
            proof=json.loads((staged/'qualification.json').read_text())
            assert sha(staged/'qualification.json')==bundle['qualification_reference']['sha256']==PINS['audit.json']
            assert proof['fresh_exact_all_row_readback'] and (proof['rows'],proof['parts'])==(59422,592)
            # Rehash existing numeric bytes/inodes, not re-encode or re-run
            # exact source conversion. The accepted audit binds these bytes.
            stats={};payload=0
            for profile in bundle['series']:
                for part in profile['parts']:
                    guard();p=shadow/part['path'];s=p.stat()
                    assert not p.is_symlink() and s.st_size==part['bytes'] and sha(p)==part['sha256']
                    rel=p.relative_to(staged)
                    original=RUNTIME/'state/okx_historical/phase_reference_q/20261112-v1/resume-r1/series'/rel.parts[0]/'numeric'/p.name
                    assert original.samefile(p),'must reuse exact Q inode'
                    stats[str(rel)]=(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
                    payload+=s.st_size
            assert len(stats)==592 and payload==12090924
            atomic_json(JOB/'reuse-verification.json',dict(status='PASS',parts=592,payload_bytes=payload,
                source_audit_sha256=PINS['audit.json'],inodes_reused=True,parquet_reencoded=False,stats=stats))
            book_ref=next(d for d in prior['datasets'] if d['dataset_id']=='okx_eth_coin_derivatives_v1')['release_index_reference']
            assert book_ref['sha256']==BOOK_SNAPSHOT
            original=RUNTIME/'storage'
            assert sha(original/book_ref['path'])==BOOK_SNAPSHOT
            book=json.loads((original/book_ref['path']).read_text())
            refs={r['path']:r for v in book['instruments'].values() for r in v['segments']
                  if r['path'].endswith('ETH-USD-optionchain-2026-11-01.json')}
            assert len(refs)==1
            day_ref=next(iter(refs.values()));assert sha(original/day_ref['path'])==day_ref['sha256']
            day=json.loads((original/day_ref['path']).read_text())
            from decimal import Decimal
            from loaders.okx_derivative_books import derivative_identity
            from loaders.okx_history import OkxMarketHistory
            index=OkxMarketHistory(storage_root=shadow).index_asof(instrument='ETH-USD',as_of='2026-11-01T00:01:00Z')
            held=next(n for n,v in day['members'].items() if v['status']=='PASS' and v['first_ms']<=1793491260000
                and (i:=derivative_identity(n)) is not None and i['nominal_expiry_ms']>1793491320000
                and not Decimal('.8')*Decimal(index['price'])<=Decimal(i['strike'])<=Decimal('1.2')*Decimal(index['price']))
            for item in (book_ref,book['qualification_reference'],day_ref):link_public_metadata(shadow,item)
            del day,book
            smoke(shadow,'shadow-native',native=True,held_instrument=held)
            # Pinned full reference count proof is retained; current shadow
            # smoke rechecks BOTH intervals and gap without repeating full scan.
            acl_paths=[staged,*staged.rglob('*')]
            for offset in range(0,len(acl_paths),100):
                run(['setfacl','-m','g:996:r-X',*[str(p) for p in acl_paths[offset:offset+100]]],'acl-'+str(offset),15)
            destination.parent.mkdir(parents=True,exist_ok=True)
            for parent in (destination.parent,destination.parent.parent):
                run(['setfacl','-m','g:996:r-X',str(parent)],'acl-parent-'+parent.name,15)
            assert all((p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns)==stats[str(p.relative_to(staged))]
                       for p in staged.rglob('*.parquet'))
            physical_shadow=PHYSICAL/'state/okx_historical'/shadow.relative_to(RUNTIME/'state/okx_historical')
            a,b=publication_rename_paths(shadow,RUNTIME/'storage',PREFIX,namespace=(physical_shadow,PHYSICAL/'storage'))
            guard(True);os.rename(a,b);sync_dir(destination.parent)
            files=[str(destination/'bundle.json'),str(destination/'qualification.json'),str(destination/WHEEL),str(next(destination.rglob('*.parquet')))]
            for user in ('bobby','thanhvuong'):
                check='import os,json,sys;p=json.loads(sys.argv[1]);assert all(os.access(x,os.R_OK) for x in p);'
                if user=='thanhvuong':
                    check+='assert all(not os.access(x,os.W_OK) for x in p);assert not os.access('+repr(str(JOB))+',os.R_OK|os.X_OK)'
                run(['sudo','-n','-u',user,'--','/usr/bin/python3','-I','-B','-c',check,json.dumps(files)],'acl-'+user,20)
            guard(True);assert sha(authority)==PRIOR
            write_release_manifest(RUNTIME/'storage',proposed);published=True;sync_dir(authority.parent)
            atomic_json(JOB/'publication.json',dict(status='PUBLISHED_PENDING_USER_SMOKE',manifest_sha256=proposed_sha))
        for user in ('bobby','thanhvuong'):
            params=dict(artifact=str(destination/WHEEL),artifact_sha256=WHEEL_SHA,storage=str(RUNTIME/'storage'),
                native=True,quotes=True,held_instrument=held,readonly=user=='thanhvuong',private=str(JOB),deny_write=files+[str(authority)])
            out=run(['sudo','-n','-u',user,'--',f'/home/{user}/pool_alpha/.venv/bin/python','-I','-B','-c',
                (SOURCE/'tools/reference_release_smoke.py').read_text(),json.dumps(params)],'endpoint-'+user)
            result=json.loads(out.strip().splitlines()[-1]);assert result['status']=='PASS'
            atomic_json(JOB/('endpoint-'+user+'.json'),result)
        guard(True);receipt_checks(shadow_root=RUNTIME/'storage')
        report=dict(status='PUBLISHED_Q_REFERENCE_NATIVE_SELECTION_PREFLIGHT',previous_manifest_sha256=PRIOR,
            completed_at_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),
            current_manifest_sha256=proposed_sha,reference_snapshot_sha256=BUNDLE_SHA,wheel_sha256=WHEEL_SHA,
            rows=59422,parts=592,payload_bytes=12090924,new_parquet_payload_bytes=0,metadata_bytes=size(),
            cpu_seconds_total=cpu(),wall_seconds_this_attempt=time.monotonic()-started,charged_previous_wall_seconds=20,
            peak_cgroup_bytes=optional_memory_peak(cg),network_requests=0,raw_deleted=0,
            wheel_rebuilt=False,consumer_environments_changed=False,permanent_updater_enabled=False,
            native_selection='NATIVE_ID_METADATA_HELD_INVENTORY_NOT_FACTOR_FRESHNESS_OR_FILLS')
        atomic_json(JOB/'publication.json',report);print(json.dumps(report,sort_keys=True))
    except BaseException as exc:
        atomic_json(JOB/'failure.json',dict(status='STOPPED_RETAINED',error=type(exc).__name__+': '+str(exc),
            published=published,manifest_sha256=sha(authority),cpu_seconds_total=cpu(),wall_seconds=time.monotonic()-started))
        raise


def main():
    parser=argparse.ArgumentParser();group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--run-approved',action='store_true')
    group.add_argument('--worker',action='store_true');args=parser.parse_args()
    if args.worker:
        def stop(*_):raise RuntimeError('finite QR-r2 interrupted; retain, no automatic retry')
        signal.signal(signal.SIGALRM,stop);signal.signal(signal.SIGTERM,stop)
        return run_worker()
    assert SOURCE==REPO and Path.cwd().resolve()==REPO and os.getuid()==1000
    assert subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion'
    assert not JOB.exists(),'one-use QR-r2 registration consumed; no repetition'
    assert sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==PRIOR
    assert sha('/etc/primus-hmd-volume/policy.json')==POLICY
    assert monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']
    receipt_checks()
    assert not (RUNTIME/'storage'/PREFIX).exists()
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    assert mount['status']=='ACTIVE_BINDINGS_VERIFIED'
    if args.check:
        print(json.dumps(dict(status='QR_R2_READ_ONLY_PREFLIGHT_PASS',prior_sha256=PRIOR,previous_cpu_seconds=18,
            previous_wall_seconds=20,remaining_wall_seconds=880,remaining_cpu_seconds=582,no_rebuild_fetch_reencode=True)));return
    assert os.getenv('PRIMUS_HMD_QR_FINAL_R2_20261112_APPROVED')=='approved'
    assert '/primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text(),'normal shared slot required'
    os.umask(0o027);JOB.mkdir(parents=True,exist_ok=False);source=JOB/'source';source.mkdir()
    names=[]
    for folder in ('loaders','primus','collectors/okx','tests','configs'):
        names += [p for p in (REPO/folder).rglob('*') if p.is_file() and p.suffix in {'.py','.json'}]
    names += [REPO/n for n in ('data_loader.py','storage_manifest.py','pyproject.toml','README.md','requirements-build.lock',
        'collectors/__init__.py','collectors/common/__init__.py',
        'collectors/common/storage_manifest.py','tools/finalize_okx_reference_20261112.py',
        'tools/reference_release_worker.py','tools/reference_release_smoke.py')]
    pins={}
    for origin in sorted(set(names)):
        assert not origin.is_symlink()
        relative=str(origin.relative_to(REPO));body=origin.read_bytes()
        target=source/relative;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
        pins[relative]=hashlib.sha256(body).hexdigest()
    assert sum(p.stat().st_size for p in source.rglob('*') if p.is_file())<16*1024**2
    registration=dict(status='OWNER_APPROVED_ONE_QR_FINALIZATION_NO_BUILD_FETCH',prior_sha256=PRIOR,
        previous_receipts=PINS,charged_previous=dict(cpu_seconds=18,wall_seconds=20),
        limits=dict(wall_seconds=880,cpu_seconds=582,metadata_bytes=256*1024**2),
        unit=UNIT,network_requests=0,source_sha256=pins,host_network_namespace=os.readlink('/proc/self/ns/net'),
        head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),dirty_source=True)
    validate_limits(registration);atomic_json(JOB/'registration.json',registration)
    cmd=['sudo','-n','systemd-run','--unit='+UNIT,'--wait','--pipe','--collect','--uid=1000','--gid=1000',
        '--working-directory='+str(source),'--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=MemoryHigh=768M','--property=MemoryMax=1G','--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=RuntimeMaxSec=880','--property=TimeoutStopSec=5','--property=KillMode=control-group',
        '--property=Restart=no','--property=PrivateNetwork=yes','--property=ReadOnlyPaths='+str(REPO),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        PYTHON,'-I','-B',str(source/'tools/finalize_okx_reference_20261112.py'),'--worker']
    atomic_json(JOB/'launch-argv.json',cmd)
    raise SystemExit(subprocess.run(cmd,timeout=900).returncode)


if __name__=='__main__':main()
