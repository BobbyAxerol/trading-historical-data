"""Exact owner-approved native CORE30 release; no market fetch/image build/prune.

Download hash-locked dependency wheels, then build/test an installed reader in
an offline existing-image worker. Publish only after durable real acceptance.
"""
from __future__ import annotations
import base64
from contextlib import ExitStack
import datetime as dt
import fcntl
import grp
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
OKX=RUNTIME/'state/okx_historical'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME='primus-hmd-okx-native-release'


def main():
    if (len(sys.argv)!=1 or os.getuid()!=1000 or Path.cwd().resolve()!=REPO
            or os.environ.get('PRIMUS_HMD_OKX_NATIVE_RELEASE_APPROVED')!='approved'):
        raise SystemExit('exact no-argument Bobby checkout/scoped approval required')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    sys.path.insert(0,str(REPO))
    from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
    from collectors.okx.native_release import prepare_candidate,promote,CORE_SHA,AUDIT_SHA,ACCEPTANCE_SHA
    from storage_manifest import read_release_manifest
    monitor=RUNTIME/'state/monitoring/discord_monitor.json'
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    before_sha=sha(authority); before=read_release_manifest(RUNTIME/'storage')
    if any(d['dataset_id']=='okx_orderbook_v1' for d in before['datasets']):
        raise SystemExit('OKX already released; no new run or overwrite')
    pins={OKX/'phase_h03_core30/20261005-20261103/result.json':CORE_SHA,
          OKX/'phase_h04_public_reader/20261109T045600Z/profile-audit.json':AUDIT_SHA,
          OKX/'phase_h04_core30_acceptance/20261109T041437Z/result.json':ACCEPTANCE_SHA}
    for path,digest in pins.items():
        if sha(path)!=digest: raise SystemExit('accepted source/evidence pin changed')
    def guard():
        health=json.loads(monitor.read_text())
        age=time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
        if not 0<=age<=180 or health.get('status')!='pass' or health.get('blocked_checks'):
            raise RuntimeError('fresh passing monitor required')
        if sha(authority)!=before_sha: raise RuntimeError('authority changed; stop, never restore over it')
        if shutil.disk_usage(RUNTIME).free<105*1024**3: raise RuntimeError('105GiB reserve required')
    guard(); os.umask(0o027)
    gid=grp.getgrnam('primus-market-data-readers').gr_gid
    stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    root=OKX/'phase_h04_native_release'; root.mkdir(exist_ok=True)
    job=root/stamp; job.mkdir()
    artifact=RUNTIME/'releases/okx-core30'/stamp; artifact.mkdir(parents=True)
    wheelhouse=artifact/'wheelhouse'; wheelhouse.mkdir()
    files=['pyproject.toml','README.md','requirements-reader.lock','requirements-build.lock',
           'data_loader.py','storage_manifest.py','primus/__init__.py','primus/historical_market_data/__init__.py',
           'collectors/__init__.py','collectors/common/__init__.py','collectors/common/storage_manifest.py',
           'collectors/okx/__init__.py','collectors/okx/numeric_archive.py','collectors/okx/core30.py',
           'collectors/okx/profile_audit.py','collectors/okx/native_release.py','collectors/okx/native_release_check.py',
           'configs/okx_native_profile_20261109.json','configs/okx_archive_documentary_evidence_20261109.json',
           'tests/__init__.py','tests/test_okx_numeric_archive.py','tests/test_okx_archive_reader.py',
           'tests/test_okx_core30.py','tests/test_okx_public_replay.py','tests/test_okx_profile_audit.py',
           'tests/test_okx_native_release.py','tests/test_storage_manifest.py','tests/test_package_namespace.py',
           'tests/test_data_loader_parquet.py']
    files+=sorted(str(p.relative_to(REPO)) for p in (REPO/'loaders').glob('*.py'))
    memory=io.BytesIO(); hashes={}
    with zipfile.ZipFile(memory,'w',zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            body=(REPO/path).read_bytes();hashes[path]=hashlib.sha256(body).hexdigest();archive.writestr(path,body)
    bundle=memory.getvalue(); source_tree=hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest()
    epoch=int(subprocess.check_output(['git','log','-1','--format=%ct'],text=True).strip())
    relative=Path('crypto/okx/orderbook_l400/version=v1')/f'snapshot={stamp}'
    packet=dict(status='OWNER_APPROVED_NATIVE_CORE30_RELEASE',image=IMAGE,source_sha256=hashes,
        source_tree_sha256=source_tree,source_zip_sha256=hashlib.sha256(bundle).hexdigest(),
        source_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),dirty_source=True,
        runner_sha256=sha(__file__),worker_sha256=packet_worker_sha,prior_manifest_sha256=before_sha,source_date_epoch=epoch,
        input_pins={str(p):s for p,s in pins.items()},release_relative=str(relative),
        limits=dict(cpu=2,memory_bytes=3*1024**3,pids=128,tmpfs_bytes=1024**3,wall_seconds=1800,
                    cpu_seconds=1500,report_bytes=128*1024**2,free_floor_bytes=105*1024**3,
                    wheelhouse_bytes=512*1024**2),new_archive_fetch=False,raw_deleted=0)
    atomic_json(job/'packet.json',packet)
    (artifact/'source.zip').write_bytes(bundle)
    atomic_json(artifact/'source.json',packet)
    common=['sudo','-n','docker','run','--rm','--pull','never','-i','--name',NAME,'--read-only',
            '--cap-drop','ALL','--pids-limit','128','--cpus','2','--memory','3g','--memory-swap','3g',
            '--user','1000:1000','--tmpfs','/tmp:rw,exec,nosuid,size=1g',
            '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
            '--mount',f'type=bind,src={artifact},dst=/artifact',
            '--mount',f'type=bind,src={job},dst=/output',
            '--mount',f'type=bind,src={monitor.parent},dst=/monitor,readonly',
            '--mount',f'type=bind,src={authority.parent},dst=/authority,readonly']
    def run_worker(source,*,network,timeout,log_name,public_storage=False):
        mounts=['--mount',f'type=bind,src={RUNTIME}/storage,dst=/storage,readonly'] if public_storage else []
        argv=common+mounts+['--network',network,'--entrypoint','python',IMAGE,'-B','-']
        atomic_json(job/(log_name+'.argv.json'),dict(argv=argv,stdin_sha256=hashlib.sha256(source.encode()).hexdigest(),timeout=timeout))
        with (job/log_name).open('wb') as log:
            try: result=subprocess.run(argv,input=source.encode(),stdout=log,stderr=subprocess.STDOUT,timeout=timeout)
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo','-n','docker','stop','--timeout','5',NAME],stdout=log,stderr=subprocess.STDOUT,check=False)
                raise RuntimeError('finite worker timed out; all inputs retained')
        if result.returncode: raise RuntimeError(f'{log_name} failed ({result.returncode}); inspect exact retained log')
        guard()
    with ExitStack() as stack:
        for path in (OKX/'phase_h03_numeric30/pilot.lock',OKX/'phase_h03_estimate/pilot.lock',
                     OKX/'phase_h09_raw30/batch.lock',OKX/'phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            handle=stack.enter_context(path.open('a'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        print('NATIVE_RELEASE_JOB='+str(job),flush=True)
        # Package-index requests only. No provider credentials, .env or source
        # bind. All inputs are supplied by the exact reviewed source archive.
        download="""
import base64,io,pathlib,subprocess,sys,zipfile
with zipfile.ZipFile(io.BytesIO(base64.b64decode(BUNDLE))) as source:
    for name in ('requirements-reader.lock','requirements-build.lock'):
        pathlib.Path('/tmp',name).write_bytes(source.read(name))
for name in ('requirements-reader.lock','requirements-build.lock'):
    subprocess.run([sys.executable,'-m','pip','download','--disable-pip-version-check','--no-cache-dir',
        '--require-hashes','--only-binary=:all:','--retries','1','--timeout','15','-r','/tmp/'+name,
        '--dest','/artifact/wheelhouse'],check=True,timeout=140)
if sum(p.stat().st_size for p in pathlib.Path('/artifact/wheelhouse').iterdir())>512*1024**2:
    raise RuntimeError('dependency wheelhouse cap')
"""
        cached=RUNTIME/'releases/okx-core30/20261109T055910Z'
        cached_source=cached/'source.json'
        if cached_source.exists() and all(json.loads(cached_source.read_text())['source_sha256'][p]==hashes[p]
                                         for p in ('requirements-reader.lock','requirements-build.lock')):
            for wheel in (cached/'wheelhouse').iterdir():
                if wheel.is_symlink() or wheel.suffix!='.whl':raise RuntimeError('unexpected cached dependency input')
                os.link(wheel,wheelhouse/wheel.name)
            atomic_json(job/'dependency-reuse.json',dict(source=str(cached),network_requests=0,
                wheels={p.name:sha(p) for p in wheelhouse.iterdir()},validation='pip --require-hashes remains mandatory'))
        else:
            run_worker('BUNDLE='+repr(base64.b64encode(bundle).decode())+'\n'+download,
                       network='bridge',timeout=300,log_name='dependency-download.log')
        guard()
        proposed=prepare_candidate(aggregate_path=next(iter(pins)),
            policy_path=REPO/'configs/okx_native_profile_20261109.json',
            documentary_path=REPO/'configs/okx_archive_documentary_evidence_20261109.json',
            candidate=job/'candidate',release_relative=relative,previous=before)
        atomic_json(job/'proposed.json',proposed)
        atomic_json(job/'prior-manifest.json',before)
        offline=(REPO/'tools/okx_native_release_worker.py').read_text()
        worker='PACKET='+repr(packet)+'\n'+offline
        run_worker(worker,network='none',timeout=1800,log_name='acceptance.log')
        acceptance=json.loads((job/'real-reader-result.json').read_text())
        wheel_info=json.loads((job/'wheel.json').read_text())
        if (acceptance['status']!='PASS_NATIVE_PRICE_LEVEL_REPLAY' or acceptance['verified_parts']!=120
                or acceptance['native_rows']!=393826385): raise RuntimeError('real acceptance missing')
        for path,digest in hashes.items():
            if sha(REPO/path)!=digest: raise RuntimeError('reviewed source changed while checking')
        if sha(__file__)!=packet['runner_sha256']:
            raise RuntimeError('runner source changed')
        if sha(REPO/'tools/okx_native_release_worker.py')!=packet_worker_sha:
            raise RuntimeError('worker source changed')
        wheel=artifact/wheel_info['filename']
        if sha(wheel)!=wheel_info['sha256']: raise RuntimeError('reader wheel mutated')
        staged=job/'candidate'/relative
        # Consumer-readable code artifact and real evidence, no private paths.
        shutil.copyfile(wheel,staged/wheel.name)
        atomic_json(staged/'reader-artifact.json',dict(wheel_info,source_commit=packet['source_commit'],
            source_tree_sha256=source_tree,dirty_source=True,package_install='EXPLICIT_CONSUMER_ACTION_REQUIRED'))
        public_acceptance={k:v for k,v in acceptance.items() if k not in ('parts','queries')}
        atomic_json(staged/'reader-acceptance.json',public_acceptance)
        # Exact dataset ACL only; linked source files remain unreachable through
        # private state parents. Do not modify any user/global group membership.
        acl_paths=[staged,*sorted(staged.rglob('*'))]
        for offset in range(0,len(acl_paths),100):
            subprocess.run(['setfacl','-m',f'g:{gid}:r-X',*[str(p) for p in acl_paths[offset:offset+100]]],check=True)
        sync_dir(staged)
        destination=RUNTIME/'storage'/relative
        destination.parent.mkdir(parents=True,exist_ok=True)
        lock=RUNTIME/'state/locks/manifest__storage_release.lock'
        with lock.open('a') as handle:
            fcntl.flock(handle,fcntl.LOCK_EX)
            guard()
            if destination.exists(): raise RuntimeError('immutable destination already exists')
            os.rename(staged,destination);sync_dir(destination.parent)
            entry=dict(proposed['entry'],reader_artifact_reference=dict(path=str(relative/wheel.name),sha256=wheel_info['sha256']),
                reader_source_tree_sha256=source_tree,reader_version='0.1.0rc7')
            receipt=promote(RUNTIME/'storage',entry=entry,expected_manifest_sha256=before_sha)
        publication=dict(status='PUBLISHED_PENDING_POST_SMOKE',**receipt,entry=entry,
            bundle_sha256=proposed['bundle_sha256'],raw_deleted=0,consumer_environments_changed=False,
            completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),
            disk_free_bytes=shutil.disk_usage(RUNTIME).free,new_parquet_payload_bytes=0)
        atomic_json(job/'publication.json',publication)
        before_sha=receipt['current_sha256']
        post="""
import json,pathlib,subprocess,sys,venv
venv.EnvBuilder(with_pip=True).create('/tmp/public-env')
python='/tmp/public-env/bin/python'
with __import__('zipfile').ZipFile('/artifact/source.zip') as source:
    pathlib.Path('/tmp/reader.lock').write_bytes(source.read('requirements-reader.lock'))
subprocess.run([python,'-m','pip','install','--no-index','--no-cache-dir','--find-links','/artifact/wheelhouse',
    '--require-hashes','-r','/tmp/reader.lock'],check=True,timeout=60)
wheel=next(pathlib.Path('/artifact').glob('primus_historical_market_data-0.1.0rc7-*.whl'))
subprocess.run([python,'-m','pip','install','--no-index','--no-deps',str(wheel)],check=True,timeout=30)
code=r'''
import hashlib,json,pathlib
from data_loader import HistoricalDataCoverage,HistoricalOrderBook
reports=[]
for product in ('BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'):
    req=dict(venue='OKX',instruments=[product],start_date='2026-10-20T00:00:01Z',end_date='2026-10-20T00:00:02Z',end_exclusive=True)
    coverage=HistoricalDataCoverage(storage_root='/storage').check(req).require('book_replay').require('native_quantity')
    with HistoricalOrderBook(storage_root='/storage').open_replay(**req,target_bytes=65536) as replay:
        batch=next(replay.iter_batches(),None)
        reports.append(dict(instrument=product,rows=0 if batch is None else batch.num_rows,quality=coverage.as_dict(),stats=replay.stats))
pathlib.Path('/output/public-smoke.json').write_text(json.dumps(dict(status='PASS',reports=reports),indent=2,sort_keys=True))
print('ACTUAL_CANONICAL_PUBLIC_READER_SMOKE_PASS')
'''
subprocess.run([python,'-I','-B','-c',code],check=True,timeout=90)
"""
        run_worker(post,network='none',timeout=180,log_name='public-smoke.log',public_storage=True)
        publication['status']='PUBLISHED';publication['public_smoke_sha256']=sha(job/'public-smoke.json')
        atomic_json(job/'publication.json',publication)
        print('NATIVE_RELEASE_PUBLISHED='+str(job/'publication.json'),flush=True)


if __name__=='__main__':
    # The worker is a separate reviewed source, not dynamically fetched code.
    packet_worker_sha=hashlib.sha256((REPO/'tools/okx_native_release_worker.py').read_bytes()).hexdigest()
    main()
