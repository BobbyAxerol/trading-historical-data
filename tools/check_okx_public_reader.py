"""Finite matching-source SDK checks; no fetch, publish, install or prune."""
from __future__ import annotations
import base64
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
OKX=RUNTIME/'state/okx_historical'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME='primus-hmd-okx-public-reader-check'
PREVIOUS=OKX/'phase_h04_core30_acceptance/20261109T041437Z/result.json'
PREVIOUS_SHA='68fc662c08737eeeff6880c8465b558cbc12166f0bc6564b65342d4f27fa24f7'
CORE30_SHA='4c88b9e9ba13d07c9fb8d5bc82f182f7fbb4c4d957b5e389d01df60aff8d8d2e'


def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    if (os.getuid()!=1000 or Path.cwd().resolve()!=REPO or
            os.environ.get('PRIMUS_HMD_OKX_PUBLIC_READER_CHECK_APPROVED')!='approved'):
        raise SystemExit('exact Bobby checkout/scoped reader check required')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    if sha(PREVIOUS)!=PREVIOUS_SHA:raise SystemExit('prior whole-artifact acceptance pin changed')
    if sha(OKX/'phase_h03_core30/20261005-20261103/result.json')!=CORE30_SHA:
        raise SystemExit('completed CORE30 aggregate changed')
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    monitor=RUNTIME/'state/monitoring/discord_monitor.json'
    manifest_sha=sha(authority)

    def guard():
        health=json.loads(monitor.read_text())
        age=time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
        if not 0<=age<=180 or health.get('status')!='pass' or health.get('blocked_checks'):
            raise SystemExit('fresh healthy monitor required')
        if sha(authority)!=manifest_sha:raise SystemExit('canonical authority changed; no restore')
        if shutil.disk_usage(RUNTIME).free<106*1024**3:raise SystemExit('105GiB reserve plus report headroom required')

    guard();os.umask(0o027)
    files=['data_loader.py','storage_manifest.py','primus/__init__.py','primus/historical_market_data/__init__.py',
           'collectors/__init__.py','collectors/common/__init__.py','collectors/common/storage_manifest.py',
           'collectors/okx/__init__.py','collectors/okx/numeric_archive.py','collectors/okx/core30.py',
           'collectors/okx/profile_audit.py','tests/test_okx_profile_audit.py',
           'tests/__init__.py','tests/test_storage_manifest.py','tests/test_okx_numeric_archive.py',
           'tests/test_okx_archive_reader.py','tests/test_okx_core30.py','tests/test_okx_public_replay.py',
           'tests/test_package_namespace.py','tests/test_data_loader_parquet.py']
    files+=sorted(str(p.relative_to(REPO)) for p in (REPO/'loaders').glob('*.py'))
    buffer=io.BytesIO();hashes={}
    with zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            data=(REPO/path).read_bytes();hashes[path]=hashlib.sha256(data).hexdigest();archive.writestr(path,data)
    root=OKX/'phase_h04_public_reader';root.mkdir(exist_ok=True)
    job=root/dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ');job.mkdir()
    packet=dict(image=IMAGE,source_sha256=hashes,runner_sha256=sha(__file__),manifest_sha256=manifest_sha,
                previous_acceptance_sha256=PREVIOUS_SHA,core30_result_sha256=CORE30_SHA,okx_input_root=str(OKX),
                real_profile_scope=dict(beth_whole_days=30,other_products_days=['2026-10-05','2026-10-20','2026-11-03'],
                    other_product_day_message_cap=4096,parts=39,rehash_byte_cap=8*1024**3),deadline_epoch=time.time()+300,
                limits=dict(wall_seconds=300,cpu_seconds=240,output_bytes=64*1024**2,free_floor_bytes=105*1024**3),
                network_requests=0,raw_deleted=0,canonical_writes=False,consumer_install=False)
    worker="""
import base64, datetime as dt, gc, hashlib, io, json, os, pathlib, resource, shutil, subprocess, sys, time, unittest, zipfile
os.umask(0o027)
resource.setrlimit(resource.RLIMIT_CPU,(240,241))
started=time.monotonic()
pathlib.Path('/tmp/source.zip').write_bytes(base64.b64decode(BUNDLE))
sys.path.insert(0,'/tmp/source.zip')
import pyarrow as pa, pandas as pd, duckdb
pa.set_cpu_count(1);pa.set_io_thread_count(1)
from collectors.okx.numeric_archive import atomic_json, sha
def guard():
    if time.time()>PACKET['deadline_epoch']:raise RuntimeError('deadline')
    if sha(pathlib.Path('/canonical/release_manifest.json'))!=PACKET['manifest_sha256']:raise RuntimeError('canonical authority changed')
    health=json.loads(pathlib.Path('/monitor/discord_monitor.json').read_text())
    age=time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
    if not 0<=age<=180 or health.get('status')!='pass' or health.get('blocked_checks'):raise RuntimeError('monitor unhealthy/stale')
    if shutil.disk_usage(OUTPUT).free<PACKET['limits']['free_floor_bytes']:raise RuntimeError('free reserve')
    if sum(p.stat().st_size for p in pathlib.Path(OUTPUT).rglob('*') if p.is_file())>PACKET['limits']['output_bytes']:raise RuntimeError('output cap')
guard()
suite=unittest.defaultTestLoader.loadTestsFromNames(['tests.test_okx_numeric_archive','tests.test_okx_archive_reader',
    'tests.test_okx_core30','tests.test_okx_public_replay','tests.test_okx_profile_audit','tests.test_storage_manifest',
    'tests.test_package_namespace','tests.test_data_loader_parquet'])
result=unittest.TextTestRunner(verbosity=2).run(suite)
atomic_json(pathlib.Path(OUTPUT)/'tests.json',dict(passed=result.wasSuccessful(),tests=result.testsRun,
    skipped=len(result.skipped),failures=len(result.failures),errors=len(result.errors),source_sha256=PACKET['source_sha256']))
if not result.wasSuccessful() or result.skipped:raise SystemExit('matching-source tests not fully passing')
guard()
# Separate process with ONLY packaged reader modules on the injected path.
with zipfile.ZipFile('/tmp/source.zip') as original,zipfile.ZipFile('/tmp/reader.zip','w') as reader:
    for name in original.namelist():
        if name in ('data_loader.py','storage_manifest.py') or name.startswith(('loaders/','primus/')):
            reader.writestr(name,original.read(name))
smoke=subprocess.run([sys.executable,'-I','-B','-c',
    "import sys;sys.path.insert(0,'/tmp/reader.zip');import data_loader;from primus import historical_market_data as h;assert '/tmp/reader.zip/' in data_loader.__file__;assert h.HistoricalOrderBook is data_loader.HistoricalOrderBook;assert not any(x=='collectors' or x.startswith('collectors.') for x in sys.modules);print('READER_ONLY_IMPORT_PASS')"],
    check=True,capture_output=True,text=True,timeout=30)
print(smoke.stdout,flush=True)
from loaders.okx_replay import HistoricalDataCoverage,HistoricalOrderBook,BookReplayUnavailable
request=dict(venue='OKX',instruments=['BETH-ETH'],start_date='2026-10-05T00:00:00Z',
             end_date='2026-11-04T00:00:00Z',end_exclusive=True,depth=100,check_val=True)
coverage=HistoricalDataCoverage(storage_root='/storage').check(request).as_dict()
if coverage.get('book_replay') or 'OKX_NOT_RELEASED' not in coverage.get('reason',''):raise RuntimeError('unexpected actual canonical gate disposition')
try:HistoricalOrderBook(storage_root='/storage').open_replay(**request)
except BookReplayUnavailable:pass
else:raise RuntimeError('actual canonical replay was not fail-closed')
guard()
from collectors.okx.profile_audit import run as audit_real_profile
profile_audit=audit_real_profile(OUTPUT,guard=guard)
guard()
suite=None;result=None
collected=gc.collect();pa.default_memory_pool().release_unused()
report=dict(status='SDK_OFFLINE_PASS_REAL_RELEASE_BLOCKED',fixture_qualification='SYNTHETIC_ONLY',
    actual_coverage=coverage,profile_audit=profile_audit,reader_only_import=True,consumer_released=False,consumer_installed=False,
    raw_deleted=0,prior_full_artifact_acceptance_sha256=PACKET['previous_acceptance_sha256'],
    runtime=dict(python=sys.version.split()[0],pandas=pd.__version__,pyarrow=pa.__version__,duckdb=duckdb.__version__),
    pinned_reader_dependency_acceptance=False,seconds=time.monotonic()-started,cpu_seconds=time.process_time(),
    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    cleanup=dict(gc_collected=collected,arrow_allocated_bytes=pa.total_allocated_bytes(),arrow_release_attempted=True))
atomic_json(pathlib.Path(OUTPUT)/'result.json',report)
print(json.dumps(report,sort_keys=True),flush=True)
"""
    source='BUNDLE='+repr(base64.b64encode(buffer.getvalue()).decode())+'\nOUTPUT='+repr(str(job))+'\nPACKET='+repr(packet)+'\n'+worker
    packet['stdin_sha256']=hashlib.sha256(source.encode()).hexdigest()
    argv=['sudo','-n','docker','run','--rm','--pull','never','--name',NAME,'--network','none','--read-only',
          '--cap-drop','ALL','--pids-limit','128','--cpus','1','--memory','2g','--memory-swap','2g',
          '--user','1000:1000','--tmpfs','/tmp:rw,noexec,nosuid,size=128m',
          '--mount',f'type=bind,src={OKX},dst={OKX},readonly',
          '--mount',f'type=bind,src={job},dst={job}',
          '--mount',f'type=bind,src={monitor.parent},dst=/monitor,readonly',
          '--mount',f'type=bind,src={authority.parent},dst=/storage/_primus_metadata,readonly',
          '--mount',f'type=bind,src={authority.parent},dst=/canonical,readonly',
          '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','--entrypoint','python',IMAGE,'-B','-']
    # stdin requires interactive pipes, not a TTY; do not put a large source ZIP
    # into a single argv argument or bind-mount the live checkout.
    argv.insert(5,'-i')
    with ExitStack() as stack:
        for path in (OKX/'phase_h03_numeric30/pilot.lock',OKX/'phase_h03_estimate/pilot.lock',
                     OKX/'phase_h09_raw30/batch.lock',OKX/'phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            handle=stack.enter_context(path.open('a'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        guard()
        with (job/'packet.json').open('x') as handle:
            json.dump(dict(packet,argv=argv),handle,indent=2,sort_keys=True);handle.flush();os.fsync(handle.fileno())
        print('PUBLIC_READER_CHECK='+str(job),flush=True)
        with (job/'worker.log').open('wb') as log:
            try:process=subprocess.run(argv,input=source.encode(),stdout=log,stderr=subprocess.STDOUT,timeout=300)
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo','-n','docker','stop','--timeout','5',NAME],stdout=log,stderr=subprocess.STDOUT,check=False)
                raise SystemExit('bounded check timed out; no input was deleted')
        guard()
        with (job/'host-result.json').open('x') as handle:
            json.dump(dict(exit_code=process.returncode,completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),raw_deleted=0),handle)
            handle.flush();os.fsync(handle.fileno())
        print('PUBLIC_READER_CHECK_EXIT='+str(process.returncode),flush=True)
        raise SystemExit(process.returncode)


if __name__=='__main__':main()
