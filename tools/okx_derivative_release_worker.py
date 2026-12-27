"""Pinned offline R worker; only the reviewed host runner may invoke this."""
import hashlib
import json
import os
import resource
from pathlib import Path
import subprocess
import sys
import venv
import zipfile


def main():
    packet=json.loads(Path('/output/packet.json').read_text())
    source=Path('/tmp/support');source.mkdir()
    archive=Path('/output/source.zip')
    if hashlib.sha256(archive.read_bytes()).hexdigest()!=packet['source_zip_sha256']:
        raise RuntimeError('reviewed R source changed')
    with zipfile.ZipFile(archive) as z:
        if set(z.namelist())!=set(packet['source_files']):raise RuntimeError('source member set changed')
        for name in z.namelist():
            if Path(name).is_absolute() or '..' in Path(name).parts:raise RuntimeError('source escape')
            body=z.read(name)
            if hashlib.sha256(body).hexdigest()!=packet['source_files'][name]:raise RuntimeError('source hash mismatch')
            target=source/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
    venv.EnvBuilder(with_pip=True).create('/tmp/reader-env')
    python='/tmp/reader-env/bin/python'
    subprocess.run([python,'-m','pip','install','--disable-pip-version-check','--no-cache-dir',
        '--no-compile','--no-index','--find-links','/wheelhouse','--require-hashes',
        '-r',str(source/'requirements-reader.lock')],check=True,timeout=180)
    wheel=Path('/reader-artifact')/packet['reader']['filename']
    if hashlib.sha256(wheel.read_bytes()).hexdigest()!=packet['reader']['sha256']:
        raise RuntimeError('pinned reused reader artifact changed')
    subprocess.run([python,'-m','pip','install','--no-index','--no-deps','--no-compile',str(wheel)],check=True,timeout=30)
    subprocess.run([python,'-I','-B','-c',CHECK],check=True,timeout=packet['limits']['wall_seconds']-220)
    own=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
    accounting=dict(cpu_seconds=own.ru_utime+own.ru_stime+children.ru_utime+children.ru_stime)
    Path('/output/worker-accounting.json').write_text(json.dumps(accounting,sort_keys=True))


CHECK=r'''
import datetime as dt,gc,hashlib,json,os,pathlib,resource,sys,time,unittest
sys.path.insert(0,'/tmp/support')
import data_loader,pyarrow as pa,duckdb,pandas
pa.set_cpu_count(1);pa.set_io_thread_count(1)
assert '/tmp/reader-env/lib/python3.12/site-packages/' in data_loader.__file__
assert (pa.__version__,duckdb.__version__,pandas.__version__)==('24.0.0','1.5.5','2.3.3')
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.derivative_publish import verify_stage,plan_digest
out=pathlib.Path('/output');packet=json.loads((out/'packet.json').read_text());plan=json.loads((out/'plan.json').read_text())
assert plan_digest(plan)==packet['plan_sha256']
started=time.monotonic();last_control_check=0
def guard():
    global last_control_check
    if time.monotonic()-started>packet['limits']['wall_seconds']-220:raise RuntimeError('R worker deadline')
    if time.monotonic()-last_control_check<2:return
    if sha('/storage/_primus_metadata/release_manifest.json')!=packet['prior_manifest_sha256']:
        raise RuntimeError('canonical manifest drift; never repin')
    h=json.loads(pathlib.Path('/monitor/discord_monitor.json').read_text())
    age=time.time()-dt.datetime.fromisoformat(h['updated_at']).timestamp()
    if h.get('status')!='pass' or h.get('blocked_checks') or not 0<=age<=180:
        raise RuntimeError('monitor unhealthy/stale')
    last_control_check=time.monotonic()
guard()
for name,expected in packet['reader']['modules'].items():
    root=pathlib.Path(data_loader.__file__).parent
    if sha(root/name)!=expected:raise RuntimeError('installed reader module mismatch: '+name)
names=['tests.test_okx_derivative_publish','tests.test_okx_derivative_release',
    'tests.test_okx_derivative_books','tests.test_okx_option_contracts',
    'tests.test_data_loader_parquet','tests.test_storage_manifest','tests.test_package_namespace']
tests=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames(names))
if not tests.wasSuccessful() or tests.skipped:raise RuntimeError('matching reader/R regression failed')
report=verify_stage(out/'shadow',plan,guard=guard,hash_budget=32*1024**3)
# Account repeated whole-part integrity checks made by the real native reader.
import loaders.okx_derivative_books as native
reader_hash_bytes=0
original=native._sha
def bounded_sha(path):
    global reader_hash_bytes
    reader_hash_bytes+=pathlib.Path(path).stat().st_size
    if reader_hash_bytes>64*1024**3:raise RuntimeError('native smoke hash-read cap')
    h=hashlib.sha256()
    with open(path,'rb') as f:
        while True:
            guard();block=f.read(1024**2)
            if not block:break
            h.update(block)
    return h.hexdigest()
native._sha=bounded_sha
try:
    from collectors.okx.derivative_qualification import public_smokes
    smokes=public_smokes(out/'shadow',guard=guard)
finally:native._sha=original
# Actual canonical legacy calls remain tiny and read-only; do not scan ALL storage.
legacy=[]
window=dict(start_date='2026-08-20',end_date='2026-08-21',limit=3,check_val=True)
os.environ['HISTORICAL_MARKET_DATA_ROOT']='/storage'
# STORAGE_DIR was read at import; explicitly set the accepted canonical path.
data_loader.STORAGE_DIR=pathlib.Path('/storage')
for cls,symbol in [('CryptoBinance1m','ETHUSDT'),('CryptoBinanceSpot1m','BTCUSDT'),
                   ('BinanceFuturesMetrics5m','BTCUSDT'),('BinanceFuturesMetrics5m','ETHUSDT')]:
    guard();frame=getattr(data_loader,cls)().load(symbols=symbol,**window)
    if frame.empty:raise RuntimeError('canonical legacy smoke empty: '+cls+symbol)
    legacy.append(dict(endpoint=cls,symbol=symbol,rows=len(frame)))
guard();gc.collect();pa.default_memory_pool().release_unused()
report.update(status='R_INSTALLED_SHADOW_ACCEPTANCE_PASS',installed_reader_verified=True,
    installed_reader=data_loader.__file__,legacy_tests_passed=True,tests=tests.testsRun,
    skipped=len(tests.skipped),public_reader_smokes=smokes,legacy_actual=legacy,
    reader_checksum_bytes=reader_hash_bytes,seconds=time.monotonic()-started,
    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    versions=dict(python=sys.version.split()[0],pyarrow=pa.__version__,duckdb=duckdb.__version__,pandas=pandas.__version__),
    network_requests=0,raw_deleted=0,canonical_manifest_changed=False)
atomic_json(out/'acceptance.json',report)
print('R_INSTALLED_SHADOW_ACCEPTANCE_PASS',flush=True)
'''


if __name__=='__main__':main()
