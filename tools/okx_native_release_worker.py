"""Offline build/install/check worker; invoked only by release_okx_core30.py."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time
import venv
import zipfile

os.umask(0o027)
resource.setrlimit(resource.RLIMIT_CPU,(1500,1501))
started=time.monotonic()
source=Path('/tmp/source');source.mkdir()
with zipfile.ZipFile('/artifact/source.zip') as archive:
    for name in archive.namelist():
        path=Path(name)
        if path.is_absolute() or '..' in path.parts: raise RuntimeError('source path')
        body=archive.read(name)
        if hashlib.sha256(body).hexdigest()!=PACKET['source_sha256'][name]: raise RuntimeError('reviewed source hash')
        target=source/path;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
venv.EnvBuilder(with_pip=True).create('/tmp/reader-env')
python='/tmp/reader-env/bin/python'
subprocess.run([python,'-m','pip','install','--disable-pip-version-check','--no-cache-dir','--no-index',
    '--find-links','/artifact/wheelhouse','--require-hashes','-r',str(source/'requirements-reader.lock'),
    '-r',str(source/'requirements-build.lock')],check=True,timeout=180)
env=dict(os.environ,SOURCE_DATE_EPOCH=str(PACKET['source_date_epoch']))
subprocess.run([python,'-m','build','--wheel','--no-isolation','--outdir','/artifact',str(source)],
    env=env,check=True,timeout=90)
wheels=list(Path('/artifact').glob('primus_historical_market_data-0.1.0rc7-*.whl'))
if len(wheels)!=1: raise RuntimeError('one expected additive reader wheel required')
subprocess.run([python,'-m','pip','install','--no-index','--no-deps',str(wheels[0])],check=True,timeout=30)
with zipfile.ZipFile('/tmp/tests.zip','w',zipfile.ZIP_DEFLATED) as tests:
    for path in source.rglob('*.py'):
        name=str(path.relative_to(source))
        if name.startswith(('tests/','collectors/')): tests.writestr(name,path.read_bytes())
# -I and a tests/collectors-only ZIP: reader imports MUST resolve from the
# installed wheel, not the checkout or the build directory.
check=r'''
import datetime as dt,hashlib,json,pathlib,resource,shutil,sys,time,unittest
sys.path.insert(0,'/tmp/tests.zip')
import data_loader,pandas,pyarrow,duckdb
from primus import historical_market_data as h
assert '/tmp/reader-env/lib/python3.12/site-packages/data_loader.py'==data_loader.__file__
assert h.HistoricalOrderBook is data_loader.HistoricalOrderBook
assert pandas.__version__=='2.3.3' and pyarrow.__version__=='24.0.0' and duckdb.__version__=='1.5.5'
from collectors.okx.numeric_archive import atomic_json,sha
output=pathlib.Path('/output');packet=json.loads((output/'packet.json').read_text())
started=time.monotonic()
def guard():
    if time.monotonic()-started>1500:raise RuntimeError('check deadline')
    if sha(pathlib.Path('/authority/release_manifest.json'))!=packet['prior_manifest_sha256']:raise RuntimeError('authority changed')
    health=json.loads(pathlib.Path('/monitor/discord_monitor.json').read_text())
    age=time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
    if not 0<=age<=180 or health.get('status')!='pass' or health.get('blocked_checks'):raise RuntimeError('unhealthy monitor')
    if shutil.disk_usage(output).free<packet['limits']['free_floor_bytes']:raise RuntimeError('free reserve')
guard()
names=['tests.test_okx_numeric_archive','tests.test_okx_archive_reader','tests.test_okx_core30',
       'tests.test_okx_public_replay','tests.test_okx_profile_audit','tests.test_okx_native_release',
       'tests.test_storage_manifest','tests.test_package_namespace','tests.test_data_loader_parquet']
result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(names))
atomic_json(output/'tests.json',dict(passed=result.wasSuccessful(),tests=result.testsRun,skipped=len(result.skipped),
    failures=len(result.failures),errors=len(result.errors),installed_reader=data_loader.__file__,
    versions=dict(pandas=pandas.__version__,pyarrow=pyarrow.__version__,duckdb=duckdb.__version__)))
if not result.wasSuccessful() or result.skipped:raise RuntimeError('matching installed-reader tests must pass without skips')
from collectors.okx.native_release_check import run
proposed=json.loads((output/'proposed.json').read_text())
report=run(output/'candidate',output,proposed['parts'],guard=guard)
wheel=next(pathlib.Path('/artifact').glob('primus_historical_market_data-0.1.0rc7-*.whl'))
atomic_json(output/'wheel.json',dict(filename=wheel.name,sha256=sha(wheel),bytes=wheel.stat().st_size,
    reader_lock_sha256=packet['source_sha256']['requirements-reader.lock'],
    build_lock_sha256=packet['source_sha256']['requirements-build.lock'],
    installed_reader=data_loader.__file__,versions=dict(python=sys.version.split()[0],pandas=pandas.__version__,
        pyarrow=pyarrow.__version__,duckdb=duckdb.__version__)))
print('PINNED_INSTALLED_READER_AND_REAL_NATIVE_CHECK_PASS',flush=True)
'''
subprocess.run([python,'-I','-B','-c',check],check=True,timeout=1500)
