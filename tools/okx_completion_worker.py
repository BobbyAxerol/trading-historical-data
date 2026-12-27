"""Ephemeral offline/pinned installed-wheel H05-H10 acceptance worker."""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import venv
import zipfile

output = Path('/output')
packet = json.loads((output/'packet.json').read_text())
resource.setrlimit(resource.RLIMIT_CPU, (packet['limits']['cpu_seconds'],packet['limits']['cpu_seconds']+1))
source = Path('/tmp/reviewed'); source.mkdir()
with zipfile.ZipFile(output/'source.zip') as archive:
    for name in archive.namelist():
        body = archive.read(name)
        relative = Path(name)
        if relative.is_absolute() or '..' in relative.parts or hashlib.sha256(body).hexdigest() != packet['source_sha256'][name]:
            raise RuntimeError('reviewed source identity')
        target = source/relative; target.parent.mkdir(parents=True, exist_ok=True); target.write_bytes(body)
venv.EnvBuilder(with_pip=True).create('/tmp/reader-env')
python = '/tmp/reader-env/bin/python'
subprocess.run([python, '-m', 'pip', 'install', '--no-index', '--no-cache-dir', '--disable-pip-version-check',
    '--find-links', '/wheelhouse', '--require-hashes', '-r', str(source/'requirements-reader.lock'),
    '-r', str(source/'requirements-build.lock')], check=True, timeout=180)
subprocess.run([python, '-m', 'build', '--wheel', '--no-isolation', '--outdir', str(output), str(source)],
               env=dict(os.environ, SOURCE_DATE_EPOCH='1794190000'), check=True, timeout=90)
wheel = next(output.glob('primus_historical_market_data-0.1.0rc8-*.whl'))
subprocess.run([python, '-m', 'pip', 'install', '--no-index', '--no-deps', str(wheel)], check=True, timeout=30)
for path in source.rglob('*'):
    if path.is_file() and path.relative_to(source).parts[0] in {'tests', 'collectors', 'configs', 'tools'}:
        target = Path('/tmp/support')/path.relative_to(source)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_bytes())
check = r'''
import gc,json,pathlib,resource,sys,time,unittest
sys.path.insert(0,'/tmp/support')
import data_loader,pyarrow,duckdb,pandas
assert '/site-packages/' in data_loader.__file__
assert pyarrow.__version__=='24.0.0' and duckdb.__version__=='1.5.5' and pandas.__version__=='2.3.3'
from collectors.okx.numeric_archive import atomic_json,sha
output=pathlib.Path('/output');started=time.monotonic()
names=['tests.test_okx_incremental','tests.test_okx_core_history','tests.test_okx_continuation','tests.test_okx_history_storage',
       'tests.test_okx_option_contracts','tests.test_okx_lifecycle',
       'tests.test_okx_derivative_books',
       'tests.test_okx_derivative_batch',
       'tests.test_okx_public_replay','tests.test_okx_core30','tests.test_okx_numeric_archive',
       'tests.test_okx_native_release','tests.test_okx_archive_reader','tests.test_okx_h02_qualification',
       'tests.test_storage_manifest','tests.test_package_namespace','tests.test_data_loader_parquet']
tests=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(names))
atomic_json(output/'tests.json',dict(passed=tests.wasSuccessful(),tests=tests.testsRun,skipped=len(tests.skipped),
    failures=len(tests.failures),errors=len(tests.errors),installed_reader=data_loader.__file__))
if not tests.wasSuccessful() or tests.skipped:raise RuntimeError('matching installed reader checks must pass')
from collectors.okx.completion_acceptance import run
real=run('/storage',output)
packet=json.loads((output/'packet.json').read_text())
if 'qualified_derivatives_input' in packet:
    from collectors.okx.derivative_qualification import public_smokes
    from loaders.okx_derivative_books import resolve_bundle
    accepted=pathlib.Path('/derivatives-qualified')
    pin=packet['qualified_derivatives_input']
    if sha(accepted/'derivative-result.json')!=pin['result_sha256']:
        raise RuntimeError('prior full-source qualification changed')
    root=accepted/'derivatives-shadow'
    _,bundle_sha=resolve_bundle(root)
    if bundle_sha!=pin['bundle_sha256']:raise RuntimeError('prior qualified bundle changed')
    def guard_recheck():
        if time.monotonic()-started>300:raise RuntimeError('finite derivative reader recheck deadline')
        if sha(pathlib.Path('/storage/_primus_metadata/release_manifest.json'))!=packet['prior_manifest_sha256']:
            raise RuntimeError('shared authority changed during recheck')
    guard_recheck()
    real['dense_derivative_smokes']=public_smokes(root,guard=guard_recheck)
    for item in real['derivatives_inventory']:
        item.update(native_replay='QUALIFIED_NATIVE_PRIVATE_NOT_SHARED_RELEASE',
                    qualification_result_sha256=pin['result_sha256'])
    atomic_json(output/'real-incremental.json',real)
    atomic_json(output/'derivative-recheck.json',dict(status='DENSE_DERIVATIVE_PUBLIC_READER_PASS',
        source_qualification=pin,smokes=real['dense_derivative_smokes'],engine_dependency=False))
if packet['action']=='derivatives-check':
    import datetime as dt,shutil
    def guard():
        if time.monotonic()-started>1500 or shutil.disk_usage(output).free<105*1024**3:
            raise RuntimeError('finite derivative qualification resource budget')
        if sha(pathlib.Path('/storage/_primus_metadata/release_manifest.json'))!=packet['prior_manifest_sha256']:
            raise RuntimeError('shared canonical metadata changed')
        health=json.loads(pathlib.Path('/monitor/discord_monitor.json').read_text())
        age=time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
        if not 0<=age<=180 or health.get('status')!='pass' or health.get('blocked_checks'):
            raise RuntimeError('fresh healthy monitor required')
        # Hardlinks are reused source payload, not new output growth.
        if sum(p.stat().st_size for p in output.rglob('*') if p.is_file() and p.suffix!='.parquet')>256*1024**2:
            raise RuntimeError('finite derivative metadata/report output cap')
    from collectors.okx.derivative_qualification import run as qualify_derivatives
    real['derivatives_native']=qualify_derivatives(output,guard=guard)
gc.collect();pyarrow.default_memory_pool().release_unused()
atomic_json(output/'result.json',dict(status='DATA_SIDE_ACCEPTANCE_PASS',real=real,
    seconds=time.monotonic()-started,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    versions=dict(python=sys.version.split()[0],pyarrow=pyarrow.__version__,duckdb=duckdb.__version__,pandas=pandas.__version__),
    engine_counterpart='CONSUMER_OWNED_NOT_A_DATA_CONTRACT_GATE',arrow_allocated_bytes=pyarrow.total_allocated_bytes(),
    wheel_sha256=sha(next(output.glob('*.whl'))),raw_deleted=0))
print('INSTALLED_READER_H05_H10_DATA_SIDE_CHECK_PASS',flush=True)
'''
subprocess.run([python, '-I', '-B', '-c', check], check=True, timeout=1800)
