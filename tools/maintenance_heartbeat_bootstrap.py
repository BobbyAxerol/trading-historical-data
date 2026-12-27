"""Read-only reviewed artifact overlay; retain the image's literal writer gate."""
import hashlib
import json
import os
from pathlib import Path
import runpy
import sys
import zipfile

artifact=Path(__file__).resolve().parent
metadata=json.loads((artifact/'artifact.json').read_text())
payload=(artifact/'code.zip').read_bytes()
if hashlib.sha256(payload).hexdigest()!=metadata['zip_sha256']:
    raise RuntimeError('heartbeat artifact digest mismatch')
target=Path('/tmp/primus-hmd-heartbeat')
target.mkdir(exist_ok=True)
with zipfile.ZipFile(artifact/'code.zip') as archive:
    for name in archive.namelist():
        rel=Path(name)
        if rel.is_absolute() or '..' in rel.parts: raise RuntimeError('unsafe artifact path')
        body=archive.read(name)
        if hashlib.sha256(body).hexdigest()!=metadata['files_sha256'][name]:
            raise RuntimeError('heartbeat module digest mismatch')
        path=target/rel;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(body)
sys.path.insert(0,str(target))
if sys.argv[1:]==['--check']:
    import unittest
    names=['tests.test_maintenance_lock_wait','tests.test_b0_operational_status',
           'tests.test_data_health_maintenance.MaintenanceTests.test_stitch_raw_wins_and_does_not_fill_historical_gaps',
           'tests.test_data_health_maintenance.MaintenanceTests.test_invalid_stitched_numeric_and_ohlc_fail_closed',
           'tests.test_data_health_maintenance.MaintenanceTests.test_matrix_negative_values_are_rejected']
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(names))
    if not result.wasSuccessful() or result.skipped: raise SystemExit(1)
    print('HEARTBEAT_PATCH_TESTS_PASS',result.testsRun,flush=True)
    raise SystemExit(0)
args=sys.argv[1:]
allowed=['python','-m','collectors.data_health_maintenance','--job',metadata['job'],'--mode','live']
if args!=allowed or metadata['job'] not in {'vn_daily','binance_daily'}:
    raise RuntimeError('literal maintenance daily command required')
if os.environ.get('PRIMUS_HMD_MAINTENANCE_'+metadata['job'].upper()+'_LIVE_APPROVED')!='approved':
    raise RuntimeError('job-specific approval missing')
os.environ['PYTHONPATH']=str(target)
os.environ['PYTHONDONTWRITEBYTECODE']='1'
print('HEARTBEAT_PATCH_ACTIVE',metadata['job'],metadata['zip_sha256'],flush=True)
os.execv('/usr/local/bin/primus-hmd-gate',['/usr/local/bin/primus-hmd-gate',*args])
