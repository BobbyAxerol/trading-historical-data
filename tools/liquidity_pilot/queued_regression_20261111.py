"""One network-free follow-up regression queued through the normal build slot.

No busy-slot exception. Freeze reviewed Python source before waiting; no
provider, publication, environment installation or retry after failure.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

REPO=Path('/srv/primus/src/historical-market-data')
JOB=Path('/srv/primus/historical-market-data/state/okx_historical/phase_h10_followup/20261111-regression-v1')
NAMES=['tests.test_okx_core_history','tests.test_okx_history_storage','tests.test_okx_option_contracts',
       'tests.test_okx_option_prefilter','tests.test_okx_incremental',
       'tests.liquidity_pilot.test_monitor_recovery','tests.liquidity_pilot.test_operations']


def main():
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO or sys.argv[1:]:
        raise SystemExit('exact Bobby one-use source check only')
    os.umask(0o027);JOB.mkdir(parents=True,exist_ok=False)
    source=JOB/'source';source.mkdir();pins={}
    names=subprocess.check_output(['git','ls-files','-z','*.py'],text=True).split('\0')
    names += ['tools/liquidity_pilot/queued_regression_20261111.py',
        'tests/liquidity_pilot/test_operations.py','collectors/okx/liquidity_pilot/operations.py']
    for name in sorted(set(n for n in names if n)):
        p=REPO/name
        if not p.exists():continue
        if p.is_symlink() or p.stat().st_size>1024**2:raise ValueError('unexpected source file')
        raw=p.read_bytes();target=source/name;target.parent.mkdir(parents=True,exist_ok=True)
        with target.open('xb') as f:f.write(raw)
        pins[name]=hashlib.sha256(raw).hexdigest()
    with (JOB/'source-pins.json').open('x') as f:
        json.dump(dict(files=pins,names=NAMES,status='QUEUED_NORMAL_SHARED_SLOT',
            source_head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            network=False,fixture_timeout_seconds=120,retries=0),f,sort_keys=True)
    code='''import sys,unittest,json,time,resource
sys.path.insert(0,%r)
started=time.monotonic()
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='PASS' if r.wasSuccessful() and not r.skipped else 'FAIL',tests=r.testsRun,
    errors=len(r.errors),failures=len(r.failures),skipped=len(r.skipped),
    wall_seconds=time.monotonic()-started,max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)
'''%(str(source),NAMES)
    # --wait obtains, rather than bypasses, the same legitimate shared lock.
    command=['/usr/local/bin/primus-build','--wait','--','/usr/bin/timeout','--kill-after=5s','120s',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    print('QUEUED_NORMAL_SHARED_SLOT '+str(JOB),flush=True)
    started=time.time()
    with (JOB/'tests.log').open('xb') as log:
        result=subprocess.run(command,cwd=source,stdout=log,stderr=subprocess.STDOUT)
    with (JOB/'result.json').open('x') as f:
        json.dump(dict(status='PASS' if result.returncode==0 else 'STOPPED_RETAINED',
            exit_code=result.returncode,wall_including_slot_wait=time.time()-started,
            canonical_writes=0,network_requests=0),f,sort_keys=True)
    raise SystemExit(result.returncode)


if __name__=='__main__':main()
