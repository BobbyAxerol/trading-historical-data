"""Exact, finite offline CORE30 checks. Never fetch, publish, prune or build."""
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

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
OKX = RUNTIME/'state/okx_historical'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
RESULT_SHA = '4c88b9e9ba13d07c9fb8d5bc82f182f7fbb4c4d957b5e389d01df60aff8d8d2e'
INVENTORY_SHA = 'e11882e63158274407964966ea5e4702e57070887578793897501aba73498120'
NAME = 'primus-hmd-okx-core30-acceptance'
FILES = ['collectors/__init__.py', 'collectors/okx/__init__.py', 'collectors/okx/numeric_archive.py',
         'collectors/okx/core30.py', 'collectors/okx/core30_acceptance.py', 'loaders/__init__.py',
         'loaders/okx_archive.py', 'loaders/okx_books.py', 'loaders/okx_messages.py', 'tests/__init__.py',
         'tests/test_okx_numeric_archive.py', 'tests/test_okx_archive_reader.py', 'tests/test_okx_core30.py',
         'tests/test_okx_messages.py']


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    if (os.getuid() != 1000 or Path.cwd().resolve() != REPO
            or os.environ.get('PRIMUS_HMD_OKX_CORE30_ACCEPTANCE_APPROVED') != 'approved'):
        raise SystemExit('exact Bobby checkout/scoped acceptance approval required')
    if subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion':
        raise SystemExit('wrong branch')
    result = OKX/'phase_h03_core30/20261005-20261103/result.json'
    inventory = OKX/'phase_h09_raw30/20261005-20261103/inventory.json'
    if digest(result) != RESULT_SHA or digest(inventory) != INVENTORY_SHA:
        raise SystemExit('exact completed CORE30/capture pins changed')
    if shutil.disk_usage(RUNTIME).free < 106*1024**3:
        raise SystemExit('105GiB reserve plus bounded report headroom required')
    os.umask(0o027)
    root = OKX/'phase_h04_core30_acceptance'; root.mkdir(exist_ok=True)
    job = root/dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'); job.mkdir()
    memory = io.BytesIO(); hashes = {}
    with zipfile.ZipFile(memory, 'w', zipfile.ZIP_DEFLATED) as bundle:
        for path in FILES:
            data = (REPO/path).read_bytes(); hashes[path] = hashlib.sha256(data).hexdigest(); bundle.writestr(path, data)
    source = """
import base64, pathlib, sys, os, unittest
os.umask(0o027)
pathlib.Path('/tmp/source.zip').write_bytes(base64.b64decode(BUNDLE))
sys.path.insert(0,'/tmp/source.zip')
from collectors.okx.numeric_archive import atomic_json
suite=unittest.defaultTestLoader.loadTestsFromNames(['tests.test_okx_numeric_archive', 'tests.test_okx_archive_reader',
                                                  'tests.test_okx_core30', 'tests.test_okx_messages'])
result=unittest.TextTestRunner(verbosity=2).run(suite)
atomic_json(pathlib.Path(OUTPUT)/'tests.json', dict(passed=result.wasSuccessful(), tests=result.testsRun,
                                               skipped=len(result.skipped), source_sha256=HASHES))
if not result.wasSuccessful() or result.skipped:raise SystemExit('matching-source tests did not fully pass')
from collectors.okx.core30_acceptance import main
main(OUTPUT)
"""
    source = ('BUNDLE='+repr(base64.b64encode(memory.getvalue()).decode())+'\nOUTPUT='+repr(str(job))+
              '\nHASHES='+repr(hashes)+'\n'+source)
    argv = ['sudo', '-n', 'docker', 'run', '--rm', '--pull', 'never', '--name', NAME, '--network', 'none',
            '--read-only', '--cap-drop', 'ALL', '--pids-limit', '128', '--cpus', '1', '--memory', '2g',
            '--memory-swap', '2g', '--user', '1000:1000', '--tmpfs', '/tmp:rw,noexec,nosuid,size=128m',
            '--mount', f'type=bind,src={OKX},dst={OKX},readonly', '--mount', f'type=bind,src={job},dst={job}',
            '--mount', f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
            '--mount', f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
            '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OPENBLAS_NUM_THREADS=1', '--entrypoint', 'python', IMAGE, '-B', '-c']
    packet = dict(image=IMAGE, argv=argv, source_sha256=hashes, runner_sha256=digest(__file__),
        stdin_sha256=hashlib.sha256(source.encode()).hexdigest(), input_root=str(OKX), source_result=str(result),
        source_result_sha256=RESULT_SHA, inventory=str(inventory), inventory_sha256=INVENTORY_SHA,
        manifest_sha256=digest(RUNTIME/'storage/_primus_metadata/release_manifest.json'),
        deadline_epoch=time.time()+1800, limits=dict(wall_seconds=1800, cpu_seconds=1500,
            output_bytes=512*1024**2, free_floor_bytes=105*1024**3),
        network_requests=0, canonical_writes=False, raw_prune=False)
    with ExitStack() as stack:
        for path in (OKX/'phase_h03_numeric30/pilot.lock', OKX/'phase_h03_estimate/pilot.lock',
                     OKX/'phase_h09_raw30/batch.lock', OKX/'phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            handle = stack.enter_context(path.open('a')); fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with (job/'packet.json').open('x') as handle:
            json.dump(packet, handle, indent=2, sort_keys=True); handle.flush(); os.fsync(handle.fileno())
        print('CORE30_ACCEPTANCE='+str(job), flush=True)
        with (job/'worker.log').open('wb') as log:
            try:
                process = subprocess.run(argv+[source], stdout=log, stderr=subprocess.STDOUT, timeout=1800)
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--timeout', '5', NAME], stdout=log,
                               stderr=subprocess.STDOUT, check=False)
                (job/'host-result.json').write_text(json.dumps(dict(status='TIME_LIMIT_INPUTS_RETAINED', raw_deleted=0)))
                raise SystemExit('acceptance deadline; named check stopped, inputs retained')
        with (job/'host-result.json').open('x') as handle:
            json.dump(dict(exit_code=process.returncode, completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                           raw_deleted=0, consumer_released=False), handle)
            handle.flush(); os.fsync(handle.fileno())
        print('CORE30_ACCEPTANCE_EXIT='+str(process.returncode), flush=True)
        raise SystemExit(process.returncode)


if __name__ == '__main__':
    main()
