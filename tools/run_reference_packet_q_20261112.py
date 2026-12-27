"""Owner-approved ONE-USE Q. --check reads only; --run-approved cannot resume.

Existing pinned image, reviewed immutable ZIP, independent quota; no new book,
manifest write, user environment, old ledger mutation or permanent updater.
"""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
OUTPUT = RUNTIME/'state/okx_historical/phase_reference_q/20261112-v1'
NAME = 'primus-hmd-reference-q-20261112-v1'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MANIFEST = '506121fc3aafbeed7ef75e67e05b0606c6d99a92061ee7267d585d1a7b57319f'
POLICY = '40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
IDENTITY = Path('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json')
SOURCES = ['collectors/__init__.py', 'collectors/okx/__init__.py',
    'collectors/okx/catalog.py', 'collectors/okx/client.py', 'collectors/okx/core_history.py',
    'collectors/okx/history_storage.py', 'collectors/okx/numeric_archive.py',
    'collectors/okx/core30.py', 'collectors/okx/option_prefilter.py',
    'collectors/okx/reference_q.py', 'tools/reference_packet_q_worker.py',
    'tools/run_reference_packet_q_20261112.py']


def main():
    p = argparse.ArgumentParser(); g = p.add_mutually_exclusive_group(required=True)
    g.add_argument('--check', action='store_true'); g.add_argument('--run-approved', action='store_true')
    args = p.parse_args()
    if os.getuid() != 1000 or Path.cwd().resolve() != REPO:
        raise SystemExit('exact Bobby checkout only')
    if subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion':
        raise SystemExit('wrong branch')
    sys.path.insert(0, str(REPO))
    from collectors.okx.numeric_archive import atomic_json, sha
    from collectors.okx.core30 import monitor_health
    from collectors.okx.reference_q import plan, LIMITS
    if sha(RUNTIME/'storage/_primus_metadata/release_manifest.json') != MANIFEST:
        raise SystemExit('canonical drift; no automatic repin')
    if sha('/etc/primus-hmd-volume/policy.json') != POLICY:
        raise SystemExit('volume policy drift')
    guard = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=20))
    if guard['status'] != 'ACTIVE_BINDINGS_VERIFIED':
        raise SystemExit('active volume required')
    if not monitor_health(RUNTIME/'state/monitoring/discord_monitor.json', time.time())['healthy']:
        raise SystemExit('fresh healthy monitor required')
    if OUTPUT.exists():
        raise SystemExit('Q already registered; no repeat/resume/reset allowed')
    subprocess.run(['sudo', '-n', 'docker', 'image', 'inspect', IMAGE], check=True,
        stdout=subprocess.DEVNULL, timeout=20)
    end = int(time.time()//60*60000)
    facts = dict(status='CHECK_PASS_NOT_STARTED', output=str(OUTPUT), name=NAME, image=IMAGE,
        manifest_sha256=MANIFEST, volume_policy_sha256=POLICY, limits=LIMITS,
        plan=[dict(name=n, request=r.__dict__, max_pages=m) for n, r, m in plan(end)])
    if args.check:
        print(json.dumps(facts, sort_keys=True)); return
    if os.environ.get('PRIMUS_HMD_REFERENCE_Q_20261112_APPROVED') != 'approved':
        raise SystemExit('exact Q approval required')
    # Launch is one-use even if later bootstrap fails; never erase registration.
    os.umask(0o027); OUTPUT.mkdir(parents=True, exist_ok=False)
    memory = io.BytesIO(); hashes = {}
    with zipfile.ZipFile(memory, 'w', zipfile.ZIP_DEFLATED) as z:
        for name in SOURCES:
            path = REPO/name
            if path.is_symlink() or path.stat().st_size > 1024**2:
                raise RuntimeError('source identity/size')
            raw = path.read_bytes(); hashes[name] = hashlib.sha256(raw).hexdigest(); z.writestr(name, raw)
    source = memory.getvalue()
    with (OUTPUT/'source.zip').open('xb') as f:
        f.write(source); f.flush(); os.fsync(f.fileno())
    registration = dict(facts, status='OWNER_APPROVED_Q_ONE_USE', end_ms=end,
        registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        source_sha256=hashes, source_zip_sha256=hashlib.sha256(source).hexdigest(),
        head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(), dirty_source=True,
        volume_identity_sha256=sha(IDENTITY), output_device=os.stat(OUTPUT).st_dev,
        prior_budgets_reset=False, raw_deleted=0, consumer_released=False)
    atomic_json(OUTPUT/'registration.json', registration)
    bootstrap = ("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={registration['source_zip_sha256']!r};"
        "z=zipfile.ZipFile(p);"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/reference_packet_q_worker.py',run_name='__main__')")
    argv = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', NAME,
        '--restart', 'no', '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
        '--cpus', '1', '--memory', '1g', '--memory-swap', '1g', '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,size=64m',
        '--log-opt', 'max-size=1m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1',
        '--mount', f'type=bind,src={OUTPUT},dst=/output',
        '--mount', f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount', f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount', f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount', f'type=bind,src={IDENTITY},dst=/volume-identity.json,readonly',
        '--mount', 'type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/volume-policy.json,readonly',
        '--entrypoint', 'python', IMAGE, '-I', '-B', '-c', bootstrap]
    atomic_json(OUTPUT/'argv.json', argv)
    cid = subprocess.check_output(argv, text=True, timeout=45).strip()
    atomic_json(OUTPUT/'launch.json', dict(container_id=cid, name=NAME, restart=False))
    print(json.dumps(dict(status='STARTED_FINITE_Q', container_id=cid, output=str(OUTPUT)), sort_keys=True))


if __name__ == '__main__':
    main()
