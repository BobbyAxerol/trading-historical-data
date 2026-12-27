"""Owner-requested H05-H10 continuation: finite checks/capture, never bulk loop.

--check: clean installed reader, existing image/wheels, no network; actual
CORE30 data read-only. --capture: public GET only, finite H06/H07 sample plan,
private candidate output. Neither action promotes a manifest or deletes raw.
"""
from __future__ import annotations
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
OKX = RUNTIME/'state/okx_historical'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME = 'primus-hmd-okx-h05-h10-check'


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check', action='store_true')
    group.add_argument('--capture', action='store_true')
    group.add_argument('--derivatives-check',action='store_true',help='offline existing Nov1 ETH chain qualification only')
    parser.add_argument('--capture-run', help='exact completed private capture timestamp; check only')
    parser.add_argument('--derivatives-run',help='exact completed full derivative qualification; offline recheck only')
    args = parser.parse_args()
    if args.capture_run is not None and (not args.check or not re.fullmatch(r'20261109T[0-9]{6}Z', args.capture_run)):
        raise SystemExit('only an exact completed current-session capture may be checked')
    if args.derivatives_run is not None and (not args.check or args.capture_run is not None
            or args.derivatives_run!='20261109T075201Z'):
        raise SystemExit('only exact completed Nov1 source qualification may be rechecked')
    if (os.getuid() != 1000 or Path.cwd().resolve() != REPO
            or os.environ.get('PRIMUS_HMD_OKX_H05_H10_APPROVED') != 'approved'
            or subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion'):
        raise SystemExit('exact approved Bobby checkout continuation only')
    sys.path.insert(0, str(REPO))
    from collectors.okx.numeric_archive import atomic_json, sha
    monitor = RUNTIME/'state/monitoring/discord_monitor.json'
    authority = RUNTIME/'storage/_primus_metadata/release_manifest.json'
    authority_sha = sha(authority)
    started = time.monotonic()
    def guard():
        health = json.loads(monitor.read_text())
        age = time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
        if not 0 <= age <= 180 or health.get('status') != 'pass' or health.get('blocked_checks'):
            raise RuntimeError('fresh passing monitor required; never weaken its registry')
        if sha(authority) != authority_sha:
            raise RuntimeError('canonical authority changed; retain candidates')
        if shutil.disk_usage(RUNTIME).free < 105*1024**3 or time.monotonic()-started > 2400:
            raise RuntimeError('disk reserve or finite wall budget')
    guard()
    os.umask(0o027)
    stamp = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    output = OKX/'phase_h05_h10'/stamp
    output.mkdir(parents=True)
    prefix = 'derivatives-check' if args.derivatives_check else 'check' if args.check else 'capture'
    paths = ['pyproject.toml', 'README.md', 'requirements-reader.lock', 'requirements-build.lock',
             'data_loader.py', 'storage_manifest.py', 'tools/okx_completion_worker.py',
             'tools/run_okx_derivatives30.py',
             'configs/okx_native_profile_20261109.json', 'configs/okx_archive_documentary_evidence_20261109.json']
    for folder in ('loaders', 'primus', 'collectors', 'tests'):
        paths += [str(p.relative_to(REPO)) for p in (REPO/folder).rglob('*.py')]
    paths += ['tests/okx_h02_real_public_fixtures.json']
    paths += [str(p.relative_to(REPO)) for p in (REPO/'configs').glob('okx*.json')]
    memory, hashes = io.BytesIO(), {}
    with zipfile.ZipFile(memory, 'w', zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(set(paths)):
            body = (REPO/name).read_bytes()
            hashes[name] = hashlib.sha256(body).hexdigest()
            archive.writestr(name, body)
    source = memory.getvalue()
    (output/'source.zip').write_bytes(source)
    packet = dict(status='OWNER_REQUESTED_H05_H10_CONTINUATION', action=prefix,
                  source_sha256=hashes, source_zip_sha256=hashlib.sha256(source).hexdigest(),
                  commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(), dirty_source=True,
                  prior_manifest_sha256=authority_sha, image=IMAGE, started_at=stamp,
                  limits=dict(cpu=2, ram_bytes=4*1024**3, pids=128, wall_seconds=2400,
                              cpu_seconds=1800, free_floor_bytes=105*1024**3,
                              output_bytes=256*1024**2, public_attempts=240, public_bytes=128*1024**2),
                  raw_deleted=0, archive_fetch=False, consumer_install=False, engine_repo_edit=False)
    capture = None
    qualified = None
    if args.derivatives_run:
        qualified=OKX/'phase_h05_h10'/args.derivatives_run
        source_result=qualified/'derivative-result.json'
        doc=json.loads(source_result.read_text())
        if (doc.get('status')!='EXISTING_DERIVATIVES_NATIVE_QUALIFICATION_PASS'
                or doc.get('all_numeric_group_readback') is not True or doc.get('rejected_members')!=0
                or doc.get('total_rows')!=13714641 or doc.get('members')!=766):
            raise RuntimeError('completed exact-source qualification required')
        packet['qualified_derivatives_input']=dict(result_sha256=sha(source_result),bundle_sha256=doc['bundle_sha256'],
            source_run=args.derivatives_run,source_reread=False,network_requests=0)
        packet['limits']['wall_seconds']=600
        packet['limits']['cpu_seconds']=300
    if args.capture_run:
        capture = OKX/'phase_h05_h10'/args.capture_run
        result = capture/'capture-result.json'
        doc = json.loads(result.read_text())
        if doc.get('status') != 'CAPTURED_CANDIDATES_WITH_EXPLICIT_LIMITS' or doc.get('consumer_released') is not False:
            raise RuntimeError('completed private capture required')
        packet['capture_input'] = dict(path=str(capture), result_sha256=sha(result))
    with ExitStack() as stack:
        for lock in (OKX/'phase_h03_numeric30/pilot.lock', OKX/'phase_h03_estimate/pilot.lock',
                     OKX/'phase_h09_raw30/batch.lock', OKX/'phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            handle = stack.enter_context(lock.open('a'))
            fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
        guard()
        if args.derivatives_check:
            prior=OKX/'phase_h03_numeric30/run-20261107T110514Z'
            specs=[('ETH-USD-futureschain-2026-11-01','523504e41327dc148a3ae7534dba925548bbfa06f3a9d13bcaa8f79bd91bf5cf'),
                   ('ETH-USD-optionchain-2026-11-01','71ffa2bb8cdc2a4cf1d73ad2bff303367bbf05aabec0f36a858bc860c01efaf1')]
            packet['derivatives_input']=[]
            parts=output/'derivatives-shadow/parts';parts.mkdir(parents=True)
            for directory,expected in specs:
                receipt=prior/directory/'result.json'
                if sha(receipt)!=expected:raise RuntimeError('exact historical chain receipt changed')
                original=json.loads(receipt.read_text())['variants']['i64-zstd6']
                src=prior/directory/original['path']
                if sha(src)!=original['sha256']:raise RuntimeError('chain source hash changed before adoption')
                name=directory+'.parquet'
                # Same-filesystem hardlinks, no 222MB payload copy/re-encoding.
                os.link(src,parts/name,follow_symlinks=False)
                packet['derivatives_input'].append(dict(directory=directory,receipt_sha256=expected,
                    part_relative='parts/'+name,part_sha256=original['sha256']))
            packet['network_requests']=0
            packet['shared_manifest_publication']=False
            packet['engine_dependency']=False
        atomic_json(output/'packet.json', packet)
        print('OKX_COMPLETION_JOB='+str(output), flush=True)
        if args.capture:
            from collectors.okx.completion_capture import run
            result = run(output, guard=guard, limits=packet['limits'])
            atomic_json(output/'capture-result.json', result)
            guard()
            print(json.dumps({k: result[k] for k in ('status', 'attempts', 'rows', 'series')}, sort_keys=True), flush=True)
            return
        cached = RUNTIME/'releases/okx-core30/20261109T055910Z'
        cached_packet = json.loads((cached/'source.json').read_text())
        if any(cached_packet['source_sha256'][p] != hashes[p] for p in ('requirements-reader.lock', 'requirements-build.lock')):
            raise RuntimeError('reviewed dependency lock changed')
        argv = ['sudo', '-n', 'docker', 'run', '--rm', '--pull', 'never', '-i', '--name', NAME,
                '--network', 'none', '--read-only', '--cap-drop', 'ALL', '--cpus', '2', '--memory', '4g',
                '--memory-swap', '4g', '--pids-limit', '128', '--user', '1000:1000',
                '--tmpfs', '/tmp:rw,exec,nosuid,size=1536m', '-e', 'PYTHONDONTWRITEBYTECODE=1',
                '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1',
                '--mount', f'type=bind,src={cached}/wheelhouse,dst=/wheelhouse,readonly',
                '--mount', f'type=bind,src={RUNTIME}/storage,dst=/storage,readonly',
                '--mount', f'type=bind,src={monitor.parent},dst=/monitor,readonly',
                '--mount', f'type=bind,src={output},dst=/output',
                '--mount', f'type=bind,src={OKX}/phase_h03_numeric30/run-20261107T110514Z,dst=/prior-pilot,readonly']
        if capture is not None:
            argv += ['--mount', f'type=bind,src={capture},dst=/capture,readonly']
        if qualified is not None:
            argv += ['--mount',f'type=bind,src={qualified},dst=/derivatives-qualified,readonly']
        argv += ['--entrypoint', 'python', IMAGE, '-B', '-']
        worker = "import zipfile\nwith zipfile.ZipFile('/output/source.zip') as z: exec(compile(z.read('tools/okx_completion_worker.py'),'worker','exec'))\n"
        atomic_json(output/'argv.json', dict(argv=argv, stdin_sha256=hashlib.sha256(worker.encode()).hexdigest()))
        with (output/'worker.log').open('wb') as log:
            try:
                result = subprocess.run(argv, input=worker.encode(), stdout=log, stderr=subprocess.STDOUT, timeout=packet['limits']['wall_seconds'])
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--timeout', '5', NAME], stdout=log, stderr=subprocess.STDOUT)
                raise RuntimeError('finite check timed out; inputs retained')
        guard()
        atomic_json(output/'host-result.json', dict(exit_code=result.returncode, seconds=time.monotonic()-started,
                    free_bytes=shutil.disk_usage(RUNTIME).free, manifest_unchanged=True, raw_deleted=0))
        print('OKX_COMPLETION_EXIT='+str(result.returncode), flush=True)
        raise SystemExit(result.returncode)


if __name__ == '__main__':
    main()
