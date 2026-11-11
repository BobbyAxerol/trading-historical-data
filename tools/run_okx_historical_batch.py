#!/usr/bin/env python3
"""Named exact RAW30 runner; --plan has no writes/network/approval implication."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
sys.path.insert(0, str(REPO))
from collectors.okx.raw_batch import CaptureError, Downloader, Ledger, atomic_json, digest, inventory, plan, stamp

PACKET = REPO/'configs/okx_raw30.packet.json'
MANIFEST = RUNTIME/'storage/_primus_metadata/release_manifest.json'
BASE = RUNTIME/'state/okx_historical/phase_h09_raw30'
JOB = BASE/'20261005-20261103'
SOURCES = ['tools/run_okx_historical_batch.py', 'collectors/okx/raw_batch.py',
           'collectors/okx/client.py', 'collectors/okx/catalog.py', 'collectors/okx/__init__.py',
           'collectors/__init__.py']


def configuration():
    packet = json.loads(PACKET.read_text())
    expected = dict(http_attempts=540, attempts_per_file=3, file_bytes=1024**3,
                    network_bytes=40*1024**3, reserve_bytes=105*1024**3,
                    wall_seconds=28800, address_space_bytes=512*1024**2, cpu_seconds=1800)
    if packet['limits'] != expected or packet['concurrency'] != 1:
        raise CaptureError('exact reviewed resource limits changed')
    if packet['raw_policy'] != dict(retain_original_raw=True, raw_prune_enabled=False) or any(
        packet[k] is not False for k in ('normalization_allowed', 'canonical_writes_allowed', 'consumer_release_allowed', 'auto_expand_allowed')
    ):
        raise CaptureError('raw-only scope/retention flags changed')
    catalog = Path(packet['catalog_path'])
    if digest(catalog) != packet['catalog_sha256']:
        raise CaptureError('pinned catalog changed')
    tasks = plan(json.loads(catalog.read_text())['inventory']['files'], packet['start_day'], packet['end_day'])
    if len(tasks) != 180 or packet['start_day'] != '2026-10-05' or packet['end_day'] != '2026-11-03':
        raise CaptureError('fixed RAW30 bounds changed')
    return packet, tasks


def guard(packet):
    limits = packet['limits']
    stat = os.statvfs(RUNTIME)
    if stat.f_bavail*stat.f_frsize < limits['reserve_bytes'] or stat.f_favail < 100000:
        raise CaptureError('host free-byte/inode floor reached; preserve partial and stop')
    health = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    import datetime as dt
    age = (dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(health['updated_at'])).total_seconds()
    blocked = health.get('blocked_checks')
    if (health.get('status') != 'pass' or not 0 <= age <= 180 or blocked not in [[], ['expected_heartbeats']]
        or health.get('operational_status') not in {'pass', 'pass_with_accepted_waivers', 'blocked'}
        or health.get('operational_status') == 'blocked' and blocked != ['expected_heartbeats']):
        raise CaptureError('monitor stale/new health failure beyond recorded heartbeat exception')
    if digest(MANIFEST) != packet['accepted_manifest_sha256']:
        raise CaptureError('accepted manifest changed; stop for read-only re-review, never restore it')
    return {'free_bytes': stat.f_bavail*stat.f_frsize, 'monitor_age_seconds': age,
            'existing_health_exceptions': health['blocked_checks']}


def run():
    if os.environ.get('PRIMUS_HMD_OKX_RAW30_APPROVED') != 'approved':
        raise CaptureError('requires exact owner-approved RAW30 gate')
    if Path.cwd().resolve() != REPO or os.getuid() != 1000:
        raise CaptureError('run as Bobby in exact checkout')
    if subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion':
        raise CaptureError('wrong branch')
    packet, tasks = configuration()
    if packet['gate'] != 'OWNER_APPROVED_H09A_RAW30_CAPTURE_ONLY_20261107':
        raise CaptureError('wrong gate')
    source_hashes = {name: digest(REPO/name) for name in SOURCES}
    source_hashes['configs/okx_raw30.packet.json'] = digest(PACKET)
    identity = hashlib.sha256(json.dumps(source_hashes, sort_keys=True).encode()).hexdigest()
    os.umask(0o027)
    BASE.mkdir(mode=0o750, parents=True, exist_ok=True)
    with ExitStack() as stack:
        for path in (BASE/'batch.lock', RUNTIME/'state/okx_historical/phase_h03_estimate/pilot.lock',
                     RUNTIME/'state/okx_historical/phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = stack.enter_context(path.open('a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = guard(packet)
        if not (JOB/'ledger.sqlite').exists() and before['free_bytes'] < packet['limits']['reserve_bytes']+packet['limits']['network_bytes']:
            raise CaptureError('not enough initial headroom for full reserved capture')
        names = subprocess.check_output(['sudo', '-n', 'docker', 'ps', '--filter', 'name=primus-historical-market-data',
                                         '--format', '{{.Names}}'], text=True).splitlines()
        heavy = [name for name in names if any(token in name for token in ('phase-d-', 'phase-e-', 'phase-i-', 'deribit-option-cycle'))]
        if heavy:
            raise CaptureError('another project historical container is running')
        JOB.mkdir(mode=0o750, exist_ok=True)
        for directory in [JOB, BASE]:
            if directory.is_symlink() or directory.resolve() != directory:
                raise CaptureError('unsafe job path')
        review = dict(packet=packet, source_sha256=source_hashes, source_identity=identity,
                      git_head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
                      dirty_diff_sha256=hashlib.sha256(subprocess.check_output(['git', 'diff', '--binary'])).hexdigest(),
                      argv=['/usr/bin/python3', '-B', 'tools/run_okx_historical_batch.py', '--run-approved'],
                      cwd=str(REPO), image=None, source_delivery='reviewed host stdlib runner; no Docker/image/source bind',
                      host_before=before, approved_at='2026-11-07', started_at=stamp(), pid=os.getpid(),
                      task_keys=[x['logical_file_key'] for x in tasks], heartbeat=str(JOB/'progress.json'))
        session = JOB/('session-'+time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())+'.json')
        if session.exists():
            raise CaptureError('session evidence already exists')
        atomic_json(session, review)  # exact evidence before first network write
        limits = packet['limits']
        resource.setrlimit(resource.RLIMIT_AS, (limits['address_space_bytes'],)*2)
        resource.setrlimit(resource.RLIMIT_CPU, (limits['cpu_seconds'],)*2)
        resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
        affinity = sorted(os.sched_getaffinity(0))[:2]
        os.sched_setaffinity(0, affinity)
        os.nice(10)
        signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(CaptureError('operator SIGTERM: retained checkpoint')))
        ledger = Ledger(JOB, tasks, identity, limits)
        last_guard = 0.0

        def checked():
            nonlocal last_guard
            if time.time() >= float(ledger.get('deadline')):
                raise CaptureError('absolute cumulative wall deadline; review extension, no reset')
            if time.monotonic()-last_guard >= 5:
                guard(packet)
                # Counts every retained blob and orphan partial, not just completed rows.
                raw_bytes = sum(p.stat().st_size for folder in ('blobs', 'partial') for p in (JOB/folder).iterdir())
                if raw_bytes > limits['network_bytes']:
                    raise CaptureError('retained raw+partial ceiling reached')
                last_guard = time.monotonic()

        try:
            downloader = Downloader(ledger, checked)
            # Reuse only SHA-qualified matching sample receipts from previous H02;
            # no duplicate raw copy and no new inferred source locators.
            samples = {}
            for folder, report_sha in packet['reuse_reports'].items():
                root = RUNTIME/'state/okx_historical/phase_h02'/folder
                if root.parent != RUNTIME/'state/okx_historical/phase_h02' or digest(root/'report.json') != report_sha:
                    raise CaptureError('pinned H02 reuse report changed/unsafe')
                report = json.loads((root/'report.json').read_text())
                for item in report['results']:
                    samples[item['filename']] = item
            for task in tasks:
                checked()
                key = task['logical_file_key']
                if ledger.reconcile(key):
                    continue
                sample = samples.get(task['filename'])
                if sample:
                    sample_path = Path(sample['raw_path'])
                    if not sample_path.is_relative_to(RUNTIME/'state/okx_historical/phase_h02') or sample.get('url') != task['url_redacted']:
                        raise CaptureError('sample provenance/locator mismatch')
                    ledger.publish(key, sample_path, sample['raw_sha256'], reused=True)
                else:
                    downloader.one(task)
                progress = ledger.summary('RUNNING', {'day': task['day'], 'product': task['product']})
                inventory(ledger)
                print(json.dumps(progress, sort_keys=True), flush=True)
            checked()
            inventory(ledger)
            result = ledger.summary('CAPTURE_COMPLETE_NOT_REPLAY_QUALIFIED')
            print(json.dumps(result, sort_keys=True), flush=True)
        except BaseException as exc:
            inventory(ledger)
            result = ledger.summary('STOPPED_RETAINED', {'reason': type(exc).__name__+': '+str(exc)})
            print(json.dumps(result, sort_keys=True), flush=True)
            raise
        finally:
            ledger.db.close()


def main():
    parser = argparse.ArgumentParser(__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--run-approved', action='store_true')
    mode.add_argument('--plan', nargs=2, metavar=('START_UTC_DAY', 'END_UTC_DAY'))
    mode.add_argument('--status', action='store_true')
    args = parser.parse_args()
    if args.run_approved:
        run()
    elif args.status:
        print((JOB/'progress.json').read_text() if (JOB/'progress.json').exists() else 'NOT_STARTED')
    else:
        packet = json.loads(PACKET.read_text())
        path = Path(packet['catalog_path'])
        if digest(path) != packet['catalog_sha256']:
            raise CaptureError('catalog changed')
        tasks = plan(json.loads(path.read_text())['inventory']['files'], *args.plan)
        print(json.dumps({'execution_allowed': False, 'tasks': len(tasks), 'start_day': args.plan[0], 'end_day': args.plan[1],
                          'catalog_sha256': packet['catalog_sha256'], 'file_keys': [t['logical_file_key'] for t in tasks]}, indent=2))


if __name__ == '__main__':
    main()
