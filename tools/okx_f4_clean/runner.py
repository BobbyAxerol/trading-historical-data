"""Host orchestrator for clean F4 modes: canary, venue, eth-rest, eth-archive."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from collectors.okx.catalog import QualificationError, strict_json
from collectors.okx.venue_bars import require
from tools.okx_f4_clean.alerts import send_alert, write_heartbeat
from tools.okx_f4_clean.publish import PHYSICAL_STORAGE, publish_cycle
from tools.okx_f4_clean.state import (
    ARCHIVE_STATE_PATH,
    CERT_PATH,
    HINTS_PATH,
    LEDGER_PATH,
    PINNED_IMAGE,
    PRIMUS_BUILD_SLICE,
    REPO,
    ROTATION_PATH,
    RUN_LOCK_PATH,
    STATE_ROOT,
    STORAGE,
    anchor_clean_canary,
    atomic_write_json,
    check_host_floors,
    ensure_state_root,
    exclusive_lock,
    issue_certificate,
    shared_ledger_session,
)
from tools.okx_overnight import f4rm_rotation


def _docker_run(*, mode: str, cycle_id: str, manifest_sha: str, catchup: bool = False, timeout_s: int = 3300) -> dict:
    cname = f'primus-hmd-okx-f4-clean-{mode}-{cycle_id[:12]}'
    argv = [
        'sudo', '-n', 'docker', 'run',
        '--name', cname,
        '--pull', 'never',
        '--restart', 'no',
        '--read-only',
        '--network', 'bridge',
        '--ipc', 'private',
        '--cgroup-parent', PRIMUS_BUILD_SLICE,
        '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges',
        '--user', '1000:1000',
        '--cpus', '1',
        '--memory', '2g',
        '--memory-swap', '2g',
        '--pids-limit', '128',
        '--tmpfs', '/tmp:rw,noexec,nosuid,size=128m',
        '--log-opt', 'max-size=4m',
        '--log-opt', 'max-file=1',
        '-e', 'PYTHONDONTWRITEBYTECODE=1',
        '-e', 'PYTHONUNBUFFERED=1',
        '-e', f'PYTHONPATH={REPO}',
        '-e', 'OMP_NUM_THREADS=1',
        '-e', 'OPENBLAS_NUM_THREADS=1',
        '-e', 'MALLOC_ARENA_MAX=2',
        '--mount', f'type=bind,src={REPO},dst={REPO},readonly',
        '--mount', f'type=bind,src={PHYSICAL_STORAGE},dst=/canonical,readonly',
        '--mount', f'type=bind,src={STATE_ROOT},dst={STATE_ROOT}',
        '-w', str(REPO),
        '--entrypoint', 'python',
        PINNED_IMAGE,
        '-s', '-B', '-m', 'tools.okx_f4_clean.worker',
        '--mode', mode,
        '--cycle', cycle_id,
        '--manifest-sha', manifest_sha,
    ]
    if catchup:
        argv.append('--catchup')
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s)
    inspect_raw = subprocess.check_output(['sudo', '-n', 'docker', 'inspect', cname], text=True, timeout=15)
    actual = json.loads(inspect_raw)[0]
    state = actual['State']
    # Clean up exited container metadata only after capturing inspect facts
    subprocess.run(['sudo', '-n', 'docker', 'rm', cname], capture_output=True, timeout=15)

    cycle_dir = STATE_ROOT / 'cycles' / f'{mode}-{cycle_id}'
    atomic_write_json(cycle_dir / 'docker-inspect.json', actual)
    (cycle_dir / 'docker-stdout.log').write_text(proc.stdout, encoding='utf-8')
    (cycle_dir / 'docker-stderr.log').write_text(proc.stderr, encoding='utf-8')

    require(proc.returncode == 0 and state['ExitCode'] == 0 and state['Status'] == 'exited'
            and not state['OOMKilled'] and actual['RestartCount'] == 0,
            f'F4_CLEAN_DOCKER_FAILED:rc={proc.returncode},exit={state["ExitCode"]},oom={state["OOMKilled"]},err={proc.stderr[-500:]}')
    return strict_json((cycle_dir / 'result.json').read_bytes())


def _run_eth_archive(*, send_test_alert: bool = False) -> dict:
    """Ingest, normalize, CAS-publish, and 3-env verify T-1 OKX 6-group archives via F5 pipeline."""
    ensure_state_root()
    floors = check_host_floors()
    now_dt = datetime.now(timezone.utc)
    now_ms = int(now_dt.timestamp() * 1000)
    target_day = (now_dt.date() - timedelta(days=1)).isoformat()
    cycle_id = hashlib.sha256(f'eth-archive:{target_day}:{now_ms}:{os.getpid()}'.encode()).hexdigest()
    manifest_sha = hashlib.sha256((STORAGE / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()

    with exclusive_lock(RUN_LOCK_PATH, blocking=True):
        lock_now_ms = int(time.time() * 1000)
        with shared_ledger_session(LEDGER_PATH, now_ms=lock_now_ms):
            require(CERT_PATH.exists(), 'F4_CLEAN_CANARY_CERTIFICATE_REQUIRED_BEFORE_ONGOING')
        write_heartbeat(mode='eth-archive', phase='STARTING', cycle=cycle_id, manifest_sha256=manifest_sha)

    try:
        from tools.okx_f5_backfill.runner import run_backfill

        # Do not hold F4 RUN_LOCK_PATH while waiting on F5 backfill lock/Docker so venue & eth-rest keep running.
        not_published_msg = None
        try:
            res = run_backfill(start_date=target_day, end_date=target_day, publish_each_day=True, run_probes=True)
        except QualificationError as exc:
            msg = str(exc)
            if 'F5_CATALOG_FILE_COUNT:' in msg and msg.endswith(':0'):
                res = None
                not_published_msg = msg
            else:
                raise

        if not_published_msg is not None:
            pub = {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}
            new_manifest_sha = hashlib.sha256((STORAGE / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            archive_meta = dict(status='ARCHIVE_NOT_PUBLISHED_YET', target_day=target_day, reason=not_published_msg)
        else:
            day_pubs = res.get('day_publications', [])
            pub = day_pubs[-1]['publication'] if day_pubs else {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}
            new_manifest_sha = hashlib.sha256((STORAGE / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            changed = []
            if pub.get('core_days'):
                changed.append('okx_orderbook_v1')
            if pub.get('deriv_new_days'):
                changed.append('okx_eth_coin_derivatives_v1')
            pub = dict(pub, changed_datasets=changed)
            archive_meta = dict(status=res['status'], target_day=target_day, items=len(res.get('items', [])), stopped_reason=res.get('stopped_reason'))

        with exclusive_lock(RUN_LOCK_PATH, blocking=True):
            done_ms = int(time.time() * 1000)
            if not_published_msg is None:
                target_day_ms = int(datetime.fromisoformat(target_day).replace(tzinfo=timezone.utc).timestamp() * 1000)
                atomic_write_json(ARCHIVE_STATE_PATH, dict(last_day=target_day, last_day_ms=target_day_ms, updated_ms=done_ms))
            with shared_ledger_session(LEDGER_PATH, now_ms=done_ms) as sh:
                rep = sh.report(now_ms=done_ms)
            beat = write_heartbeat(
                mode='eth-archive',
                phase='SCHEDULED_COMPLETE',
                cycle=cycle_id,
                manifest_sha256=new_manifest_sha,
                requests=rep['charged']['requests'],
                response_bytes=rep['charged']['response_bytes'],
                paused_series=0,
                extra=dict(floors=floors, publication=pub, archive=archive_meta),
            )
            alert_receipt = (
                send_alert(beat, reason='COMMISSIONING_TEST', detail=f'archive={target_day},changed={pub["changed_datasets"]}')
                if send_test_alert else None
            )
        return dict(status='PASS', mode='eth-archive', cycle=cycle_id, publication=pub, heartbeat=beat, alert=alert_receipt, archive=archive_meta)
    except Exception as exc:
        with exclusive_lock(RUN_LOCK_PATH, blocking=True):
            err_beat = write_heartbeat(mode='eth-archive', phase='STOPPED_ERROR', cycle=cycle_id, manifest_sha256=manifest_sha)
            try:
                send_alert(err_beat, reason='CONTROLLER_FAILURE', detail=f'{type(exc).__name__}:{str(exc)[:300]}')
            except Exception:
                pass
        raise


def run_mode(mode: str, *, send_test_alert: bool = False, catchup: bool = False) -> dict:
    if mode == 'eth-archive':
        return _run_eth_archive(send_test_alert=send_test_alert)
    ensure_state_root()
    with exclusive_lock(RUN_LOCK_PATH, blocking=True):
        floors = check_host_floors()
        now_ms = int(time.time() * 1000)
        manifest_sha = hashlib.sha256((STORAGE / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
        cycle_id = hashlib.sha256(f'{mode}:{now_ms}:{os.getpid()}'.encode()).hexdigest()

        # Ensure clean shared ledger + anchor/certificate before container worker starts
        with shared_ledger_session(LEDGER_PATH, now_ms=now_ms) as sh:
            if mode == 'canary':
                anchor_clean_canary(sh, cycle_id=cycle_id, now_ms=now_ms)
                issue_certificate(
                    sh,
                    storage=STORAGE,
                    canary_cycle_sha=cycle_id,
                    manifest_sha256=manifest_sha,
                    now_ms=int(time.time() * 1000),
                )
            else:
                require(CERT_PATH.exists(), 'F4_CLEAN_CANARY_CERTIFICATE_REQUIRED_BEFORE_ONGOING')

        hb_mode = 'venue' if mode == 'canary' else mode
        write_heartbeat(mode=hb_mode, phase='STARTING', cycle=cycle_id, manifest_sha256=manifest_sha)
        try:
            result = _docker_run(mode=mode, cycle_id=cycle_id, manifest_sha=manifest_sha, catchup=catchup)
            pub = publish_cycle(result)
            new_manifest_sha = pub.get('cas', {}).get('new_manifest_sha256', manifest_sha)

            if mode == 'canary':
                with shared_ledger_session(LEDGER_PATH, now_ms=int(time.time() * 1000)) as sh:
                    issue_certificate(sh, storage=STORAGE, canary_cycle_sha=cycle_id,
                                      manifest_sha256=new_manifest_sha, now_ms=int(time.time() * 1000))

            if result.get('rotation_proposal') is not None:
                rot_state = strict_json(ROTATION_PATH.read_bytes()) if ROTATION_PATH.exists() else f4rm_rotation.empty()
                base_rot = dict(rot_state, accepted={}) if catchup else rot_state
                updated_rot = f4rm_rotation.advance(base_rot, result['rotation_proposal'])
                if catchup:
                    updated_rot = f4rm_rotation.state(dict(
                        rot_state,
                        after=updated_rot['after'],
                        accepted={**rot_state['accepted'], **updated_rot['accepted']},
                    ))
                atomic_write_json(ROTATION_PATH, updated_rot)

            if result.get('next_hints'):
                atomic_write_json(HINTS_PATH, result['next_hints'])

            has_gaps = bool(result.get('skipped')) or any(
                'metrics' in str(v.get('descriptor', {}).get('path', '')) for v in result.get('venue', [])
            )
            if mode == 'canary':
                phase = 'PUBLISHED_WITH_SOURCE_GAPS' if has_gaps else 'PUBLISHED'
            else:
                phase = 'SCHEDULED_COMPLETE_WITH_SOURCE_GAPS' if has_gaps else 'SCHEDULED_COMPLETE'

            with shared_ledger_session(LEDGER_PATH, now_ms=int(time.time() * 1000)) as sh:
                rep = sh.report(now_ms=int(time.time() * 1000))
            beat = write_heartbeat(
                mode='venue' if mode == 'canary' else mode,
                phase=phase,
                cycle=cycle_id,
                manifest_sha256=new_manifest_sha,
                requests=rep['charged']['requests'],
                response_bytes=rep['charged']['response_bytes'],
                paused_series=len(result.get('skipped', [])),
                extra=dict(floors=floors, publication=pub, archive=result.get('archive')),
            )
            if send_test_alert or mode == 'canary':
                alert_receipt = send_alert(
                    beat,
                    reason='COMMISSIONING_TEST',
                    detail=f'changed={_changed_datasets(pub)}',
                )
            else:
                alert_receipt = None
            return dict(status='PASS', mode=mode, cycle=cycle_id, publication=pub, heartbeat=beat, alert=alert_receipt)
        except Exception as exc:
            err_beat = write_heartbeat(mode='venue' if mode == 'canary' else mode, phase='STOPPED_ERROR',
                                       cycle=cycle_id, manifest_sha256=manifest_sha)
            try:
                send_alert(err_beat, reason='CONTROLLER_FAILURE', detail=f'{type(exc).__name__}:{str(exc)[:300]}')
            except Exception:
                pass
            raise


def _changed_datasets(pub: dict) -> list[str]:
    """Return changed dataset IDs across both top-level and CAS-nested publication receipts."""
    return list(pub.get('changed_datasets') or pub.get('cas', {}).get('changed_datasets') or [])


def run_catchup(mode: str, *, max_cycles: int = 1, send_test_alert: bool = False, min_headroom_requests: int = 200) -> dict:
    """Run up to max_cycles sequential bounded cycles while respecting host floors and daily GET quota."""
    require(isinstance(max_cycles, int) and 1 <= max_cycles <= 20, f'F4_CLEAN_INVALID_CATCHUP_CYCLES:{max_cycles}')
    require(max_cycles == 1 or mode in ('venue', 'eth-rest'), f'F4_CLEAN_CATCHUP_MODE_UNSUPPORTED:{mode}')
    outputs: list[dict] = []
    stop_reason: str | None = None
    catchup = max_cycles > 1
    idle_target = 2 if mode == 'eth-rest' else 1
    consecutive_idle = 0
    for idx in range(max_cycles):
        if idx > 0:
            check_host_floors()
            now_ms = int(time.time() * 1000)
            with shared_ledger_session(LEDGER_PATH, now_ms=now_ms) as sh:
                rep = sh.report(now_ms=now_ms)
            remaining = rep['caps']['requests'] - rep['charged']['requests']
            if remaining < min_headroom_requests:
                stop_reason = f'QUOTA_HEADROOM_LOW:{remaining}'
                break
        out = run_mode(mode, send_test_alert=(send_test_alert and idx == 0), catchup=catchup)
        outputs.append(out)
        if _changed_datasets(out['publication']):
            consecutive_idle = 0
        else:
            consecutive_idle += 1
            if consecutive_idle >= idle_target:
                stop_reason = 'CAUGHT_UP_IDLE'
                break
    last = outputs[-1]
    return dict(
        last,
        cycles_run=len(outputs),
        catchup_stop_reason=stop_reason,
        all_changed=[d for o in outputs for d in _changed_datasets(o['publication'])],
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description='Clean F4 incremental host runner')
    p.add_argument('--mode', required=True, choices=('canary', 'venue', 'eth-rest', 'eth-archive'))
    p.add_argument('--test-alert', action='store_true')
    p.add_argument('--catchup-cycles', type=int, default=1)
    args = p.parse_args(argv)
    out = run_catchup(args.mode, max_cycles=args.catchup_cycles, send_test_alert=args.test_alert)
    print(json.dumps(dict(status=out['status'], mode=args.mode, cycle=out['cycle'],
                          cycles_run=out['cycles_run'],
                          catchup_stop_reason=out['catchup_stop_reason'],
                          changed=_changed_datasets(out['publication']),
                          manifest_sha256=out['heartbeat']['manifest_sha256']), sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
