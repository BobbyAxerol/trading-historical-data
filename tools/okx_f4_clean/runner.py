"""Host orchestrator for clean F4 modes: canary, venue, eth-rest, eth-archive."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from tools.okx_f4_clean.alerts import send_alert, write_heartbeat
from tools.okx_f4_clean.publish import PHYSICAL_STORAGE, publish_cycle
from tools.okx_f4_clean.state import (
    CERT_PATH,
    HINTS_PATH,
    LEDGER_PATH,
    PINNED_IMAGE,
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


def _docker_run(*, mode: str, cycle_id: str, manifest_sha: str, timeout_s: int = 3300) -> dict:
    cname = f'primus-hmd-okx-f4-clean-{mode}-{cycle_id[:12]}'
    argv = [
        'sudo', '-n', 'docker', 'run',
        '--name', cname,
        '--pull', 'never',
        '--restart', 'no',
        '--read-only',
        '--network', 'bridge',
        '--ipc', 'private',
        '--cgroup-parent', 'primus-build.slice',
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


def run_mode(mode: str, *, send_test_alert: bool = False) -> dict:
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
            result = _docker_run(mode=mode, cycle_id=cycle_id, manifest_sha=manifest_sha)
            pub = publish_cycle(result)
            new_manifest_sha = pub.get('cas', {}).get('new_manifest_sha256', manifest_sha)

            if mode == 'canary':
                with shared_ledger_session(LEDGER_PATH, now_ms=int(time.time() * 1000)) as sh:
                    issue_certificate(sh, storage=STORAGE, canary_cycle_sha=cycle_id,
                                      manifest_sha256=new_manifest_sha, now_ms=int(time.time() * 1000))

            if result.get('rotation_proposal') is not None:
                rot_state = strict_json(ROTATION_PATH.read_bytes()) if ROTATION_PATH.exists() else f4rm_rotation.empty()
                updated_rot = f4rm_rotation.advance(rot_state, result['rotation_proposal'])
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
                    detail=f'changed={pub.get("changed_datasets", [])}',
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


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description='Clean F4 incremental host runner')
    p.add_argument('--mode', required=True, choices=('canary', 'venue', 'eth-rest', 'eth-archive'))
    p.add_argument('--test-alert', action='store_true')
    args = p.parse_args(argv)
    out = run_mode(args.mode, send_test_alert=args.test_alert)
    print(json.dumps(dict(status=out['status'], mode=args.mode, cycle=out['cycle'],
                          changed=out['publication'].get('changed_datasets', []),
                          manifest_sha256=out['heartbeat']['manifest_sha256']), sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
