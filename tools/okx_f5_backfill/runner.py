"""Host runner, pinned Docker normalization dispatcher, and resumable F5 backfill CLI."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import time

from collectors.okx.catalog import QualificationError, strict_json
from collectors.okx.venue_bars import require
from tools.okx_f5_backfill.fetch import fetch_raw_archive
from tools.okx_f5_backfill.publish import PHYSICAL_STORAGE, publish_backfill, reclaim_verified_published_raw
from tools.okx_f5_backfill.state import (
    DEFAULT_MEM_FLOOR,
    GIB,
    GROUPS,
    LATEST_PATH,
    LOCK_PATH,
    NORM_ROOT,
    PINNED_IMAGE,
    PRIMUS_BUILD,
    PRIMUS_BUILD_SLICE,
    PYTHON_READER,
    RAW_ROOT,
    REPO,
    STATE_ROOT,
    STORAGE,
    atomic_write_json,
    check_host_floors,
    checkpoint_session,
    ensure_day_items,
    ensure_state_root,
    exclusive_lock,
    update_item,
)

MEM_RETRY_MIN_BYTES = 6 * GIB
MEM_RETRY_POLL_SEC = 30.0
MEM_RETRY_MAX_WAIT_SEC = 1800.0
MEM_RETRY_MAX_ATTEMPTS = 6


def _is_transient_mem_error(text: str) -> bool:
    if 'oom=True' in text:
        return False
    if 'F4_CLEAN_MEM_FLOOR' in text:
        return True
    return (
        'F5_DOCKER_NOT_CREATED' in text
        and 'rc=75' in text
        and any(tok in text for tok in ('less than 6 GiB', 'MemAvailable', 'Adopted workers'))
    )


def _wait_for_host_floors(
    *,
    storage: Path = STORAGE,
    min_mem: int = DEFAULT_MEM_FLOOR,
    recover_mem: int = MEM_RETRY_MIN_BYTES,
) -> dict:
    try:
        return check_host_floors(storage=storage, min_mem=min_mem)
    except QualificationError as exc:
        if 'F4_CLEAN_MEM_FLOOR' not in str(exc):
            raise
        last_exc = exc
    deadline = time.monotonic() + MEM_RETRY_MAX_WAIT_SEC
    target_mem = max(min_mem, recover_mem)
    while time.monotonic() < deadline:
        time.sleep(MEM_RETRY_POLL_SEC)
        try:
            return check_host_floors(storage=storage, min_mem=target_mem)
        except QualificationError as exc:
            if 'F4_CLEAN_MEM_FLOOR' not in str(exc):
                raise
            last_exc = exc
    raise last_exc


def date_range(start_date: str, end_date: str) -> list[str]:
    a = dt.date.fromisoformat(start_date)
    b = dt.date.fromisoformat(end_date)
    require(a <= b, f'F5_INVALID_DATE_RANGE:{start_date}>{end_date}')
    days = []
    cur = a
    while cur <= b:
        days.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return days


def run_docker_normalize(receipt_path: Path, *, day: str, group_name: str, timeout_s: int | None = None) -> dict:
    """Normalize one verified raw archive inside pinned Docker under primus-build slot containment."""
    cname = f'primus-hmd-okx-f5-{group_name.lower()}-{day}-{os.getpid()}'[:63]
    argv = [
        PRIMUS_BUILD, '--wait', '--',
        'sudo', '-n', 'docker', 'run',
        '--name', cname,
        '--pull', 'never',
        '--restart', 'no',
        '--read-only',
        '--network', 'none',
        '--ipc', 'private',
        '--cgroup-parent', PRIMUS_BUILD_SLICE,
        '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges',
        '--user', '1000:1000',
        '--cpus', '2',
        '--memory', '3g',
        '--memory-swap', '3g',
        '--pids-limit', '128',
        '--tmpfs', '/tmp:rw,noexec,nosuid,size=512m',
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
        '-s', '-B', '-m', 'tools.okx_f5_backfill.worker',
        '--receipt', str(receipt_path),
    ]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s)
    inspect_proc = subprocess.run(['sudo', '-n', 'docker', 'inspect', cname], capture_output=True, text=True, timeout=15)
    require(
        inspect_proc.returncode == 0,
        f'F5_DOCKER_NOT_CREATED:{group_name}:{day}:rc={proc.returncode},err={(proc.stderr or proc.stdout or inspect_proc.stderr)[-500:]}',
    )
    actual = json.loads(inspect_proc.stdout)[0]
    st = actual['State']
    subprocess.run(['sudo', '-n', 'docker', 'rm', cname], capture_output=True, timeout=15)

    log_dir = STATE_ROOT / 'logs' / f'{day}-{group_name}'
    log_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    atomic_write_json(log_dir / 'docker-inspect.json', actual)
    (log_dir / 'stdout.log').write_text(proc.stdout, encoding='utf-8')
    (log_dir / 'stderr.log').write_text(proc.stderr, encoding='utf-8')

    require(
        proc.returncode == 0 and st['ExitCode'] == 0 and st['Status'] == 'exited'
        and not st['OOMKilled'] and actual['RestartCount'] == 0,
        f'F5_DOCKER_FAILED:{group_name}:{day}:rc={proc.returncode},exit={st["ExitCode"]},oom={st["OOMKilled"]},err={proc.stderr[-500:]}',
    )
    summary_path = NORM_ROOT / group_name / day / 'worker-summary.json'
    raw_bytes = summary_path.read_bytes()
    strict_json(raw_bytes)
    return json.loads(raw_bytes.decode('utf-8'))


def run_backfill(
    *,
    start_date: str,
    end_date: str,
    publish_each_day: bool = True,
    publish_only: bool = False,
    run_probes: bool = True,
) -> dict:
    ensure_state_root()
    days = date_range(start_date, end_date)
    with exclusive_lock(LOCK_PATH, blocking=True):
        with checkpoint_session() as conn:
            ensure_day_items(conn, days, GROUPS)
            processed_days = []
            stopped_floor = None

            if not publish_only:
                for day in days:
                    day_normalized = False
                    for group in GROUPS:
                        row = conn.execute(
                            'SELECT * FROM backfill_items WHERE day=? AND group_name=?',
                            (day, group.name),
                        ).fetchone()
                        if row['status'] in ('NORMALIZED', 'PUBLISHED', 'QUARANTINED'):
                            continue

                        try:
                            floors = _wait_for_host_floors(storage=STORAGE)
                        except QualificationError as exc:
                            stopped_floor = str(exc)
                            break

                        receipt_path = RAW_ROOT / group.name / day / 'raw-receipt.json'
                        if row['status'] != 'FETCHED' or not receipt_path.is_file():
                            try:
                                rec = fetch_raw_archive(group, day)
                            except QualificationError as exc:
                                exc_str = str(exc)
                                cutoff_day = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=2)).isoformat()
                                if 'F5_CATALOG_FILE_COUNT:' in exc_str and exc_str.endswith(':0') and day < cutoff_day:
                                    update_item(conn, day, group.name, status='QUARANTINED', error=f'{type(exc).__name__}:{exc_str[:400]}')
                                    continue
                                raise
                            update_item(
                                conn, day, group.name, status='FETCHED',
                                raw_path=rec['raw_path'], raw_bytes=rec['raw_bytes'], raw_sha256=rec['raw_sha256'],
                            )
                        else:
                            rec = json.loads(receipt_path.read_text(encoding='utf-8'))

                        try:
                            _wait_for_host_floors(storage=STORAGE)
                        except QualificationError as exc:
                            stopped_floor = str(exc)
                            break

                        for attempt in range(1, MEM_RETRY_MAX_ATTEMPTS + 1):
                            try:
                                summary = run_docker_normalize(receipt_path, day=day, group_name=group.name)
                                update_item(
                                    conn, day, group.name, status='NORMALIZED',
                                    norm_dir=summary['norm_dir'], parquet_bytes=summary['parquet_bytes'],
                                    rows=summary['rows'], wall_sec=summary['wall_sec'],
                                    cpu_sec=summary['cpu_sec'], peak_rss_kib=summary['peak_rss_kib'],
                                )
                                day_normalized = True
                                break
                            except Exception as exc:
                                exc_str = str(exc)
                                full = f'{type(exc).__name__}:{exc_str}'
                                msg = f'{type(exc).__name__}:{exc_str[:180]} | {exc_str[-210:]}' if len(exc_str) > 400 else full
                                if _is_transient_mem_error(full) and attempt < MEM_RETRY_MAX_ATTEMPTS:
                                    try:
                                        _wait_for_host_floors(storage=STORAGE, min_mem=MEM_RETRY_MIN_BYTES)
                                    except QualificationError as wait_exc:
                                        stopped_floor = str(wait_exc)
                                        break
                                    continue
                                if 'ArchiveError:' in full and 'oom=False' in full:
                                    update_item(conn, day, group.name, status='QUARANTINED', error=msg)
                                    break
                                update_item(conn, day, group.name, status='FAILED', error=msg)
                                raise
                        if stopped_floor:
                            break

                    if stopped_floor:
                        break
                    if publish_each_day:
                        day_has_normalized = day_normalized or (
                            conn.execute(
                                "SELECT 1 FROM backfill_items WHERE day=? AND status='NORMALIZED' LIMIT 1",
                                (day,),
                            ).fetchone()
                            is not None
                        )
                        if day_has_normalized:
                            pub = publish_backfill(conn, run_probes=run_probes)
                            if pub.get('status') != 'IDLE_NOTHING_TO_PUBLISH':
                                processed_days.append({'day': day, 'publication': pub})

            final_pub = None
            if not publish_each_day or publish_only:
                final_pub = publish_backfill(conn, run_probes=run_probes)

            floors_after = check_host_floors(storage=STORAGE, min_mem=1)
            stats = [
                dict(r) for r in conn.execute(
                    'SELECT day, group_name, status, raw_bytes, parquet_bytes, rows, wall_sec, cpu_sec, peak_rss_kib '
                    'FROM backfill_items WHERE day >= ? AND day <= ? ORDER BY day, group_name',
                    (days[0], days[-1]),
                )
            ]
            out = {
                'status': 'STOPPED_FLOOR' if stopped_floor else 'COMPLETE',
                'stopped_reason': stopped_floor,
                'start_date': start_date,
                'end_date': end_date,
                'floors_after': floors_after,
                'day_publications': processed_days,
                'final_publication': final_pub,
                'items': stats,
                'updated_at_ms': int(time.time() * 1000),
            }
            atomic_write_json(LATEST_PATH, out)
            return out


def install_batch_service(start_date: str, end_date: str, *, service_name: str = 'primus-hmd-okx-f5-backfill') -> dict:
    """Install a clean restart=no oneshot systemd service for bounded unattended multi-day F5 backfill."""
    require(service_name.startswith('primus-hmd-okx-f5-'), f'F5_INVALID_SERVICE_NAME:{service_name}')
    dest = Path('/etc/systemd/system') / f'{service_name}.service'
    body = '\n'.join([
        '[Unit]',
        f'Description=Primus HMD OKX F5 ETH backfill ({start_date}..{end_date})',
        'After=docker.service primus-hmd-volume-guard.service network-online.target',
        'Wants=network-online.target',
        'ConditionPathIsMountPoint=/mnt/primus_market_data_01',
        '',
        '[Service]',
        'Type=oneshot',
        'User=bobby',
        'Group=bobby',
        f'WorkingDirectory={REPO}',
        'TimeoutStartSec=0',
        'Restart=no',
        f'ExecStart={PYTHON_READER} -B -m tools.okx_f5_backfill.runner --start-date {start_date} --end-date {end_date}',
        '',
        '[Install]',
        'WantedBy=multi-user.target',
        '',
    ])
    proc = subprocess.run(['sudo', '-n', 'tee', str(dest)], input=body, text=True, capture_output=True, timeout=15)
    require(proc.returncode == 0, f'F5_SYSTEMD_INSTALL_FAILED:{proc.stderr}')
    subprocess.run(['sudo', '-n', 'chmod', '0644', str(dest)], check=True, timeout=10)
    subprocess.run(['sudo', '-n', 'systemctl', 'daemon-reload'], check=True, timeout=15)
    return {'status': 'INSTALLED', 'unit': str(dest), 'range': [start_date, end_date]}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description='Clean F5 ETH-2025 6-group backfill runner')
    p.add_argument('--start-date', default=None)
    p.add_argument('--end-date', default=None)
    p.add_argument('--publish-only', action='store_true')
    p.add_argument('--no-publish-each-day', action='store_true')
    p.add_argument('--skip-probes', action='store_true')
    p.add_argument('--install-service', action='store_true')
    p.add_argument('--service-name', default='primus-hmd-okx-f5-backfill')
    p.add_argument('--reclaim-published-raw', action='store_true')
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--fast-size-check', action='store_true')
    args = p.parse_args(argv)
    if args.reclaim_published_raw:
        ensure_state_root()
        with exclusive_lock(LOCK_PATH, blocking=True), checkpoint_session() as conn:
            res = reclaim_verified_published_raw(
                conn,
                dry_run=args.dry_run,
                verify_parquet_sha=not args.fast_size_check,
            )
        print(json.dumps(res, sort_keys=True), flush=True)
        return 0
    if not args.start_date:
        p.error('--start-date is required unless --reclaim-published-raw is set')
    end_d = args.end_date or args.start_date
    if args.install_service:
        res = install_batch_service(args.start_date, end_d, service_name=args.service_name)
        print(json.dumps(res, sort_keys=True), flush=True)
        return 0
    out = run_backfill(
        start_date=args.start_date,
        end_date=end_d,
        publish_each_day=not args.no_publish_each_day,
        publish_only=args.publish_only,
        run_probes=not args.skip_probes,
    )
    print(json.dumps({
        'status': out['status'],
        'stopped_reason': out['stopped_reason'],
        'items': len(out['items']),
        'storage_free_gib': round(out['floors_after']['storage_free_bytes'] / (1024**3), 2),
    }, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
