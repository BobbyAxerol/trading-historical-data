"""Render and install clean systemd services and timers for the 3 F4 modes."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess

from tools.okx_f4_clean.state import PRIMUS_BUILD, PRIMUS_BUILD_SLICE, PYTHON_READER, REPO

MODES = ('venue', 'eth-rest', 'eth-archive', 'catchup')
CALENDARS = {
    'venue': '*-*-* *:00/30:00 UTC',
    'eth-rest': '*-*-* *:00/15:00 UTC',
    'eth-archive': '*-*-* 12:00:00 UTC',
    'catchup': '*-*-* 00:30:00 UTC',
}
SYSTEMD_DIR = Path('/etc/systemd/system')


def unit_name(mode: str) -> str:
    if mode not in MODES:
        raise ValueError(f'unsupported mode: {mode}')
    return f'primus-hmd-okx-f4-{mode}'


def render_service(mode: str) -> str:
    name = unit_name(mode)
    # eth-archive delegates to tools.okx_f5_backfill which wraps each Docker worker in primus-build2 --wait;
    # invoking an outer primus-build2 slot on eth-archive would deadlock against its own child containers.
    timeouts = {'eth-archive': '21600', 'catchup': '7200'}
    if mode == 'eth-archive':
        exec_cmds = [f'{PYTHON_READER} -B -m tools.okx_f4_clean.runner --mode {mode}']
    elif mode == 'catchup':
        exec_cmds = [
            f'{PRIMUS_BUILD} --wait -- {PYTHON_READER} -B -m tools.okx_f4_clean.runner --mode venue --catchup-cycles 8',
            f'{PRIMUS_BUILD} --wait -- {PYTHON_READER} -B -m tools.okx_f4_clean.runner --mode eth-rest --catchup-cycles 8',
        ]
    else:
        exec_cmds = [f'{PRIMUS_BUILD} --wait -- {PYTHON_READER} -B -m tools.okx_f4_clean.runner --mode {mode}']
    return '\n'.join([
        '[Unit]',
        f'Description=Primus HMD OKX F4 incremental ({mode})',
        'After=docker.service primus-hmd-volume-guard.service network-online.target',
        'Wants=network-online.target',
        'ConditionPathIsMountPoint=/mnt/primus_market_data_01',
        '',
        '[Service]',
        'Type=oneshot',
        'User=bobby',
        'Group=bobby',
        f'WorkingDirectory={REPO}',
        f'Slice={PRIMUS_BUILD_SLICE}',
        f'TimeoutStartSec={timeouts.get(mode, "3600")}',
        'TimeoutStopSec=30',
        'Restart=no',
        *(f'ExecStart={cmd}' for cmd in exec_cmds),
        '',
        '[Install]',
        'WantedBy=multi-user.target',
        '',
    ])


def render_timer(mode: str) -> str:
    name = unit_name(mode)
    return '\n'.join([
        '[Unit]',
        f'Description=Timer for Primus HMD OKX F4 incremental ({mode})',
        '',
        '[Timer]',
        f'OnCalendar={CALENDARS[mode]}',
        'AccuracySec=1s',
        'RandomizedDelaySec=0',
        'Persistent=false',
        f'Unit={name}.service',
        '',
        '[Install]',
        'WantedBy=timers.target',
        '',
    ])


def install_units(*, enable_timers: bool = True) -> dict:
    written = []
    for mode in MODES:
        name = unit_name(mode)
        for suffix, body in (('.service', render_service(mode)), ('.timer', render_timer(mode))):
            dest = SYSTEMD_DIR / f'{name}{suffix}'
            proc = subprocess.run(
                ['sudo', '-n', 'tee', str(dest)],
                input=body, text=True, capture_output=True, timeout=15,
            )
            if proc.returncode != 0:
                raise RuntimeError(f'failed writing {dest}: {proc.stderr}')
            subprocess.run(['sudo', '-n', 'chmod', '0644', str(dest)], check=True, timeout=10)
            written.append(str(dest))
    subprocess.run(['sudo', '-n', 'systemctl', 'daemon-reload'], check=True, timeout=15)
    if enable_timers:
        timers = [f'{unit_name(m)}.timer' for m in MODES]
        subprocess.run(['sudo', '-n', 'systemctl', 'enable', '--now', *timers], check=True, timeout=20)
    return dict(status='INSTALLED', units=written, timers_enabled=enable_timers)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description='Install clean F4 systemd services and timers')
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--no-enable', action='store_true')
    args = p.parse_args(argv)
    if args.dry_run:
        for mode in MODES:
            print(f'=== {unit_name(mode)}.service ===\n{render_service(mode)}')
            print(f'=== {unit_name(mode)}.timer ===\n{render_timer(mode)}')
        return 0
    res = install_units(enable_timers=not args.no_enable)
    print(json.dumps(res, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
