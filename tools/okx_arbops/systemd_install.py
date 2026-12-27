"""Install systemd services & timers for OKX Arbops daily sync and 5m Spread Book L5 snapshots."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SYSTEMD_DIR = Path("/etc/systemd/system")

UNITS: dict[str, str] = {
    "primus-hmd-okx-arbops-daily.service": """[Unit]
Description=Primus HMD OKX Arbops Extended Daily Sync + Audit
After=network-online.target mnt-primus_market_data_01.mount
Wants=network-online.target
RequiresMountsFor=/mnt/primus_market_data_01

[Service]
Type=oneshot
User=bobby
Group=bobby
WorkingDirectory=/srv/primus/src/historical-market-data
Environment=PYTHONPATH=/srv/primus/src/historical-market-data
Environment=HISTORICAL_MARKET_DATA_ROOT=/mnt/primus_market_data_01/primus/historical-market-data/storage
Environment=MALLOC_ARENA_MAX=2
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.okx_arbops.sync --daily --audit
CPUQuota=150%
MemoryHigh=1536M
MemoryMax=2048M
MemorySwapMax=0
TimeoutStartSec=2400
Nice=10
""",
    "primus-hmd-okx-arbops-daily.timer": """[Unit]
Description=Run Primus HMD OKX Arbops Extended Daily Sync at 02:40 UTC

[Timer]
OnCalendar=*-*-* 02:40:00
RandomizedDelaySec=120
Persistent=true
Unit=primus-hmd-okx-arbops-daily.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-okx-spread-l5-5m.service": """[Unit]
Description=Primus HMD OKX Spread Book L5 5m Snapshot
After=network-online.target mnt-primus_market_data_01.mount
Wants=network-online.target
RequiresMountsFor=/mnt/primus_market_data_01

[Service]
Type=oneshot
User=bobby
Group=bobby
WorkingDirectory=/srv/primus/src/historical-market-data
Environment=PYTHONPATH=/srv/primus/src/historical-market-data
Environment=HISTORICAL_MARKET_DATA_ROOT=/mnt/primus_market_data_01/primus/historical-market-data/storage
Environment=MALLOC_ARENA_MAX=2
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.okx_arbops.sync --spread-l5
CPUQuota=50%
MemoryHigh=192M
MemoryMax=256M
MemorySwapMax=0
TimeoutStartSec=120
Nice=10
""",
    "primus-hmd-okx-spread-l5-5m.timer": """[Unit]
Description=Run Primus HMD OKX Spread Book L5 Snapshot every 5 minutes

[Timer]
OnCalendar=*:0/5
RandomizedDelaySec=10
Persistent=true
Unit=primus-hmd-okx-spread-l5-5m.service

[Install]
WantedBy=timers.target
""",
}


def install_units() -> list[Path]:
    installed: list[Path] = []
    for name, body in UNITS.items():
        dst = SYSTEMD_DIR / name
        proc = subprocess.run(["sudo", "-n", "tee", str(dst)], input=body, text=True, capture_output=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"failed to install {dst}: {proc.stderr or proc.stdout}")
        chmod = subprocess.run(["sudo", "-n", "chmod", "0644", str(dst)], capture_output=True, text=True, check=False)
        if chmod.returncode != 0:
            raise RuntimeError(f"failed to chmod {dst}: {chmod.stderr or chmod.stdout}")
        installed.append(dst)
    return installed


def main() -> int:
    for p in install_units():
        print(f"installed: {p}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
