"""Install systemd units for Binance Vision daily sync and Phase 3 aggTrades 1m backfill."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SYSTEMD_DIR = Path("/etc/systemd/system")

UNITS: dict[str, str] = {
    "primus-hmd-binance-vision-daily.service": """[Unit]
Description=Primus HMD Binance Vision Daily T-1 Incremental Sync + Audit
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.binance_vision_hmd.sync --daily --audit
CPUQuota=150%
MemoryHigh=1536M
MemoryMax=2048M
MemorySwapMax=0
TimeoutStartSec=3600
Nice=12
""",
    "primus-hmd-binance-vision-daily.timer": """[Unit]
Description=Run Primus HMD Binance Vision Daily Sync at 02:30 UTC

[Timer]
OnCalendar=*-*-* 02:30:00
RandomizedDelaySec=120
Persistent=true
Unit=primus-hmd-binance-vision-daily.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-binance-orderflow-backfill.service": """[Unit]
Description=Primus HMD Binance Vision aggTrades -> 1m Orderflow Backfill (Core-9)
After=network-online.target mnt-primus_market_data_01.mount
Wants=network-online.target
RequiresMountsFor=/mnt/primus_market_data_01

[Service]
Type=simple
User=bobby
Group=bobby
WorkingDirectory=/srv/primus/src/historical-market-data
Environment=PYTHONPATH=/srv/primus/src/historical-market-data
Environment=HISTORICAL_MARKET_DATA_ROOT=/mnt/primus_market_data_01/primus/historical-market-data/storage
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.binance_vision_hmd.orderflow_1m
CPUQuota=150%
MemoryHigh=1536M
MemoryMax=2048M
MemorySwapMax=0
Restart=on-failure
RestartSec=30
Nice=15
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
