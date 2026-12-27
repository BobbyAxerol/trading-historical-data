"""Install systemd units for Hyperliquid/Bybit 5m & daily sync and Binance/Bybit liquidation WS daemon."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SYSTEMD_DIR = Path("/etc/systemd/system")

UNITS: dict[str, str] = {
    "primus-hmd-cross-venue-5m.service": """[Unit]
Description=Primus HMD Cross-Venue 5m Snapshot (Hyperliquid + Bybit + OKX Liquidations)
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.cross_venue_perps.sync --tick-5m
CPUQuota=75%
MemoryHigh=384M
MemoryMax=512M
MemorySwapMax=0
TimeoutStartSec=120
Nice=10
""",
    "primus-hmd-cross-venue-5m.timer": """[Unit]
Description=Run Primus HMD Cross-Venue 5m Snapshot every 5 minutes (offset +2m)

[Timer]
OnCalendar=*-*-* *:02/5:00
AccuracySec=5s
Persistent=false
Unit=primus-hmd-cross-venue-5m.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-cross-venue-daily.service": """[Unit]
Description=Primus HMD Cross-Venue Perps Daily Incremental Sync + Audit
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.cross_venue_perps.sync --daily --audit
CPUQuota=150%
MemoryHigh=768M
MemoryMax=1024M
MemorySwapMax=0
TimeoutStartSec=1800
Nice=12
""",
    "primus-hmd-cross-venue-daily.timer": """[Unit]
Description=Run Primus HMD Cross-Venue Perps Daily Sync at 02:05 UTC

[Timer]
OnCalendar=*-*-* 02:05:00
RandomizedDelaySec=120
Persistent=true
Unit=primus-hmd-cross-venue-daily.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-liquidations-ws.service": """[Unit]
Description=Primus HMD Binance & Bybit Forced Liquidations WebSocket Daemon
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
Environment=MALLOC_ARENA_MAX=2
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.cross_venue_perps.liquidations
CPUQuota=25%
MemoryHigh=384M
MemoryMax=512M
MemorySwapMax=0
Restart=always
RestartSec=10
Nice=10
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
