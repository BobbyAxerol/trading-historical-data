"""Install systemd service & timer units for Deribit Cấp 2 (5m chain) & Cấp 1 (daily trades sync)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SYSTEMD_DIR = Path("/etc/systemd/system")

UNITS: dict[str, str] = {
    "primus-hmd-deribit-chain-5m.service": """[Unit]
Description=Primus HMD Deribit Options Cap 2 Live Full Chain Snapshot (5m)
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.chain_5m
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.usdc_sync --chain
CPUQuota=100%
MemoryHigh=768M
MemoryMax=1024M
MemorySwapMax=0
TimeoutStartSec=180
Nice=10
""",
    "primus-hmd-deribit-chain-5m.timer": """[Unit]
Description=Run Primus HMD Deribit Options Cap 2 Full Chain Snapshot every 5 minutes

[Timer]
OnCalendar=*-*-* *:00/5:00
AccuracySec=5s
Persistent=false
Unit=primus-hmd-deribit-chain-5m.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-deribit-trades-daily.service": """[Unit]
Description=Primus HMD Deribit Options Cap 1 Daily Incremental Trades, Snapshot 5m & Enrichment Sync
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.trades_sync --daily
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.enrich_sync --daily
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.usdc_sync --daily
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.futures_trades_sync --daily
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.audit
CPUQuota=200%
MemoryHigh=2048M
MemoryMax=3072M
MemorySwapMax=0
TimeoutStartSec=5400
Nice=10
""",
    "primus-hmd-deribit-trades-daily.timer": """[Unit]
Description=Run Primus HMD Deribit Options Cap 1 Daily Sync at 01:15 UTC

[Timer]
OnCalendar=*-*-* 01:15:00
RandomizedDelaySec=120
Persistent=true
Unit=primus-hmd-deribit-trades-daily.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-deribit-futures-trades-backfill.service": """[Unit]
Description=Primus HMD Deribit Futures Block Trades & 1m Flow Backfill (BTC/ETH 2024+)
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.deribit_options_live.futures_trades_sync --currencies BTC,ETH --start-day 2024-11-21
CPUQuota=100%
MemoryHigh=1024M
MemoryMax=1536M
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
        proc = subprocess.run(
            ["sudo", "-n", "tee", str(dst)],
            input=body,
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"failed to install {dst}: {proc.stderr or proc.stdout}")
        chmod = subprocess.run(
            ["sudo", "-n", "chmod", "0644", str(dst)],
            capture_output=True,
            text=True,
            check=False,
        )
        if chmod.returncode != 0:
            raise RuntimeError(f"failed to chmod {dst}: {chmod.stderr or chmod.stdout}")
        installed.append(dst)
    return installed


def main() -> int:
    paths = install_units()
    for p in paths:
        print(f"installed: {p}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
