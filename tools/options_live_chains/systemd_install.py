"""Install systemd units for OKX/Bybit live 5m option chains and macro/onchain daily sync."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SYSTEMD_DIR = Path("/etc/systemd/system")

UNITS: dict[str, str] = {
    "primus-hmd-options-live-chains-5m.service": """[Unit]
Description=Primus HMD OKX & Bybit Live Option Chain Snapshot (5m)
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.options_live_chains.chain_5m
CPUQuota=100%
MemoryHigh=768M
MemoryMax=1024M
MemorySwapMax=0
TimeoutStartSec=180
Nice=10
""",
    "primus-hmd-options-live-chains-5m.timer": """[Unit]
Description=Run Primus HMD OKX & Bybit Option Chain Snapshot every 5 minutes (offset +1m)

[Timer]
OnCalendar=*-*-* *:01/5:00
AccuracySec=5s
Persistent=false
Unit=primus-hmd-options-live-chains-5m.service

[Install]
WantedBy=timers.target
""",
    "primus-hmd-macro-onchain-daily.service": """[Unit]
Description=Primus HMD Macro/Cross-Asset & On-Chain Daily Sync + Audit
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
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.macro_onchain_live.sync --all --audit
ExecStart=/home/bobby/pool_alpha/.venv/bin/python -m tools.options_live_chains.audit
CPUQuota=100%
MemoryHigh=768M
MemoryMax=1024M
MemorySwapMax=0
TimeoutStartSec=1200
Nice=10
""",
    "primus-hmd-macro-onchain-daily.timer": """[Unit]
Description=Run Primus HMD Macro/On-Chain Daily Sync at 01:45 UTC

[Timer]
OnCalendar=*-*-* 01:45:00
RandomizedDelaySec=120
Persistent=true
Unit=primus-hmd-macro-onchain-daily.service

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
