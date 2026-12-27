"""Unified CLI entrypoint for Binance Vision HMD Phase 2 & daily incremental sync + audit."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .audit import audit_binance_vision
from .basis_1m import sync_all_um_basis
from .coinm import sync_all_coinm
from .common import CORE9_UM
from .funding import sync_all_funding
from .metrics_5m import sync_all_um_metrics
from .orderflow_1m import sync_symbol_orderflow
from .universe import select_top30_um


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Binance Vision HMD bulk & daily sync")
    parser.add_argument("--phase2", action="store_true", help="Run metrics Top-30 + basis Top-20 + funding + COIN-M")
    parser.add_argument("--daily", action="store_true", help="Run daily T-1 incremental update across all lanes")
    parser.add_argument("--metrics", action="store_true")
    parser.add_argument("--basis", action="store_true")
    parser.add_argument("--funding", action="store_true")
    parser.add_argument("--coinm", action="store_true")
    parser.add_argument("--audit", action="store_true")
    args = parser.parse_args(argv)

    if not any((args.phase2, args.daily, args.metrics, args.basis, args.funding, args.coinm, args.audit)):
        parser.error("Specify a lane flag (--phase2, --daily, --metrics, --basis, --funding, --coinm, --audit)")

    uni = select_top30_um(force_refresh=args.phase2)
    top30 = uni["top30_um"]
    top20 = uni["top20_um"]
    out: dict[str, Any] = {}

    if args.phase2 or args.metrics or args.daily:
        out["metrics"] = sync_all_um_metrics(top30, recent_days_only=7 if args.daily else None)
    if args.phase2 or args.basis or args.daily:
        out["basis"] = sync_all_um_basis(top20, daily_only=args.daily)
    if args.phase2 or args.funding or args.daily:
        out["funding"] = sync_all_funding(bridge_rest=True)
    if args.phase2 or args.coinm or args.daily:
        out["coinm"] = sync_all_coinm(daily_only=args.daily)
    if args.daily:
        out["orderflow_daily"] = [sync_symbol_orderflow(s, daily_only=True, recent_days=5) for s in CORE9_UM]

    rc = 0
    if args.audit or args.phase2 or args.daily:
        rep = audit_binance_vision()
        out["audit"] = {"status": rep["status"], "violations_count": rep["violations_count"]}
        if rep["status"] != "PASS":
            rc = 1

    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
