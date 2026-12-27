"""Orchestrator CLI for OKX Arbops Extended (Modules 1A -> 1E)."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .audit import audit_okx_arbops
from .funding_full import sync_funding_full
from .mark_index_1m import sync_mark_index
from .ohlcv_1m import sync_ohlcv
from .option_trades import sync_option_trades
from .pit_metadata import sync_pit_metadata
from .spread_book import snapshot_spread_book_l5, sync_spread_candles
from .staking_apy import sync_staking_apy

ALL_LANES = ("ohlcv", "funding", "staking", "mark_index", "pit", "options", "spread")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OKX Arbops Extended sync & audit")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--backfill", action="store_true")
    mode.add_argument("--daily", action="store_true")
    mode.add_argument("--spread-l5", action="store_true")
    mode.add_argument("--audit-only", action="store_true")
    p.add_argument("--lanes", default=",".join(ALL_LANES), help="Comma-separated subset of lanes")
    p.add_argument("--skip-slow-rest-1m", action="store_true")
    p.add_argument("--rest-1m-only", action="store_true")
    p.add_argument("--rest-rps", type=float, default=2.5)
    p.add_argument("--mark-index-kind", choices=("both", "mark", "index"), default="both")
    p.add_argument("--audit", action="store_true")
    args = p.parse_args(argv)

    if args.spread_l5:
        res = snapshot_spread_book_l5()
        print(json.dumps(res, indent=2, sort_keys=True), flush=True)
        return 0

    lanes = {x.strip().lower() for x in args.lanes.split(",") if x.strip()}
    unknown = lanes - set(ALL_LANES)
    if unknown:
        raise ValueError(f"unknown lanes: {sorted(unknown)}")

    mi_kinds = ("mark", "index") if args.mark_index_kind == "both" else (args.mark_index_kind,)
    out: dict[str, Any] = {}
    if not args.audit_only:
        is_daily = bool(args.daily)
        # Phase 1: Fast snapshots, CDN bulk archives, spread candles + initial L5, mark/index 1H
        if not args.rest_1m_only:
            if "pit" in lanes:
                out["pit"] = sync_pit_metadata(rest_rps=args.rest_rps)
            if "staking" in lanes:
                out["staking"] = sync_staking_apy(rest_rps=min(args.rest_rps, 2.5))
            if "funding" in lanes:
                out["funding"] = sync_funding_full(daily=is_daily, rest_rps=args.rest_rps)
            if "options" in lanes:
                out["options"] = sync_option_trades(daily=is_daily)
            if "ohlcv" in lanes:
                out["ohlcv_fast"] = sync_ohlcv(daily=is_daily, fast_only=not is_daily, rest_rps=args.rest_rps)
            if "spread" in lanes:
                out["spread_candles"] = sync_spread_candles(daily=is_daily, rest_rps=args.rest_rps)
                out["spread_l5"] = snapshot_spread_book_l5()
            if "mark_index" in lanes:
                out["mark_index_1h"] = sync_mark_index(daily=is_daily, include_1h=True, include_1m=is_daily, kinds=mi_kinds, rest_rps=args.rest_rps)

        # Phase 2: Resumable REST 1m backfills (unless skipped or daily)
        if not is_daily and (args.rest_1m_only or not args.skip_slow_rest_1m):
            if "ohlcv" in lanes:
                out["ohlcv_rest_1m"] = sync_ohlcv(daily=False, rest_1m_only=True, rest_rps=args.rest_rps)
            if "mark_index" in lanes:
                out["mark_index_1m"] = sync_mark_index(daily=False, include_1h=False, include_1m=True, kinds=mi_kinds, rest_rps=args.rest_rps)

    if args.audit or args.audit_only:
        rep = audit_okx_arbops()
        out["audit"] = {"status": rep["status"], "violations_count": rep["violations_count"]}
        if rep["status"] != "PASS":
            print(json.dumps(out, indent=2, sort_keys=True), flush=True)
            return 1

    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
