"""CLI entrypoint for Hyperliquid, Bybit Perps, and OKX Liquidations sync + audit."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .audit import audit_cross_venue
from .bybit_perps import (
    capture_bybit_tickers_5m,
    select_top20_symbols,
    sync_bybit_funding,
    sync_bybit_klines_and_premium,
    sync_bybit_oi_5m,
)
from .common import VenueHttpSession
from .hyperliquid import capture_hl_5m_snapshot, select_top30_coins, sync_hl_candles, sync_hl_funding
from .liquidations import poll_okx_liquidations


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Cross-venue perps & liquidations HMD sync")
    p.add_argument("--backfill", action="store_true", help="Full initial backfill for HL + Bybit + OKX liqs + 5m snap + audit")
    p.add_argument("--daily", action="store_true", help="Daily incremental sync + audit")
    p.add_argument("--tick-5m", action="store_true", help="Capture live 5m HL/Bybit context + OKX liquidations")
    p.add_argument("--audit", action="store_true")
    p.add_argument("--bybit-oi-days", type=int, default=90)
    args = p.parse_args(argv)

    if not any((args.backfill, args.daily, args.tick_5m, args.audit)):
        p.error("Specify --backfill, --daily, --tick-5m, or --audit")

    out: dict[str, Any] = {}
    if args.tick_5m:
        hl_http = VenueHttpSession(requests_per_second=3.0)
        by_http = VenueHttpSession(requests_per_second=5.0)
        okx_http = VenueHttpSession(requests_per_second=3.0)
        out["hl_5m"] = capture_hl_5m_snapshot(hl_http)
        out["bybit_5m"] = capture_bybit_tickers_5m(by_http)
        out["okx_liq"] = poll_okx_liquidations(okx_http, max_pages=1)

    if args.backfill or args.daily:
        # Hyperliquid fundingHistory costs ~45 weight/call against a 1,200/min bucket (~0.45 req/s max).
        hl_http = VenueHttpSession(requests_per_second=0.45 if args.backfill else 0.8, max_retries=10)
        by_http = VenueHttpSession(requests_per_second=5.0, max_retries=8)
        okx_http = VenueHttpSession(requests_per_second=2.5, max_retries=6)
        coins = select_top30_coins(hl_http, force_refresh=args.backfill)
        syms = select_top20_symbols(by_http, force_refresh=args.backfill)
        print(f"[cross_venue] HL coins={len(coins)} Bybit syms={len(syms)}", flush=True)
        # Run fast lanes first so live 5m/Bybit/OKX liquidations & HL candles land immediately.
        if args.backfill:
            out["hl_5m"] = capture_hl_5m_snapshot(hl_http)
            out["bybit_5m"] = capture_bybit_tickers_5m(by_http)
            out["okx_liq"] = poll_okx_liquidations(okx_http, max_pages=5)
        out["bybit_funding"] = sync_bybit_funding(by_http, syms, daily_only=args.daily)
        print(f"[cross_venue] Bybit funding done: {out['bybit_funding']}", flush=True)
        out["bybit_klines_prem"] = sync_bybit_klines_and_premium(by_http, syms, daily_only=args.daily)
        print(f"[cross_venue] Bybit klines/prem done: {out['bybit_klines_prem']}", flush=True)
        out["bybit_oi_5m"] = sync_bybit_oi_5m(by_http, syms, lookback_days=5 if args.daily else args.bybit_oi_days)
        print(f"[cross_venue] Bybit OI done: {out['bybit_oi_5m']}", flush=True)
        out["hl_candles"] = sync_hl_candles(hl_http, coins, daily_only=args.daily)
        print(f"[cross_venue] HL candles done: {out['hl_candles']}", flush=True)
        out["hl_funding"] = sync_hl_funding(hl_http, coins)
        print(f"[cross_venue] HL funding done: {out['hl_funding']}", flush=True)

    rc = 0
    if args.audit or args.backfill or args.daily:
        rep = audit_cross_venue()
        out["audit"] = {"status": rep["status"], "violations_count": rep["violations_count"]}
        if rep["status"] != "PASS":
            rc = 1

    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
