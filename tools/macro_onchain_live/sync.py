"""CLI entrypoint for Phase 1 macro/cross-asset & on-chain HMD sync + fail-closed audit."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .audit import audit_macro_onchain
from .cross_asset import sync_all_cross_asset
from .onchain import sync_all_onchain


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync free public macro/cross-asset and on-chain HMD datasets")
    parser.add_argument("--all", action="store_true", help="Run cross-asset + on-chain sync")
    parser.add_argument("--cross-asset", action="store_true", help="Sync CBOE vol/VX futures + Yahoo cross-asset")
    parser.add_argument("--onchain", action="store_true", help="Sync DefiLlama + CoinMetrics + BTC/ETH network")
    parser.add_argument("--audit", action="store_true", help="Run fail-closed audit after sync")
    args = parser.parse_args(argv)

    if not (args.all or args.cross_asset or args.onchain or args.audit):
        parser.error("Specify at least one of --all, --cross-asset, --onchain, --audit")

    out: dict[str, Any] = {}
    if args.all or args.cross_asset:
        print("[macro_onchain] syncing cross-asset (CBOE + VX futures + Yahoo)...", flush=True)
        out["cross_asset"] = sync_all_cross_asset()
    if args.all or args.onchain:
        print("[macro_onchain] syncing on-chain (DefiLlama + CoinMetrics + BTC/ETH network)...", flush=True)
        out["onchain"] = sync_all_onchain()
    rc = 0
    if args.audit:
        print("[macro_onchain] running fail-closed audit...", flush=True)
        rep = audit_macro_onchain()
        out["audit"] = {"status": rep["status"], "violations_count": rep["violations_count"]}
        if rep["status"] != "PASS":
            rc = 1

    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
