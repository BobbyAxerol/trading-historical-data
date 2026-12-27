"""Orchestrator CLI for OKX Extended History (delivery 1m, rubik metrics, borrow rates 1h)."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .audit import audit_okx_extended
from .borrow_rates import sync_borrow_rates
from .delivery_1m import sync_delivery_1m
from .rubik_metrics import sync_rubik_metrics


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OKX Extended History sync & audit")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--backfill", action="store_true")
    mode.add_argument("--daily", action="store_true")
    mode.add_argument("--audit-only", action="store_true")
    p.add_argument("--only", choices=("delivery", "rubik", "borrow"), default=None)
    p.add_argument("--audit", action="store_true")
    args = p.parse_args(argv)

    out: dict[str, Any] = {}
    if not args.audit_only:
        is_daily = bool(args.daily)
        if args.only in (None, "borrow"):
            out["borrow"] = sync_borrow_rates(daily=is_daily)
        if args.only in (None, "rubik"):
            out["rubik"] = sync_rubik_metrics(daily=is_daily)
        if args.only in (None, "delivery"):
            out["delivery"] = sync_delivery_1m(daily=is_daily)

    if args.audit or args.audit_only:
        rep = audit_okx_extended()
        out["audit"] = {"status": rep["status"], "violations_count": rep["violations_count"]}
        if rep["status"] != "PASS":
            print(json.dumps(out, indent=2, sort_keys=True), flush=True)
            return 1

    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
