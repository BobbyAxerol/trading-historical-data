"""Unified orchestrator CLI for Deribit Cấp 1 free public upgrades (1-4)."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from tools.deribit_options_live.common import (
    DeribitPublicSession,
    PHYSICAL_STORAGE,
    STATE_ROOT,
    atomic_write_json,
)
from tools.deribit_options_live.market_context import (
    sync_dated_futures_1h,
    sync_delivery_prices,
    sync_dvol_1h,
    sync_hv_1h,
    sync_perp_funding_1h,
    sync_perp_ohlcv_5m,
)
from tools.deribit_options_live.surface_greeks import (
    available_snapshot_years,
    build_greeks_and_surface_for_year,
)
from tools.okx_f5_backfill.state import exclusive_lock

LOGGER = logging.getLogger("deribit_options_live.enrich_sync")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Deribit options Cấp 1 free public upgrades (1-4)")
    parser.add_argument("--currencies", default="BTC,ETH", help="Comma-separated currencies (default: BTC,ETH)")
    parser.add_argument("--daily", action="store_true", help="Incremental tail sync + current year surface rebuild")
    parser.add_argument("--skip-existing-years", action="store_true", help="Skip years where both greeks_5m and iv_surface_5m already exist")
    parser.add_argument("--only", choices=("all", "market", "surface"), default="all", help="Subset to execute")
    parser.add_argument("--rps", type=float, default=8.0, help="Max requests per second (default: 8.0)")
    parser.add_argument("--storage", default=str(PHYSICAL_STORAGE), help="Physical storage root")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    args = _parse_args(argv)
    storage = Path(args.storage)
    currencies = [c.strip().upper() for c in args.currencies.split(",") if c.strip()]
    now_utc = datetime.now(timezone.utc)
    daily = bool(args.daily)
    only = str(args.only)

    STATE_ROOT.mkdir(parents=True, exist_ok=True)
    lock_path = STATE_ROOT / "enrich_sync.lock"
    session = DeribitPublicSession(requests_per_second=float(args.rps))

    report: dict[str, Any] = {
        "updated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "daily": daily,
        "only": only,
        "currencies": {},
    }

    with exclusive_lock(lock_path, blocking=True):
        for ccy in currencies:
            ccy_res: dict[str, Any] = {}
            if only in ("all", "market"):
                ccy_res["dvol_1h"] = sync_dvol_1h(storage, ccy, session)
                ccy_res["hv_1h"] = sync_hv_1h(storage, ccy, session)
                ccy_res["delivery_prices"] = sync_delivery_prices(storage, ccy, session, incremental=daily)
                ccy_res["perp_funding_1h"] = sync_perp_funding_1h(storage, ccy, session)
                ccy_res["perp_ohlcv_5m"] = sync_perp_ohlcv_5m(storage, ccy, session)
                ccy_res["futures_ohlcv_1h"] = sync_dated_futures_1h(storage, ccy, session, daily_only=daily)

            if only in ("all", "surface"):
                all_years = available_snapshot_years(storage, ccy)
                if daily:
                    target_years = {now_utc.year}
                    if now_utc.month == 1 and now_utc.day <= 2:
                        target_years.add(now_utc.year - 1)
                    years = [y for y in all_years if y in target_years]
                elif args.skip_existing_years:
                    years = []
                    for y in all_years:
                        gp = storage / "options" / "deribit" / "greeks_5m" / "version=v1" / f"currency={ccy}" / f"year={y:04d}" / "part-00000.parquet"
                        sp = storage / "options" / "deribit" / "iv_surface_5m" / "version=v1" / f"currency={ccy}" / f"year={y:04d}" / "part-00000.parquet"
                        if not (gp.is_file() and sp.is_file()):
                            years.append(y)
                else:
                    years = all_years
                year_results = [build_greeks_and_surface_for_year(storage, ccy, yr) for yr in years]
                ccy_res["surface_and_greeks"] = {
                    "years_built": [r["year"] for r in year_results],
                    "greeks_rows": sum(r["greeks_rows"] for r in year_results),
                    "greeks_non_null": sum(r.get("greeks_non_null", 0) for r in year_results),
                    "dated_future_matches": sum(r.get("dated_future_matches", 0) for r in year_results),
                    "greeks_bytes": sum(r.get("greeks_bytes", 0) for r in year_results),
                    "surface_rows": sum(r["surface_rows"] for r in year_results),
                    "surface_bytes": sum(r.get("surface_bytes", 0) for r in year_results),
                    "per_year": year_results,
                }
            report["currencies"][ccy] = ccy_res

        report["total_http_requests"] = session.request_count
        status_path = storage / "options" / "deribit" / "_metadata" / "deribit_options_enrichment_status.json"
        atomic_write_json(status_path, report, acl_stop_at=storage)

    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

