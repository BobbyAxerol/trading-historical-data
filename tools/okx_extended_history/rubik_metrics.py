"""OKX Rubik contract metrics across 1D (~3-4y), 1H (60d+forward), and 5m (5d rolling+forward).

Covers 12 instruments: 9 USDT-margined SWAPs + 3 Coin-margined active SWAPs (`BTC/ETH/SOL-USD-SWAP`).
IMPORTANT OKX API v5 contract for `/api/v5/rubik/stat/taker-volume-contract`:
    response item = [ts, sellVol, buyVol]  (`sellVol` at index 1, `buyVol` at index 2).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    DAY_MS,
    HOUR_MS,
    RUBIK_ROOT,
    STEP_5M_MS,
    OkxHttpSession,
    check_disk_floor,
    finite_float,
    int_or_none,
    overlap_merge_parquet,
)

# Strictly omits Hive partition keys: period, inst, year.
RUBIK_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("oi_contracts", pa.float64()),
        ("oi_ccy", pa.float64()),
        ("oi_usd", pa.float64()),
        ("top_account_ls_ratio", pa.float64()),
        ("top_position_ls_ratio", pa.float64()),
        ("global_account_ls_ratio", pa.float64()),
        ("taker_sell_vol", pa.float64()),
        ("taker_buy_vol", pa.float64()),
        ("taker_buy_sell_ratio", pa.float64()),
    ]
)

RUBIK_INSTRUMENTS: tuple[str, ...] = (
    "BTC-USDT-SWAP",
    "ETH-USDT-SWAP",
    "SOL-USDT-SWAP",
    "BNB-USDT-SWAP",
    "DOGE-USDT-SWAP",
    "XRP-USDT-SWAP",
    "ADA-USDT-SWAP",
    "AVAX-USDT-SWAP",
    "LINK-USDT-SWAP",
    "BTC-USD-SWAP",
    "ETH-USD-SWAP",
    "SOL-USD-SWAP",
)

PERIOD_MS_MAP: dict[str, int] = {
    "1D": DAY_MS,
    "1H": HOUR_MS,
    "5m": STEP_5M_MS,
}

RUBIK_ENDPOINTS: tuple[tuple[str, str], ...] = (
    ("oi_hist", "/api/v5/rubik/stat/contracts/open-interest-history"),
    ("top_acc", "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader"),
    ("top_pos", "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader"),
    ("glob_acc", "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract"),
    ("taker_vol", "/api/v5/rubik/stat/taker-volume-contract"),
)


def _fetch_rubik_series(
    http: OkxHttpSession,
    *,
    ep: str,
    inst: str,
    period: str,
    max_pages: int,
) -> list[list[Any]]:
    out: dict[int, list[Any]] = {}
    cur_end: str | None = None
    for _ in range(max_pages):
        params: dict[str, Any] = {"instId": inst, "period": period, "limit": "100"}
        if cur_end is not None:
            params["end"] = cur_end
        j = http.get_json(ep, params)
        rows = j.get("data") or []
        if not rows:
            break
        oldest_ms: int | None = None
        new_in_page = 0
        for rec in rows:
            ts = int_or_none(rec[0]) if rec else None
            if ts is None:
                continue
            if ts not in out:
                out[ts] = rec
                new_in_page += 1
            oldest_ms = ts if oldest_ms is None else min(oldest_ms, ts)
        if oldest_ms is None or new_in_page == 0:
            break
        if cur_end is not None and oldest_ms >= int(cur_end):
            break
        cur_end = str(oldest_ms)
    return [out[k] for k in sorted(out)]


def merge_rubik_records(
    series_map: dict[str, list[list[Any]]],
    *,
    period: str,
) -> list[dict[str, Any]]:
    """Outer-join all 5 OKX Rubik series by `timestamp_ms` honoring exact positional semantics."""
    period_ms = PERIOD_MS_MAP[period]
    by_ts: dict[int, dict[str, Any]] = {}

    def _slot(ts: int) -> dict[str, Any]:
        rec = by_ts.get(ts)
        if rec is None:
            rec = {
                "timestamp_ms": ts,
                "known_from_ms": ts + period_ms,
                "oi_contracts": None,
                "oi_ccy": None,
                "oi_usd": None,
                "top_account_ls_ratio": None,
                "top_position_ls_ratio": None,
                "global_account_ls_ratio": None,
                "taker_sell_vol": None,
                "taker_buy_vol": None,
                "taker_buy_sell_ratio": None,
            }
            by_ts[ts] = rec
        return rec

    for r in series_map.get("oi_hist", []):
        ts = int_or_none(r[0]) if len(r) >= 4 else None
        if ts is None:
            continue
        s = _slot(ts)
        s["oi_contracts"] = finite_float(r[1])
        s["oi_ccy"] = finite_float(r[2])
        s["oi_usd"] = finite_float(r[3])

    for name, field in (
        ("top_acc", "top_account_ls_ratio"),
        ("top_pos", "top_position_ls_ratio"),
        ("glob_acc", "global_account_ls_ratio"),
    ):
        for r in series_map.get(name, []):
            ts = int_or_none(r[0]) if len(r) >= 2 else None
            if ts is None:
                continue
            _slot(ts)[field] = finite_float(r[1])

    # OKX docs: taker-volume-contract returns [ts, sellVol, buyVol]
    for r in series_map.get("taker_vol", []):
        ts = int_or_none(r[0]) if len(r) >= 3 else None
        if ts is None:
            continue
        sell_v = finite_float(r[1])
        buy_v = finite_float(r[2])
        s = _slot(ts)
        s["taker_sell_vol"] = sell_v
        s["taker_buy_vol"] = buy_v
        s["taker_buy_sell_ratio"] = (buy_v / sell_v) if (sell_v is not None and sell_v > 0 and buy_v is not None) else None

    return [by_ts[k] for k in sorted(by_ts)]


def sync_rubik_metrics(
    *,
    daily: bool = False,
    instruments: tuple[str, ...] = RUBIK_INSTRUMENTS,
    periods: tuple[str, ...] = ("1D", "1H", "5m"),
    out_root: Path = RUBIK_ROOT,
    http: OkxHttpSession | None = None,
) -> dict[str, Any]:
    check_disk_floor()
    client = http or OkxHttpSession(requests_per_second=2.0)
    # 1,440 hard cap => <=16 pages full; daily grabs 1 page for 1D, 1 page for 1H, 5 pages (~17h..42h) or 15 pages for 5m to never drop a bar
    summary: dict[str, Any] = {"periods": {}, "total_merged_rows": 0}
    for period in periods:
        max_pages = (2 if period == "1D" else (3 if period == "1H" else 16)) if daily else 20
        per_inst: dict[str, int] = {}
        for inst in instruments:
            s_map: dict[str, list[list[Any]]] = {}
            for name, ep in RUBIK_ENDPOINTS:
                s_map[name] = _fetch_rubik_series(client, ep=ep, inst=inst, period=period, max_pages=max_pages)
            merged_rows = merge_rubik_records(s_map, period=period)
            if not merged_rows:
                per_inst[inst] = 0
                continue
            by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for r in merged_rows:
                yr = datetime.fromtimestamp(int(r["timestamp_ms"]) / 1000.0, tz=timezone.utc).year
                by_year[yr].append(r)
            for yr, yr_rows in sorted(by_year.items()):
                dst = out_root / f"period={period}" / f"inst={inst}" / f"year={yr:04d}" / "part-00000.parquet"
                overlap_merge_parquet(
                    dst,
                    yr_rows,
                    RUBIK_SCHEMA,
                    ts_col="timestamp_ms",
                    key_fn=lambda r: int(r["timestamp_ms"]),
                    sort_cols=[("timestamp_ms", "ascending")],
                )
            per_inst[inst] = len(merged_rows)
            summary["total_merged_rows"] += len(merged_rows)
        summary["periods"][period] = per_inst
        print(f"[okx_ext.rubik] period={period} insts={len(per_inst)} rows={sum(per_inst.values()):,}", flush=True)
    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OKX Rubik metrics history sync (1D/1H/5m)")
    p.add_argument("--daily", action="store_true")
    args = p.parse_args(argv)
    print(json.dumps(sync_rubik_metrics(daily=args.daily), indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
