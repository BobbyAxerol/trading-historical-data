"""Bybit V5 linear USDT perpetuals collector (funding, OI 5m, 1h klines/premium, live 5m tickers)."""

from __future__ import annotations

import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    BYBIT_ROOT,
    CORE9_COINS,
    DAY_MS,
    HOUR_MS,
    STEP_5M_MS,
    CheckpointDB,
    VenueHttpSession,
    atomic_write_json,
    atomic_write_parquet,
    check_disk_floor,
    finite_float,
    int_or_none,
    pos_float,
)

BYBIT_BASE = "https://api.bybit.com/v5/market"
BYBIT_LIST_FLOOR_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)

FUNDING_SCHEMA = pa.schema(
    [
        ("funding_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("funding_rate", pa.float64()),
    ]
)

OI_5M_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open_interest", pa.float64()),
    ]
)

KLINE_1H_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("turnover", pa.float64()),
    ]
)

PREMIUM_1H_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
    ]
)

TICKERS_5M_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("symbol", pa.string()),
        ("last_price", pa.float64()),
        ("mark_price", pa.float64()),
        ("index_price", pa.float64()),
        ("open_interest", pa.float64()),
        ("open_interest_value", pa.float64()),
        ("funding_rate", pa.float64()),
        ("next_funding_time_ms", pa.int64()),
        ("volume_24h", pa.float64()),
        ("turnover_24h", pa.float64()),
        ("bid1_price", pa.float64()),
        ("ask1_price", pa.float64()),
    ]
)


def select_top20_symbols(http: VenueHttpSession, *, force_refresh: bool = False, out_root: Path = BYBIT_ROOT) -> list[str]:
    uni_path = out_root / "_metadata/universe.json"
    if uni_path.exists() and not force_refresh:
        return list(json.loads(uni_path.read_text(encoding="utf-8"))["top20_symbols"])

    resp = http.get_json(f"{BYBIT_BASE}/tickers", {"category": "linear"})
    items = (resp.get("result") or {}).get("list") or []
    usdt = [x for x in items if str(x.get("symbol") or "").endswith("USDT")]
    usdt_set = {str(x["symbol"]) for x in usdt}
    ranked = sorted(((finite_float(x.get("turnover24h")) or 0.0, str(x["symbol"])) for x in usdt), key=lambda z: (-z[0], z[1]))

    selected = [f"{c}USDT" for c in CORE9_COINS if f"{c}USDT" in usdt_set]
    for _, sym in ranked:
        if sym not in selected:
            selected.append(sym)
        if len(selected) >= 30:
            break

    atomic_write_json(
        uni_path,
        {
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "selection_basis": "CORE9_PINNED_PLUS_TURNOVER_24H",
            "top20_symbols": selected[:20],
            "top30_symbols": selected,
        },
    )
    return selected[:20]


def _merge_write_ts(dst: Path, rows: list[dict[str, Any]], schema: pa.Schema, key_col: str) -> int:
    merged: dict[int, dict[str, Any]] = {}
    if dst.exists():
        with pq.ParquetFile(dst) as pf:
            for r in pf.read().to_pylist():
                merged[int(r[key_col])] = r
    for r in rows:
        merged[int(r[key_col])] = r
    ordered = [merged[k] for k in sorted(merged)]
    atomic_write_parquet(pa.Table.from_pylist(ordered, schema=schema), dst)
    return len(ordered)


def _flush_by_year(out_root: Path, subdir: str, sym: str, by_yr: dict[int, list[dict[str, Any]]], schema: pa.Schema, key_col: str) -> None:
    for yr, rows in sorted(by_yr.items()):
        if rows:
            dst = out_root / subdir / f"inst={sym}" / f"year={yr:04d}" / "part-00000.parquet"
            _merge_write_ts(dst, rows, schema, key_col)


def sync_bybit_funding(http: VenueHttpSession, symbols: list[str], *, out_root: Path = BYBIT_ROOT, daily_only: bool = False) -> dict[str, Any]:
    now_ms = int(time.time() * 1000)
    stop_ms = (now_ms - 5 * DAY_MS) if daily_only else BYBIT_LIST_FLOOR_MS
    total = 0
    for sym in symbols:
        end_ms = now_ms
        by_yr: dict[int, list[dict[str, Any]]] = defaultdict(list)
        cnt = 0
        while end_ms > stop_ms:
            resp = http.get_json(f"{BYBIT_BASE}/funding/history", {"category": "linear", "symbol": sym, "limit": 200, "endTime": end_ms})
            rows = (resp.get("result") or {}).get("list") or []
            if not rows:
                break
            oldest = end_ms
            for it in rows:
                t = int_or_none(it.get("fundingRateTimestamp"))
                rate = finite_float(it.get("fundingRate"))
                if t is None or rate is None:
                    continue
                if t < stop_ms:
                    oldest = min(oldest, t)
                    continue
                yr = datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).year
                by_yr[yr].append({"funding_time_ms": t, "known_from_ms": t, "funding_rate": rate})
                oldest = min(oldest, t)
                cnt += 1
            if len(rows) < 200 or oldest >= end_ms:
                break
            end_ms = oldest - 1
        _flush_by_year(out_root, "funding", sym, by_yr, FUNDING_SCHEMA, "funding_time_ms")
        total += cnt
    return {"symbols": len(symbols), "rows": total}


def sync_bybit_klines_and_premium(http: VenueHttpSession, symbols: list[str], *, out_root: Path = BYBIT_ROOT, daily_only: bool = False) -> dict[str, Any]:
    now_ms = int(time.time() * 1000)
    stop_ms = (now_ms - 5 * DAY_MS) if daily_only else BYBIT_LIST_FLOOR_MS
    k_total = 0
    p_total = 0
    for sym in symbols:
        # 1h klines
        end_ms = now_ms
        k_yr: dict[int, list[dict[str, Any]]] = defaultdict(list)
        while end_ms > stop_ms:
            resp = http.get_json(f"{BYBIT_BASE}/kline", {"category": "linear", "symbol": sym, "interval": "60", "limit": 1000, "end": end_ms})
            rows = (resp.get("result") or {}).get("list") or []
            if not rows:
                break
            oldest = end_ms
            for r in rows:
                t = int_or_none(r[0])
                o, h, l, cl = pos_float(r[1]), pos_float(r[2]), pos_float(r[3]), pos_float(r[4])
                if t is None or None in (o, h, l, cl):
                    continue
                oldest = min(oldest, t)
                if t < stop_ms or t + HOUR_MS > now_ms:
                    continue
                yr = datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).year
                k_yr[yr].append(
                    {
                        "open_time_ms": t,
                        "known_from_ms": t + HOUR_MS,
                        "open": o,
                        "high": h,
                        "low": l,
                        "close": cl,
                        "volume": finite_float(r[5]) or 0.0,
                        "turnover": finite_float(r[6]) or 0.0,
                    }
                )
                k_total += 1
            if len(rows) < 1000 or oldest >= end_ms:
                break
            end_ms = oldest - 1
        _flush_by_year(out_root, "klines_1h", sym, k_yr, KLINE_1H_SCHEMA, "open_time_ms")

        # 1h premium index
        end_ms = now_ms
        p_yr: dict[int, list[dict[str, Any]]] = defaultdict(list)
        while end_ms > stop_ms:
            resp = http.get_json(f"{BYBIT_BASE}/premium-index-price-kline", {"category": "linear", "symbol": sym, "interval": "60", "limit": 1000, "end": end_ms})
            rows = (resp.get("result") or {}).get("list") or []
            if not rows:
                break
            oldest = end_ms
            for r in rows:
                t = int_or_none(r[0])
                o, h, l, cl = finite_float(r[1]), finite_float(r[2]), finite_float(r[3]), finite_float(r[4])
                if t is None or None in (o, h, l, cl):
                    continue
                oldest = min(oldest, t)
                if t < stop_ms or t + HOUR_MS > now_ms:
                    continue
                yr = datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).year
                p_yr[yr].append({"open_time_ms": t, "known_from_ms": t + HOUR_MS, "open": o, "high": h, "low": l, "close": cl})
                p_total += 1
            if len(rows) < 1000 or oldest >= end_ms:
                break
            end_ms = oldest - 1
        _flush_by_year(out_root, "premium_index_1h", sym, p_yr, PREMIUM_1H_SCHEMA, "open_time_ms")
    return {"symbols": len(symbols), "klines_1h_rows": k_total, "premium_1h_rows": p_total}


def sync_bybit_oi_5m(
    http: VenueHttpSession,
    symbols: list[str],
    *,
    out_root: Path = BYBIT_ROOT,
    lookback_days: int = 90,
    checkpoint: CheckpointDB | None = None,
) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    now_ms = int(time.time() * 1000)
    floor_ms = now_ms - int(lookback_days) * DAY_MS
    total = 0
    for sym in symbols:
        wm = ckpt.get_watermark("bybit_oi_5m", sym)
        stop_ms = max(floor_ms, wm - 2 * DAY_MS) if wm is not None else floor_ms
        cursor: str | None = None
        by_yr: dict[int, list[dict[str, Any]]] = defaultdict(list)
        max_ts = wm or 0
        cnt = 0
        while True:
            params: dict[str, Any] = {"category": "linear", "symbol": sym, "intervalTime": "5min", "limit": 200}
            if cursor:
                params["cursor"] = cursor
            resp = http.get_json(f"{BYBIT_BASE}/open-interest", params)
            res = resp.get("result") or {}
            rows = res.get("list") or []
            if not rows:
                break
            oldest = now_ms
            for it in rows:
                t = int_or_none(it.get("timestamp"))
                oi = finite_float(it.get("openInterest"))
                if t is None or oi is None or oi < 0:
                    continue
                oldest = min(oldest, t)
                max_ts = max(max_ts, t)
                if t < stop_ms:
                    continue
                yr = datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).year
                by_yr[yr].append({"timestamp_ms": t, "known_from_ms": t, "open_interest": oi})
                cnt += 1
            nxt = res.get("nextPageCursor")
            if not nxt or nxt == cursor or oldest <= stop_ms:
                break
            cursor = str(nxt)
        _flush_by_year(out_root, "open_interest_5m", sym, by_yr, OI_5M_SCHEMA, "timestamp_ms")
        if max_ts > 0:
            ckpt.set_watermark("bybit_oi_5m", sym, max_ts, rows=cnt)
        total += cnt
    return {"symbols": len(symbols), "oi_5m_rows": total, "lookback_days": lookback_days}


def capture_bybit_tickers_5m(http: VenueHttpSession, *, out_root: Path = BYBIT_ROOT) -> dict[str, Any]:
    check_disk_floor()
    now_ms = int(time.time() * 1000)
    snap_ms = (now_ms // STEP_5M_MS) * STEP_5M_MS
    day_str = datetime.fromtimestamp(snap_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")

    resp = http.get_json(f"{BYBIT_BASE}/tickers", {"category": "linear"})
    items = (resp.get("result") or {}).get("list") or []
    new_rows = []
    for x in items:
        sym = str(x.get("symbol") or "")
        if not sym:
            continue
        new_rows.append(
            {
                "snapshot_ts_ms": snap_ms,
                "captured_ts_ms": now_ms,
                "symbol": sym,
                "last_price": pos_float(x.get("lastPrice")),
                "mark_price": pos_float(x.get("markPrice")),
                "index_price": pos_float(x.get("indexPrice")),
                "open_interest": finite_float(x.get("openInterest")),
                "open_interest_value": finite_float(x.get("openInterestValue")),
                "funding_rate": finite_float(x.get("fundingRate")),
                "next_funding_time_ms": int_or_none(x.get("nextFundingTime")),
                "volume_24h": finite_float(x.get("volume24h")),
                "turnover_24h": finite_float(x.get("turnover24h")),
                "bid1_price": pos_float(x.get("bid1Price")),
                "ask1_price": pos_float(x.get("ask1Price")),
            }
        )
    dst = out_root / "tickers_5m" / f"date={day_str}" / "part-00000.parquet"
    merged: dict[tuple[int, str], dict[str, Any]] = {}
    if dst.exists():
        with pq.ParquetFile(dst) as pf:
            for r in pf.read().to_pylist():
                merged[(int(r["snapshot_ts_ms"]), str(r["symbol"]))] = r
    for r in new_rows:
        merged[(int(r["snapshot_ts_ms"]), str(r["symbol"]))] = r
    ordered = [merged[k] for k in sorted(merged)]
    atomic_write_parquet(pa.Table.from_pylist(ordered, schema=TICKERS_5M_SCHEMA), dst)
    return {"snapshot_ts_ms": snap_ms, "captured": len(new_rows), "day_total": len(ordered)}
