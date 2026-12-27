"""Module 1E (part 2): OKX Spread Book (Nitro) candles (1H + 1m) and 5m L5 book snapshots.

NOTE: Spread prices CAN BE NEGATIVE or ZERO — never filter out <= 0 prices!
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    ARBOPS_META_ROOT,
    DAY_MS,
    SPREAD_BOOK_ROOT,
    OkxHttpSession,
    atomic_write_json,
    bar_ms_for,
    check_floor_safe,
    finite_float,
    group_rows_by_ym,
    int_or_none,
    make_rest_session,
    overlap_merge_parquet,
    utc_ms_now,
)

# Strictly omits Hive keys: kind, bar, sprd, year, month.
SPREAD_CANDLE_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("vol", pa.float64()),
        ("confirm", pa.int8()),
        ("known_from_ms", pa.int64()),
    ]
)

# Strictly omits Hive keys: kind, year, month, day.
SPREAD_BOOK_L5_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("exchange_ts_ms", pa.int64()),
        ("sprd_id", pa.string()),
        ("bid_px_1", pa.float64()),
        ("bid_sz_1", pa.float64()),
        ("bid_px_2", pa.float64()),
        ("bid_sz_2", pa.float64()),
        ("bid_px_3", pa.float64()),
        ("bid_sz_3", pa.float64()),
        ("bid_px_4", pa.float64()),
        ("bid_sz_4", pa.float64()),
        ("bid_px_5", pa.float64()),
        ("bid_sz_5", pa.float64()),
        ("ask_px_1", pa.float64()),
        ("ask_sz_1", pa.float64()),
        ("ask_px_2", pa.float64()),
        ("ask_sz_2", pa.float64()),
        ("ask_px_3", pa.float64()),
        ("ask_sz_3", pa.float64()),
        ("ask_px_4", pa.float64()),
        ("ask_sz_4", pa.float64()),
        ("ask_px_5", pa.float64()),
        ("ask_sz_5", pa.float64()),
        ("bid_depth_5", pa.float64()),
        ("ask_depth_5", pa.float64()),
        ("mid_px", pa.float64()),
        ("spread_abs", pa.float64()),
        ("known_from_ms", pa.int64()),
    ]
)


def fetch_live_spreads(rest: OkxHttpSession, meta_root: Path = ARBOPS_META_ROOT) -> list[dict[str, Any]]:
    payload = rest.get_json("/api/v5/sprd/spreads", params={"state": "live"})
    if str(payload.get("code", "0")) != "0":
        raise RuntimeError(f"OKX sprd/spreads error: {payload}")
    data = payload.get("data") or []
    data.sort(key=lambda x: str(x.get("sprdId", "")))
    atomic_write_json(
        meta_root / "live_spreads.json",
        {"updated_at": datetime.now(timezone.utc).isoformat(), "count": len(data), "spreads": data},
    )
    return data


def parse_spread_candles(items: list[list[Any]], *, bar: str) -> list[dict[str, Any]]:
    """Parse /api/v5/market/sprd-history-candles rows [ts, o, h, l, c, vol, confirm].

    Allows negative and zero prices (calendar/perp spreads legitimately cross zero).
    """
    b_ms = bar_ms_for(bar)
    out: list[dict[str, Any]] = []
    for row in items:
        if len(row) < 7:
            continue
        cf = int_or_none(row[6])
        if cf != 1:
            continue
        ot = int_or_none(row[0])
        o = finite_float(row[1])
        h = finite_float(row[2])
        lo = finite_float(row[3])
        c = finite_float(row[4])
        v = finite_float(row[5])
        if ot is None or None in (o, h, lo, c):
            continue
        if h < max(o, c) or lo > min(o, c):
            continue
        out.append(
            {
                "open_time_ms": ot,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "vol": max(0.0, v if v is not None else 0.0),
                "confirm": 1,
                "known_from_ms": ot + b_ms,
            }
        )
    return out


def parse_spread_book_l5(sprd_id: str, book: dict[str, Any], snapshot_ts_ms: int) -> dict[str, Any]:
    """Parse /api/v5/sprd/books payload into flat 5-level row (empty sides -> None)."""
    bids = book.get("bids") or []
    asks = book.get("asks") or []
    ex_ts = int_or_none(book.get("ts"))
    row: dict[str, Any] = {
        "snapshot_ts_ms": snapshot_ts_ms,
        "exchange_ts_ms": ex_ts,
        "sprd_id": str(sprd_id),
    }
    b_depth = 0.0
    a_depth = 0.0
    for idx in range(1, 6):
        if idx <= len(bids) and len(bids[idx - 1]) >= 2:
            bp = finite_float(bids[idx - 1][0])
            bs = finite_float(bids[idx - 1][1])
            bs_clean = max(0.0, bs) if bs is not None else None
            row[f"bid_px_{idx}"] = bp
            row[f"bid_sz_{idx}"] = bs_clean
            if bs_clean is not None:
                b_depth += bs_clean
        else:
            row[f"bid_px_{idx}"] = None
            row[f"bid_sz_{idx}"] = None
        if idx <= len(asks) and len(asks[idx - 1]) >= 2:
            ap = finite_float(asks[idx - 1][0])
            asz = finite_float(asks[idx - 1][1])
            as_clean = max(0.0, asz) if asz is not None else None
            row[f"ask_px_{idx}"] = ap
            row[f"ask_sz_{idx}"] = as_clean
            if as_clean is not None:
                a_depth += as_clean
        else:
            row[f"ask_px_{idx}"] = None
            row[f"ask_sz_{idx}"] = None

    b1 = row["bid_px_1"]
    a1 = row["ask_px_1"]
    row["bid_depth_5"] = b_depth
    row["ask_depth_5"] = a_depth
    row["mid_px"] = (b1 + a1) / 2.0 if (b1 is not None and a1 is not None) else None
    row["spread_abs"] = (a1 - b1) if (b1 is not None and a1 is not None) else None
    row["known_from_ms"] = max(snapshot_ts_ms, ex_ts or snapshot_ts_ms)
    return row


def _fetch_spread_candles(rest: OkxHttpSession, sprd_id: str, bar: str, *, min_start_ms: int | None = None, max_pages: int = 80) -> list[dict[str, Any]]:
    cursor: int | None = None
    seen: dict[int, dict[str, Any]] = {}
    for _ in range(max_pages):
        params: dict[str, str] = {"sprdId": sprd_id, "bar": bar, "limit": "100"}
        if cursor is not None:
            params["after"] = str(cursor)
        payload = rest.get_json("/api/v5/market/sprd-history-candles", params=params)
        if str(payload.get("code", "0")) != "0":
            break
        raw = payload.get("data") or []
        if not raw:
            break
        oldest: int | None = None
        for r in raw:
            ts = int_or_none(r[0]) if r else None
            if ts is not None:
                oldest = ts if oldest is None else min(oldest, ts)
        for item in parse_spread_candles(raw, bar=bar):
            ot = item["open_time_ms"]
            if min_start_ms is not None and ot < min_start_ms:
                continue
            seen[ot] = item
        if oldest is None or (cursor is not None and oldest >= cursor):
            break
        if min_start_ms is not None and oldest < min_start_ms:
            break
        cursor = oldest
    return sorted(seen.values(), key=lambda x: x["open_time_ms"])


def sync_spread_candles(
    *,
    daily: bool = False,
    root: Path = SPREAD_BOOK_ROOT,
    meta_root: Path = ARBOPS_META_ROOT,
    rest_rps: float = 2.5,
) -> dict[str, Any]:
    rest = make_rest_session(rest_rps)
    spreads = fetch_live_spreads(rest, meta_root)
    now_ms = utc_ms_now()
    rows_1h = 0
    rows_1m = 0
    for sp in spreads:
        sid = str(sp.get("sprdId") or "").strip()
        if not sid:
            continue
        start_1h = (now_ms - 5 * DAY_MS) if daily else None
        c1h = _fetch_spread_candles(rest, sid, "1H", min_start_ms=start_1h, max_pages=120)
        for ym, grp in group_rows_by_ym(c1h, "open_time_ms").items():
            check_floor_safe()
            yr, mo = ym.split("-")
            dst = root / "kind=candles" / "bar=1H" / f"sprd={sid}" / f"year={yr}" / f"month={mo}" / "part-000.parquet"
            overlap_merge_parquet(
                dst,
                grp,
                SPREAD_CANDLE_SCHEMA,
                ts_col="open_time_ms",
                key_fn=lambda r: int(r["open_time_ms"]),
                sort_cols=[("open_time_ms", "ascending")],
            )
        rows_1h += len(c1h)

        start_1m = now_ms - (3 * DAY_MS if daily else 30 * DAY_MS)
        c1m = _fetch_spread_candles(rest, sid, "1m", min_start_ms=start_1m, max_pages=50 if daily else 450)
        for ym, grp in group_rows_by_ym(c1m, "open_time_ms").items():
            check_floor_safe()
            yr, mo = ym.split("-")
            dst = root / "kind=candles" / "bar=1m" / f"sprd={sid}" / f"year={yr}" / f"month={mo}" / "part-000.parquet"
            overlap_merge_parquet(
                dst,
                grp,
                SPREAD_CANDLE_SCHEMA,
                ts_col="open_time_ms",
                key_fn=lambda r: int(r["open_time_ms"]),
                sort_cols=[("open_time_ms", "ascending")],
            )
        rows_1m += len(c1m)

    print(f"[arbops.spread] candles: spreads={len(spreads)} rows_1h={rows_1h:,} rows_1m={rows_1m:,}", flush=True)
    return {"spreads_count": len(spreads), "rows_1h": rows_1h, "rows_1m": rows_1m, "rest_requests": rest.request_count}


def snapshot_spread_book_l5(
    *,
    root: Path = SPREAD_BOOK_ROOT,
    meta_root: Path = ARBOPS_META_ROOT,
    rest_rps: float = 4.0,
) -> dict[str, Any]:
    rest = make_rest_session(rest_rps)
    spreads = fetch_live_spreads(rest, meta_root)
    snap_ts = utc_ms_now()
    dt = datetime.fromtimestamp(snap_ts / 1000.0, tz=timezone.utc)
    rows: list[dict[str, Any]] = []
    for sp in spreads:
        sid = str(sp.get("sprdId") or "").strip()
        if not sid:
            continue
        payload = rest.get_json("/api/v5/sprd/books", params={"sprdId": sid, "sz": "5"})
        if str(payload.get("code", "0")) != "0":
            continue
        data = payload.get("data") or []
        if not data:
            continue
        rows.append(parse_spread_book_l5(sid, data[0], snap_ts))

    total = 0
    if rows:
        check_floor_safe()
        dst = root / "kind=book_l5" / f"year={dt.strftime('%Y')}" / f"month={dt.strftime('%m')}" / f"day={dt.strftime('%d')}" / "part-000.parquet"
        total = overlap_merge_parquet(
            dst,
            rows,
            SPREAD_BOOK_L5_SCHEMA,
            ts_col="snapshot_ts_ms",
            key_fn=lambda r: (str(r["sprd_id"]), int(r["snapshot_ts_ms"])),
            sort_cols=[("snapshot_ts_ms", "ascending"), ("sprd_id", "ascending")],
        )
    print(f"[arbops.spread_l5] {dt.strftime('%Y-%m-%dT%H:%M:%SZ')}: captured={len(rows)}/{len(spreads)} day_total={total}", flush=True)
    return {"captured": len(rows), "spreads_count": len(spreads), "day_total": total, "rest_requests": rest.request_count}
