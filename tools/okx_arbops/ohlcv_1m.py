"""Module 1A: OKX Spot, COIN-M SWAP, and +5 Alt USDT-SWAP OHLCV (CDN module=2 + REST fallback)."""

from __future__ import annotations

import csv
import io
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    CDN_CANDLES_DAILY,
    CDN_CANDLES_MONTHLY,
    CHECKPOINT_PATH,
    DAY_MS,
    HOUR_MS,
    MIN_MS,
    OHLCV_ROOT,
    OkxHttpSession,
    bar_ms_for,
    check_floor_safe,
    current_ym,
    finite_float,
    group_rows_by_ym,
    init_checkpoint,
    int_or_none,
    is_unit_done,
    iter_month_days_until_yesterday,
    iter_recent_days,
    iter_year_months,
    make_cdn_session,
    make_rest_session,
    mark_unit_done,
    month_bounds_ms,
    overlap_merge_parquet,
    prev_ym,
    utc_ms_now,
)

# Strictly omits Hive keys: market, bar, inst, year, month.
OHLCV_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("vol", pa.float64()),
        ("vol_ccy", pa.float64()),
        ("vol_quote", pa.float64()),
        ("confirm", pa.int8()),
        ("known_from_ms", pa.int64()),
    ]
)

# (market, inst_id, cdn_available, start_ym_1m, start_ym_1h_rest)
OHLCV_SPECS: tuple[tuple[str, str, bool, str, str | None], ...] = (
    # SPOT (4)
    ("SPOT", "USDC-USDT", True, "2020-01", None),
    ("SPOT", "BETH-ETH", False, "2023-01", "2021-01"),
    ("SPOT", "BETH-USDT", False, "2023-01", "2021-01"),
    ("SPOT", "STETH-ETH", False, "2023-01", "2023-01"),
    # COINM_SWAP (3)
    ("COINM_SWAP", "BTC-USD-SWAP", True, "2020-01", None),
    ("COINM_SWAP", "ETH-USD-SWAP", True, "2020-01", None),
    ("COINM_SWAP", "SOL-USD-SWAP", True, "2021-01", None),
    # USDT_SWAP (+5 missing altscalp)
    ("USDT_SWAP", "SUI-USDT-SWAP", True, "2023-01", None),
    ("USDT_SWAP", "APT-USDT-SWAP", True, "2022-01", None),
    ("USDT_SWAP", "NEAR-USDT-SWAP", True, "2020-01", None),
    ("USDT_SWAP", "OP-USDT-SWAP", True, "2022-01", None),
    ("USDT_SWAP", "ARB-USDT-SWAP", True, "2023-01", None),
)


def parse_candle_zip(zbytes: bytes, *, bar: str = "1m") -> list[dict[str, Any]]:
    """Parse OKX module=2 candlestick CSV ZIP (strictly keeps confirm==1 and valid positive OHLC)."""
    b_ms = bar_ms_for(bar)
    out: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        for name in zf.namelist():
            if not name.endswith(".csv"):
                continue
            with zf.open(name) as raw:
                reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8", errors="replace"))
                for rec in reader:
                    cf = int_or_none(rec.get("confirm"))
                    if cf != 1:
                        continue
                    ot = int_or_none(rec.get("open_time"))
                    o = finite_float(rec.get("open"))
                    h = finite_float(rec.get("high"))
                    lo = finite_float(rec.get("low"))
                    c = finite_float(rec.get("close"))
                    v = finite_float(rec.get("vol"))
                    vc = finite_float(rec.get("vol_ccy"))
                    vq = finite_float(rec.get("vol_quote"))
                    if ot is None or None in (o, h, lo, c):
                        continue
                    if o <= 0 or h <= 0 or lo <= 0 or c <= 0 or h < max(o, c) or lo > min(o, c):
                        continue
                    out.append(
                        {
                            "open_time_ms": ot,
                            "open": o,
                            "high": h,
                            "low": lo,
                            "close": c,
                            "vol": max(0.0, v if v is not None else 0.0),
                            "vol_ccy": max(0.0, vc if vc is not None else 0.0),
                            "vol_quote": max(0.0, vq if vq is not None else 0.0),
                            "confirm": 1,
                            "known_from_ms": ot + b_ms,
                        }
                    )
    return out


def parse_rest_candle_rows(items: list[list[Any]], *, bar: str) -> list[dict[str, Any]]:
    b_ms = bar_ms_for(bar)
    out: list[dict[str, Any]] = []
    for row in items:
        if len(row) < 9:
            continue
        cf = int_or_none(row[8])
        if cf != 1:
            continue
        ot = int_or_none(row[0])
        o = finite_float(row[1])
        h = finite_float(row[2])
        lo = finite_float(row[3])
        c = finite_float(row[4])
        v = finite_float(row[5])
        vc = finite_float(row[6])
        vq = finite_float(row[7])
        if ot is None or None in (o, h, lo, c):
            continue
        if o <= 0 or h <= 0 or lo <= 0 or c <= 0 or h < max(o, c) or lo > min(o, c):
            continue
        out.append(
            {
                "open_time_ms": ot,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "vol": max(0.0, v if v is not None else 0.0),
                "vol_ccy": max(0.0, vc if vc is not None else 0.0),
                "vol_quote": max(0.0, vq if vq is not None else 0.0),
                "confirm": 1,
                "known_from_ms": ot + b_ms,
            }
        )
    return out


def _dst_path(root: Path, market: str, bar: str, inst_id: str, ym: str) -> Path:
    yr, mo = ym.split("-")
    return root / f"market={market}" / f"bar={bar}" / f"inst={inst_id}" / f"year={yr}" / f"month={mo}" / "part-000.parquet"


def _write_ym_rows(root: Path, market: str, bar: str, inst_id: str, ym: str, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    check_floor_safe()
    return overlap_merge_parquet(
        _dst_path(root, market, bar, inst_id, ym),
        rows,
        OHLCV_SCHEMA,
        ts_col="open_time_ms",
        key_fn=lambda r: int(r["open_time_ms"]),
        sort_cols=[("open_time_ms", "ascending")],
    )


def _fetch_rest_window(
    rest: OkxHttpSession,
    inst_id: str,
    bar: str,
    start_ms: int,
    end_ms: int,
    *,
    endpoint: str = "/api/v5/market/history-candles",
) -> list[dict[str, Any]]:
    """Fetch confirmed bars in [start_ms, end_ms) using backward `after` pagination."""
    cursor = end_ms
    seen: dict[int, dict[str, Any]] = {}
    while cursor > start_ms:
        payload = rest.get_json(
            endpoint,
            params={"instId": inst_id, "bar": bar, "after": str(cursor), "limit": "100"},
        )
        code = str(payload.get("code", "0"))
        if code != "0":
            raise RuntimeError(f"OKX {endpoint} error code={code} msg={payload.get('msg')!r} for {inst_id}/{bar}")
        raw = payload.get("data") or []
        if not raw:
            break
        oldest_ms: int | None = None
        for r in raw:
            ts = int_or_none(r[0]) if r else None
            if ts is not None:
                oldest_ms = ts if oldest_ms is None else min(oldest_ms, ts)
        parsed = parse_rest_candle_rows(raw, bar=bar)
        for item in parsed:
            ot = item["open_time_ms"]
            if start_ms <= ot < end_ms:
                seen[ot] = item
        if oldest_ms is None or oldest_ms >= cursor or oldest_ms < start_ms:
            break
        cursor = oldest_ms
    return sorted(seen.values(), key=lambda x: x["open_time_ms"])


def _sync_cdn_symbol(
    cdn: OkxHttpSession,
    rest: OkxHttpSession,
    root: Path,
    market: str,
    inst_id: str,
    start_ym: str,
    *,
    daily: bool,
    ckpt_path: Path,
) -> dict[str, Any]:
    written = 0
    lane = f"ohlcv_cdn_{market}"
    c_ym = current_ym()
    p_ym = prev_ym(c_ym)

    if not daily:
        for ym in iter_year_months(start_ym, p_ym):
            if is_unit_done(lane, inst_id, ym, ckpt_path):
                continue
            ymc = ym.replace("-", "")
            url = CDN_CANDLES_MONTHLY.format(ymc=ymc, inst_id=inst_id, ym=ym)
            zb = cdn.get_bytes_or_none(url)
            if zb is None:
                # 404 before listing or unavailable month: checkpoint 0 rows cleanly.
                mark_unit_done(lane, inst_id, ym, 0, ckpt_path)
                continue
            rows = parse_candle_zip(zb, bar="1m")
            for r_ym, grp in group_rows_by_ym(rows, "open_time_ms").items():
                _write_ym_rows(root, market, "1m", inst_id, r_ym, grp)
            written += len(rows)
            mark_unit_done(lane, inst_id, ym, len(rows), ckpt_path)

    # Current incomplete month (or trailing 10 days on --daily) via daily CDN ZIPs
    days = iter_recent_days(10) if daily else iter_month_days_until_yesterday(c_ym)
    for ymd in days:
        if not daily and is_unit_done(f"{lane}_d", inst_id, ymd, ckpt_path):
            continue
        ymd_c = ymd.replace("-", "")
        url = CDN_CANDLES_DAILY.format(ymd_c=ymd_c, inst_id=inst_id, ymd=ymd)
        zb = cdn.get_bytes_or_none(url)
        if zb is None:
            continue
        rows = parse_candle_zip(zb, bar="1m")
        for r_ym, grp in group_rows_by_ym(rows, "open_time_ms").items():
            _write_ym_rows(root, market, "1m", inst_id, r_ym, grp)
        written += len(rows)
        mark_unit_done(f"{lane}_d", inst_id, ymd, len(rows), ckpt_path)

    # REST tail for latest confirmed 1m bars (today + yesterday safety overlap)
    now_ms = utc_ms_now()
    tail_start = now_ms - 2 * DAY_MS
    tail_rows = _fetch_rest_window(rest, inst_id, "1m", tail_start, now_ms, endpoint="/api/v5/market/candles")
    for r_ym, grp in group_rows_by_ym(tail_rows, "open_time_ms").items():
        _write_ym_rows(root, market, "1m", inst_id, r_ym, grp)
    written += len(tail_rows)
    return {"market": market, "inst_id": inst_id, "mode": "cdn+rest", "rows_written": written}


def _sync_rest_only_symbol(
    rest: OkxHttpSession,
    root: Path,
    market: str,
    inst_id: str,
    start_ym_1m: str,
    start_ym_1h: str,
    *,
    daily: bool,
    include_1m_backfill: bool,
    ckpt_path: Path,
) -> dict[str, Any]:
    written_1h = 0
    written_1m = 0
    c_ym = current_ym()
    p_ym = prev_ym(c_ym)
    now_ms = utc_ms_now()

    if daily:
        s_ms = now_ms - 3 * DAY_MS
        for bar, acc_name in (("1H", "1h"), ("1m", "1m")):
            rows = _fetch_rest_window(rest, inst_id, bar, s_ms, now_ms, endpoint="/api/v5/market/history-candles")
            for r_ym, grp in group_rows_by_ym(rows, "open_time_ms").items():
                _write_ym_rows(root, market, bar, inst_id, r_ym, grp)
            if acc_name == "1h":
                written_1h += len(rows)
            else:
                written_1m += len(rows)
        return {"market": market, "inst_id": inst_id, "mode": "rest_daily", "rows_1h": written_1h, "rows_1m": written_1m}

    # 1. Always backfill full 1H history first (fast)
    lane_1h = f"ohlcv_rest_1h_{market}"
    for ym in iter_year_months(start_ym_1h, p_ym):
        if is_unit_done(lane_1h, inst_id, ym, ckpt_path):
            continue
        s_ms, e_ms = month_bounds_ms(ym)
        rows = _fetch_rest_window(rest, inst_id, "1H", s_ms, e_ms)
        _write_ym_rows(root, market, "1H", inst_id, ym, rows)
        written_1h += len(rows)
        mark_unit_done(lane_1h, inst_id, ym, len(rows), ckpt_path)
    # Current incomplete month 1H
    cs_ms, _ = month_bounds_ms(c_ym)
    cur_1h = _fetch_rest_window(rest, inst_id, "1H", cs_ms, now_ms)
    for r_ym, grp in group_rows_by_ym(cur_1h, "open_time_ms").items():
        _write_ym_rows(root, market, "1H", inst_id, r_ym, grp)
    written_1h += len(cur_1h)

    # 2. Then backfill resumable 1m history per UTC month
    if include_1m_backfill:
        lane_1m = f"ohlcv_rest_1m_{market}"
        for ym in iter_year_months(start_ym_1m, p_ym):
            if is_unit_done(lane_1m, inst_id, ym, ckpt_path):
                continue
            s_ms, e_ms = month_bounds_ms(ym)
            rows = _fetch_rest_window(rest, inst_id, "1m", s_ms, e_ms)
            _write_ym_rows(root, market, "1m", inst_id, ym, rows)
            written_1m += len(rows)
            mark_unit_done(lane_1m, inst_id, ym, len(rows), ckpt_path)
            print(f"[arbops.ohlcv] {inst_id} 1m {ym}: rows={len(rows):,}", flush=True)
        cur_1m = _fetch_rest_window(rest, inst_id, "1m", cs_ms, now_ms)
        for r_ym, grp in group_rows_by_ym(cur_1m, "open_time_ms").items():
            _write_ym_rows(root, market, "1m", inst_id, r_ym, grp)
        written_1m += len(cur_1m)

    return {"market": market, "inst_id": inst_id, "mode": "rest_backfill", "rows_1h": written_1h, "rows_1m": written_1m}


def sync_ohlcv(
    *,
    daily: bool = False,
    fast_only: bool = False,
    rest_1m_only: bool = False,
    root: Path = OHLCV_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    rest_rps: float = 2.5,
    cdn_rps: float = 4.0,
) -> dict[str, Any]:
    """Sync Module 1A OHLCV. Supports splitting fast CDN+1H from slow REST-only 1m."""
    init_checkpoint(ckpt_path)
    cdn = make_cdn_session(cdn_rps)
    rest = make_rest_session(rest_rps)
    results: list[dict[str, Any]] = []

    if not rest_1m_only:
        for market, inst_id, has_cdn, start_ym_1m, start_ym_1h in OHLCV_SPECS:
            if has_cdn:
                res = _sync_cdn_symbol(cdn, rest, root, market, inst_id, start_ym_1m, daily=daily, ckpt_path=ckpt_path)
                results.append(res)
                print(f"[arbops.ohlcv] {inst_id}: written={res['rows_written']:,}", flush=True)
        for market, inst_id, has_cdn, start_ym_1m, start_ym_1h in OHLCV_SPECS:
            if not has_cdn:
                res = _sync_rest_only_symbol(
                    rest,
                    root,
                    market,
                    inst_id,
                    start_ym_1m,
                    start_ym_1h or start_ym_1m,
                    daily=daily,
                    include_1m_backfill=False,
                    ckpt_path=ckpt_path,
                )
                results.append(res)
                print(f"[arbops.ohlcv] {inst_id} (1H): rows_1h={res['rows_1h']:,} rows_1m={res['rows_1m']:,}", flush=True)

    if not fast_only and not daily:
        for market, inst_id, has_cdn, start_ym_1m, start_ym_1h in OHLCV_SPECS:
            if not has_cdn:
                res = _sync_rest_only_symbol(
                    rest,
                    root,
                    market,
                    inst_id,
                    start_ym_1m,
                    start_ym_1h or start_ym_1m,
                    daily=False,
                    include_1m_backfill=True,
                    ckpt_path=ckpt_path,
                )
                results.append(res)
                print(f"[arbops.ohlcv] {inst_id} (1m done): rows_1m={res['rows_1m']:,}", flush=True)

    return {"results": results, "cdn_requests": cdn.request_count, "rest_requests": rest.request_count}
