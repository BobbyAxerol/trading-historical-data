"""Hyperliquid DEX perpetuals collector (Top-30 funding 1h, 1d/1h candles, live 5m context & predicted funding)."""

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
    CORE9_COINS,
    DAY_MS,
    HL_ROOT,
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

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
HL_START_MS = int(datetime(2023, 5, 1, tzinfo=timezone.utc).timestamp() * 1000)

FUNDING_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("funding_rate", pa.float64()),
        ("premium", pa.float64()),
    ]
)

CANDLE_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("close_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("trade_count", pa.int64()),
    ]
)

CONTEXT_5M_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("coin", pa.string()),
        ("funding_1h", pa.float64()),
        ("open_interest", pa.float64()),
        ("mark_px", pa.float64()),
        ("oracle_px", pa.float64()),
        ("mid_px", pa.float64()),
        ("premium", pa.float64()),
        ("day_ntl_vlm", pa.float64()),
    ]
)

PRED_FUNDING_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("coin", pa.string()),
        ("venue", pa.string()),
        ("predicted_funding_rate", pa.float64()),
        ("next_funding_time_ms", pa.int64()),
        ("funding_interval_hours", pa.int32()),
    ]
)


def select_top30_coins(http: VenueHttpSession, *, force_refresh: bool = False, out_root: Path = HL_ROOT) -> list[str]:
    uni_path = out_root / "_metadata/universe.json"
    if uni_path.exists() and not force_refresh:
        return list(json.loads(uni_path.read_text(encoding="utf-8"))["top30_coins"])

    resp = http.post_json(HL_INFO_URL, {"type": "metaAndAssetCtxs"})
    universe = resp[0]["universe"]
    ctxs = resp[1]
    ranked = []
    available = set()
    for info, ctx in zip(universe, ctxs):
        coin = str(info["name"])
        available.add(coin)
        vol = finite_float(ctx.get("dayNtlVlm")) or 0.0
        ranked.append((vol, coin))
    ranked.sort(key=lambda x: (-x[0], x[1]))

    selected = [c for c in CORE9_COINS if c in available]
    for _, c in ranked:
        if c not in selected:
            selected.append(c)
        if len(selected) >= 30:
            break

    atomic_write_json(
        uni_path,
        {
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "selection_basis": "CORE9_PINNED_PLUS_DAY_NTL_VLM",
            "top30_coins": selected,
            "total_listed": len(available),
        },
    )
    return selected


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


def sync_hl_funding(http: VenueHttpSession, coins: list[str], *, out_root: Path = HL_ROOT, checkpoint: CheckpointDB | None = None) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    now_ms = int(time.time() * 1000)
    total_rows = 0
    for coin in coins:
        wm = ckpt.get_watermark("hl_funding_1h", coin)
        cursor = max(HL_START_MS, wm - 2 * DAY_MS) if wm is not None else HL_START_MS
        by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
        last_ts = wm or HL_START_MS
        fetched = 0
        while cursor < now_ms:
            data = http.post_json(HL_INFO_URL, {"type": "fundingHistory", "coin": coin, "startTime": cursor})
            if not isinstance(data, list) or not data:
                break
            max_t = cursor
            for it in data:
                t = int_or_none(it.get("time"))
                rate = finite_float(it.get("fundingRate"))
                if t is None or rate is None:
                    continue
                yr = datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).year
                by_year[yr].append(
                    {
                        "timestamp_ms": t,
                        "known_from_ms": t,
                        "funding_rate": rate,
                        "premium": finite_float(it.get("premium")),
                    }
                )
                max_t = max(max_t, t)
                fetched += 1
            if len(data) < 500 or max_t < cursor:
                last_ts = max(last_ts, max_t)
                break
            last_ts = max(last_ts, max_t)
            cursor = max_t + 1
        for yr, rows in sorted(by_year.items()):
            dst = out_root / "funding_1h" / f"coin={coin}" / f"year={yr:04d}" / "part-00000.parquet"
            _merge_write_ts(dst, rows, FUNDING_SCHEMA, "timestamp_ms")
        ckpt.set_watermark("hl_funding_1h", coin, last_ts, rows=fetched)
        total_rows += fetched
    return {"coins": len(coins), "fetched_rows": total_rows}


def _parse_hl_candles(raw: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for c in raw:
        ot = int_or_none(c.get("t"))
        ct = int_or_none(c.get("T"))
        o, h, l, cl = pos_float(c.get("o")), pos_float(c.get("h")), pos_float(c.get("l")), pos_float(c.get("c"))
        if ot is None or ct is None or None in (o, h, l, cl):
            continue
        out.append(
            {
                "open_time_ms": ot,
                "close_time_ms": ct,
                "known_from_ms": ct + 1,
                "open": o,
                "high": h,
                "low": l,
                "close": cl,
                "volume": finite_float(c.get("v")) or 0.0,
                "trade_count": int_or_none(c.get("n")) or 0,
            }
        )
    return out


def sync_hl_candles(http: VenueHttpSession, coins: list[str], *, out_root: Path = HL_ROOT, daily_only: bool = False) -> dict[str, Any]:
    now_ms = int(time.time() * 1000)
    d_rows = 0
    h_rows = 0
    for coin in coins:
        # 1d full since 2023-05
        st_1d = (now_ms - 14 * DAY_MS) if daily_only else HL_START_MS
        raw_1d = http.post_json(
            HL_INFO_URL, {"type": "candleSnapshot", "req": {"coin": coin, "interval": "1d", "startTime": st_1d, "endTime": now_ms}}
        )
        parsed_1d = _parse_hl_candles(raw_1d if isinstance(raw_1d, list) else [])
        if parsed_1d:
            dst_1d = out_root / "ohlcv_1d" / f"coin={coin}" / "part-00000.parquet"
            _merge_write_ts(dst_1d, parsed_1d, CANDLE_SCHEMA, "open_time_ms")
            d_rows += len(parsed_1d)

        # 1h rolling ~200 days (accumulated forward daily beyond HL 5000-bar cap)
        st_1h = (now_ms - 7 * DAY_MS) if daily_only else (now_ms - 205 * DAY_MS)
        raw_1h = http.post_json(
            HL_INFO_URL, {"type": "candleSnapshot", "req": {"coin": coin, "interval": "1h", "startTime": st_1h, "endTime": now_ms}}
        )
        parsed_1h = _parse_hl_candles(raw_1h if isinstance(raw_1h, list) else [])
        if parsed_1h:
            by_yr: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for r in parsed_1h:
                yr = datetime.fromtimestamp(r["open_time_ms"] / 1000.0, tz=timezone.utc).year
                by_yr[yr].append(r)
            for yr, yrows in sorted(by_yr.items()):
                dst_1h = out_root / "ohlcv_1h" / f"coin={coin}" / f"year={yr:04d}" / "part-00000.parquet"
                _merge_write_ts(dst_1h, yrows, CANDLE_SCHEMA, "open_time_ms")
            h_rows += len(parsed_1h)
    return {"coins": len(coins), "rows_1d": d_rows, "rows_1h": h_rows}


def _append_snapshot_day(dst: Path, new_rows: list[dict[str, Any]], schema: pa.Schema, key_cols: tuple[str, ...]) -> int:
    merged: dict[tuple[Any, ...], dict[str, Any]] = {}
    if dst.exists():
        with pq.ParquetFile(dst) as pf:
            for r in pf.read().to_pylist():
                merged[tuple(r[k] for k in key_cols)] = r
    for r in new_rows:
        merged[tuple(r[k] for k in key_cols)] = r
    ordered = [merged[k] for k in sorted(merged)]
    atomic_write_parquet(pa.Table.from_pylist(ordered, schema=schema), dst)
    return len(ordered)


def capture_hl_5m_snapshot(http: VenueHttpSession, *, out_root: Path = HL_ROOT) -> dict[str, Any]:
    check_disk_floor()
    now_ms = int(time.time() * 1000)
    snap_ms = (now_ms // STEP_5M_MS) * STEP_5M_MS
    day_str = datetime.fromtimestamp(snap_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")

    meta = http.post_json(HL_INFO_URL, {"type": "metaAndAssetCtxs"})
    ctx_rows = []
    for info, ctx in zip(meta[0]["universe"], meta[1]):
        ctx_rows.append(
            {
                "snapshot_ts_ms": snap_ms,
                "captured_ts_ms": now_ms,
                "coin": str(info["name"]),
                "funding_1h": finite_float(ctx.get("funding")),
                "open_interest": finite_float(ctx.get("openInterest")),
                "mark_px": pos_float(ctx.get("markPx")),
                "oracle_px": pos_float(ctx.get("oraclePx")),
                "mid_px": pos_float(ctx.get("midPx")),
                "premium": finite_float(ctx.get("premium")),
                "day_ntl_vlm": finite_float(ctx.get("dayNtlVlm")),
            }
        )
    ctx_total = _append_snapshot_day(
        out_root / "context_5m" / f"date={day_str}" / "part-00000.parquet",
        ctx_rows,
        CONTEXT_5M_SCHEMA,
        ("snapshot_ts_ms", "coin"),
    )

    pred_raw = http.post_json(HL_INFO_URL, {"type": "predictedFundings"})
    pred_rows = []
    if isinstance(pred_raw, list):
        for entry in pred_raw:
            if not isinstance(entry, list) or len(entry) != 2:
                continue
            coin = str(entry[0])
            for v_item in entry[1]:
                if not isinstance(v_item, list) or len(v_item) != 2 or not isinstance(v_item[1], dict):
                    continue
                venue = str(v_item[0])
                info = v_item[1]
                pred_rows.append(
                    {
                        "snapshot_ts_ms": snap_ms,
                        "captured_ts_ms": now_ms,
                        "coin": coin,
                        "venue": venue,
                        "predicted_funding_rate": finite_float(info.get("fundingRate")),
                        "next_funding_time_ms": int_or_none(info.get("nextFundingTime")),
                        "funding_interval_hours": int_or_none(info.get("fundingIntervalHours")),
                    }
                )
    pred_total = _append_snapshot_day(
        out_root / "predicted_funding_5m" / f"date={day_str}" / "part-00000.parquet",
        pred_rows,
        PRED_FUNDING_SCHEMA,
        ("snapshot_ts_ms", "coin", "venue"),
    )
    return {"snapshot_ts_ms": snap_ms, "context_captured": len(ctx_rows), "context_day_total": ctx_total, "pred_captured": len(pred_rows), "pred_day_total": pred_total}
