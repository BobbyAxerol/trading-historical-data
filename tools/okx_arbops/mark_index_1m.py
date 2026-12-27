"""Module 1D (part 1): OKX Mark & Index Price candles (1H from 2020-01, 1m from 2023-01)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    CHECKPOINT_PATH,
    DAY_MS,
    MARK_INDEX_ROOT,
    OkxHttpSession,
    bar_ms_for,
    check_floor_safe,
    current_ym,
    finite_float,
    group_rows_by_ym,
    init_checkpoint,
    int_or_none,
    is_unit_done,
    iter_year_months,
    make_rest_session,
    mark_unit_done,
    month_bounds_ms,
    overlap_merge_parquet,
    prev_ym,
    utc_ms_now,
)

# Strictly omits Hive keys: kind, bar, inst, year, month.
MARK_INDEX_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("confirm", pa.int8()),
        ("known_from_ms", pa.int64()),
    ]
)

MARK_INSTRUMENTS: tuple[str, ...] = (
    "BTC-USDT-SWAP",
    "ETH-USDT-SWAP",
    "SOL-USDT-SWAP",
    "BTC-USD-SWAP",
    "ETH-USD-SWAP",
)
INDEX_INSTRUMENTS: tuple[str, ...] = (
    "BTC-USDT",
    "ETH-USDT",
    "SOL-USDT",
    "BTC-USD",
    "ETH-USD",
)
START_YM_1H = "2020-01"
START_YM_1M = "2023-01"


def parse_mark_index_rows(items: list[list[Any]], *, bar: str) -> list[dict[str, Any]]:
    b_ms = bar_ms_for(bar)
    out: list[dict[str, Any]] = []
    for row in items:
        if len(row) < 6:
            continue
        cf = int_or_none(row[5])
        if cf != 1:
            continue
        ot = int_or_none(row[0])
        o = finite_float(row[1])
        h = finite_float(row[2])
        lo = finite_float(row[3])
        c = finite_float(row[4])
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
                "confirm": 1,
                "known_from_ms": ot + b_ms,
            }
        )
    return out


def _dst_path(root: Path, kind: str, bar: str, inst_id: str, ym: str) -> Path:
    yr, mo = ym.split("-")
    return root / f"kind={kind}" / f"bar={bar}" / f"inst={inst_id}" / f"year={yr}" / f"month={mo}" / "part-000.parquet"


def _fetch_window(rest: OkxHttpSession, endpoint: str, inst_id: str, bar: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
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
        oldest: int | None = None
        for r in raw:
            ts = int_or_none(r[0]) if r else None
            if ts is not None:
                oldest = ts if oldest is None else min(oldest, ts)
        for item in parse_mark_index_rows(raw, bar=bar):
            ot = item["open_time_ms"]
            if start_ms <= ot < end_ms:
                seen[ot] = item
        if oldest is None or oldest >= cursor or oldest < start_ms:
            break
        cursor = oldest
    return sorted(seen.values(), key=lambda x: x["open_time_ms"])


def _write_ym(root: Path, kind: str, bar: str, inst_id: str, ym: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    check_floor_safe()
    overlap_merge_parquet(
        _dst_path(root, kind, bar, inst_id, ym),
        rows,
        MARK_INDEX_SCHEMA,
        ts_col="open_time_ms",
        key_fn=lambda r: int(r["open_time_ms"]),
        sort_cols=[("open_time_ms", "ascending")],
    )


def sync_mark_index(
    *,
    daily: bool = False,
    include_1h: bool = True,
    include_1m: bool = True,
    kinds: tuple[str, ...] = ("mark", "index"),
    root: Path = MARK_INDEX_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    rest_rps: float = 2.5,
) -> dict[str, Any]:
    init_checkpoint(ckpt_path)
    rest = make_rest_session(rest_rps)
    c_ym = current_ym()
    p_ym = prev_ym(c_ym)
    now_ms = utc_ms_now()
    all_specs = (
        ("mark", "/api/v5/market/history-mark-price-candles", MARK_INSTRUMENTS),
        ("index", "/api/v5/market/history-index-candles", INDEX_INSTRUMENTS),
    )
    wanted = {k.lower() for k in kinds}
    specs = tuple(s for s in all_specs if s[0] in wanted)
    summary: list[dict[str, Any]] = []

    if daily:
        s_ms = now_ms - 3 * DAY_MS
        for kind, ep, insts in specs:
            for inst_id in insts:
                for bar in ("1H", "1m"):
                    rows = _fetch_window(rest, ep, inst_id, bar, s_ms, now_ms)
                    for r_ym, grp in group_rows_by_ym(rows, "open_time_ms").items():
                        _write_ym(root, kind, bar, inst_id, r_ym, grp)
                    summary.append({"kind": kind, "inst_id": inst_id, "bar": bar, "rows": len(rows)})
        return {"mode": "daily", "series": summary, "rest_requests": rest.request_count}

    bars: list[tuple[str, str]] = []
    if include_1h:
        bars.append(("1H", START_YM_1H))
    if include_1m:
        bars.append(("1m", START_YM_1M))

    for bar, start_ym in bars:
        for kind, ep, insts in specs:
            lane = f"mark_index_{kind}_{bar}"
            for inst_id in insts:
                total = 0
                for ym in iter_year_months(start_ym, p_ym):
                    if is_unit_done(lane, inst_id, ym, ckpt_path):
                        continue
                    s_ms, e_ms = month_bounds_ms(ym)
                    rows = _fetch_window(rest, ep, inst_id, bar, s_ms, e_ms)
                    _write_ym(root, kind, bar, inst_id, ym, rows)
                    total += len(rows)
                    mark_unit_done(lane, inst_id, ym, len(rows), ckpt_path)
                    if bar == "1m":
                        print(f"[arbops.mark_index] {kind}/{bar} {inst_id} {ym}: rows={len(rows):,}", flush=True)
                cs_ms, _ = month_bounds_ms(c_ym)
                cur = _fetch_window(rest, ep, inst_id, bar, cs_ms, now_ms)
                for r_ym, grp in group_rows_by_ym(cur, "open_time_ms").items():
                    _write_ym(root, kind, bar, inst_id, r_ym, grp)
                total += len(cur)
                summary.append({"kind": kind, "inst_id": inst_id, "bar": bar, "new_rows": total})
                print(f"[arbops.mark_index] {kind}/{bar} {inst_id}: new_rows={total:,}", flush=True)

    return {"mode": "backfill", "series": summary, "rest_requests": rest.request_count}
