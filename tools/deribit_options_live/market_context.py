"""Free public Deribit market-context collectors (Upgrades 1-3).

* ``dvol_1h``: DVOL volatility index hourly OHLC (``get_volatility_index_data``).
* ``delivery_prices``: Official daily 08:00 UTC option settlement prices (``get_delivery_prices``).
* ``perp_funding_1h``: Perpetual hourly funding rates (``get_funding_rate_history``).
* ``perp_ohlcv_5m``: Perpetual 5m OHLCV (``get_tradingview_chart_data``).
* ``futures_instruments`` & ``futures_ohlcv_1h``: Dated futures dimension + 1h OHLCV
  for reconstructing a real historical forward curve ``F(t, T)``.

Parquet files never embed Hive partition columns (``currency``, ``year``) so BOTH
DuckDB ``hive_partitioning=true`` AND ``pyarrow.parquet.read_table(dir)`` succeed.
"""

from __future__ import annotations

import logging
import math
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from tools.deribit_options_live.common import (
    DeribitPublicSession,
    HISTORY_BASE_URL,
    LIVE_BASE_URL,
    atomic_write_parquet,
    utc_iso_from_ms,
)

LOGGER = logging.getLogger("deribit_options_live.market_context")

HOUR_MS = 3_600_000
DAY_MS = 86_400_000
OVERLAP_48H_MS = 48 * HOUR_MS

DVOL_DEFAULT_START_MS = int(datetime(2021, 3, 1, tzinfo=timezone.utc).timestamp() * 1000)
FUNDING_DEFAULT_START_MS = int(datetime(2019, 5, 1, tzinfo=timezone.utc).timestamp() * 1000)
PERP_DEFAULT_START_MS: dict[str, int] = {
    "BTC": int(datetime(2018, 8, 14, tzinfo=timezone.utc).timestamp() * 1000),
    "ETH": int(datetime(2019, 3, 14, tzinfo=timezone.utc).timestamp() * 1000),
}

# Strict window caps below Deribit server limits (744h funding, 5001 bars TradingView).
FUNDING_WINDOW_MS = 30 * DAY_MS
PERP_5M_WINDOW_MS = 14 * DAY_MS
FUTURE_1H_WINDOW_MS = 180 * DAY_MS
FUTURE_MAX_LOOKBACK_MS = 380 * DAY_MS


def dvol_1h_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("open", pa.float32(), nullable=True),
            pa.field("high", pa.float32(), nullable=True),
            pa.field("low", pa.float32(), nullable=True),
            pa.field("close", pa.float32(), nullable=True),
        ]
    )


def delivery_prices_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("date", pa.string(), nullable=False),
            pa.field("settlement_ts_ms", pa.int64(), nullable=False),
            pa.field("delivery_price", pa.float64(), nullable=False),
        ]
    )


def perp_funding_1h_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("index_price", pa.float64(), nullable=True),
            pa.field("prev_index_price", pa.float64(), nullable=True),
            pa.field("interest_1h", pa.float64(), nullable=True),
            pa.field("interest_8h", pa.float64(), nullable=True),
        ]
    )


def ohlcv_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("open", pa.float64(), nullable=True),
            pa.field("high", pa.float64(), nullable=True),
            pa.field("low", pa.float64(), nullable=True),
            pa.field("close", pa.float64(), nullable=True),
            pa.field("volume", pa.float64(), nullable=True),
            pa.field("cost", pa.float64(), nullable=True),
        ]
    )


def futures_instruments_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("expiry_timestamp_ms", pa.int64(), nullable=False),
            pa.field("creation_timestamp_ms", pa.int64(), nullable=True),
            pa.field("settlement_period", pa.string(), nullable=True),
            pa.field("contract_size", pa.float64(), nullable=True),
            pa.field("is_expired", pa.bool_(), nullable=False),
        ]
    )


def futures_ohlcv_1h_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("expiry_timestamp_ms", pa.int64(), nullable=False),
            pa.field("open", pa.float64(), nullable=True),
            pa.field("high", pa.float64(), nullable=True),
            pa.field("low", pa.float64(), nullable=True),
            pa.field("close", pa.float64(), nullable=True),
            pa.field("volume", pa.float64(), nullable=True),
            pa.field("cost", pa.float64(), nullable=True),
        ]
    )


def _float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        res = float(value)
    except (TypeError, ValueError):
        return None
    return res if math.isfinite(res) else None


def _int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _year_from_ms(ts_ms: int) -> int:
    return datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc).year


def _read_existing_rows(path: Path, field_names: list[str]) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    table = pq.ParquetFile(path).read()
    return [{k: row.get(k) for k in field_names} for row in table.to_pylist()]


def _max_existing_ts_in_year_tree(root: Path, ts_col: str = "timestamp_ms") -> int | None:
    if not root.exists():
        return None
    files = sorted(p for p in root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    if not files:
        return None
    col = pq.ParquetFile(files[-1]).read(columns=[ts_col])[ts_col].to_pylist()
    return max(int(x) for x in col) if col else None


def _settlement_ts_from_date_str(date_str: str) -> int:
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(hour=8, minute=0, second=0, tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def sync_dvol_1h(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
    *,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> dict[str, Any]:
    """Backfill or incrementally update hourly DVOL OHLC via backwards ``continuation`` pagination."""
    ccy = str(currency).upper()
    storage = Path(storage)
    path = storage / "options" / "deribit" / "dvol_1h" / "version=v1" / f"currency={ccy}" / "dvol_1h.parquet"
    schema = dvol_1h_schema()
    field_names = [f.name for f in schema]

    by_ts: dict[int, dict[str, Any]] = {}
    for row in _read_existing_rows(path, field_names):
        by_ts[int(row["timestamp_ms"])] = row

    effective_end = int(end_ms if end_ms is not None else time.time() * 1000)
    if start_ms is not None:
        effective_start = int(start_ms)
    elif by_ts:
        effective_start = max(by_ts) - OVERLAP_48H_MS
    else:
        effective_start = DVOL_DEFAULT_START_MS

    cursor_end = effective_end
    pages = 0
    fetched = 0
    while cursor_end > effective_start:
        payload = session.get_json(
            f"{LIVE_BASE_URL}/get_volatility_index_data",
            {
                "currency": ccy,
                "start_timestamp": effective_start,
                "end_timestamp": cursor_end,
                "resolution": "3600",
            },
        )
        pages += 1
        result = payload.get("result") or {}
        data = result.get("data") or []
        continuation = result.get("continuation")
        if not data:
            break
        for item in data:
            if not isinstance(item, (list, tuple)) or len(item) < 5:
                continue
            ts = _int_or_none(item[0])
            if ts is None:
                continue
            by_ts[ts] = {
                "timestamp_ms": ts,
                "open": _float_or_none(item[1]),
                "high": _float_or_none(item[2]),
                "low": _float_or_none(item[3]),
                "close": _float_or_none(item[4]),
            }
            fetched += 1
        if continuation is None:
            break
        cont_ms = _int_or_none(continuation)
        if cont_ms is None or cont_ms >= cursor_end or cont_ms < effective_start:
            break
        cursor_end = cont_ms

    rows = [by_ts[ts] for ts in sorted(by_ts)]
    size_bytes = 0
    if rows:
        table = pa.Table.from_pylist(rows, schema=schema)
        size_bytes = atomic_write_parquet(table, path, compression="zstd", compression_level=6, acl_stop_at=storage)

    LOGGER.info(
        "deribit_dvol_1h_synced currency=%s pages=%d fetched=%d total=%d bytes=%d",
        ccy,
        pages,
        fetched,
        len(rows),
        size_bytes,
    )
    return {
        "currency": ccy,
        "path": str(path),
        "pages": pages,
        "rows": len(rows),
        "bytes": size_bytes,
        "first_utc": utc_iso_from_ms(rows[0]["timestamp_ms"]) if rows else None,
        "last_utc": utc_iso_from_ms(rows[-1]["timestamp_ms"]) if rows else None,
    }


def sync_delivery_prices(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
    *,
    incremental: bool = False,
) -> dict[str, Any]:
    """Backfill or incrementally update official daily 08:00 UTC option settlement prices."""
    ccy = str(currency).upper()
    storage = Path(storage)
    index_name = f"{ccy.lower()}_usd"
    path = storage / "options" / "deribit" / "delivery_prices" / "version=v1" / f"currency={ccy}" / "delivery_prices.parquet"
    schema = delivery_prices_schema()
    field_names = [f.name for f in schema]

    by_date: dict[str, dict[str, Any]] = {}
    for row in _read_existing_rows(path, field_names):
        by_date[str(row["date"])] = row

    offset = 0
    count = 100
    pages = 0
    max_pages = 1 if (incremental and by_date) else 1000
    while pages < max_pages:
        payload = session.get_json(
            f"{LIVE_BASE_URL}/get_delivery_prices",
            {"index_name": index_name, "count": count, "offset": offset},
        )
        pages += 1
        result = payload.get("result") or {}
        data = result.get("data") or []
        records_total = _int_or_none(result.get("records_total")) or 0
        if not data:
            break
        for item in data:
            if not isinstance(item, dict):
                continue
            d_str = item.get("date")
            price = _float_or_none(item.get("delivery_price"))
            if not d_str or price is None or price <= 0:
                continue
            d_str = str(d_str)
            by_date[d_str] = {
                "date": d_str,
                "settlement_ts_ms": _settlement_ts_from_date_str(d_str),
                "delivery_price": price,
            }
        offset += len(data)
        if offset >= records_total:
            break

    rows = sorted(by_date.values(), key=lambda r: int(r["settlement_ts_ms"]))
    size_bytes = 0
    if rows:
        table = pa.Table.from_pylist(rows, schema=schema)
        size_bytes = atomic_write_parquet(table, path, compression="zstd", compression_level=6, acl_stop_at=storage)

    LOGGER.info("deribit_delivery_prices_synced currency=%s pages=%d total=%d bytes=%d", ccy, pages, len(rows), size_bytes)
    return {
        "currency": ccy,
        "path": str(path),
        "pages": pages,
        "rows": len(rows),
        "bytes": size_bytes,
        "first_date": rows[0]["date"] if rows else None,
        "last_date": rows[-1]["date"] if rows else None,
    }


def sync_perp_funding_1h(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
    *,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> dict[str, Any]:
    """Backfill or incrementally update perpetual hourly funding history in 30d windows (<744 cap)."""
    ccy = str(currency).upper()
    storage = Path(storage)
    inst = f"{ccy}-PERPETUAL"
    path = storage / "options" / "deribit" / "perp_funding_1h" / "version=v1" / f"currency={ccy}" / "perp_funding_1h.parquet"
    schema = perp_funding_1h_schema()
    field_names = [f.name for f in schema]

    by_ts: dict[int, dict[str, Any]] = {}
    for row in _read_existing_rows(path, field_names):
        by_ts[int(row["timestamp_ms"])] = row

    effective_end = int(end_ms if end_ms is not None else time.time() * 1000)
    if start_ms is not None:
        effective_start = int(start_ms)
    elif by_ts:
        effective_start = max(by_ts) - OVERLAP_48H_MS
    else:
        effective_start = FUNDING_DEFAULT_START_MS

    w_start = effective_start
    windows = 0
    while w_start < effective_end:
        w_end = min(effective_end, w_start + FUNDING_WINDOW_MS)
        payload = session.get_json(
            f"{LIVE_BASE_URL}/get_funding_rate_history",
            {"instrument_name": inst, "start_timestamp": w_start, "end_timestamp": w_end},
        )
        windows += 1
        items = payload.get("result") or []
        for item in items:
            if not isinstance(item, dict):
                continue
            ts = _int_or_none(item.get("timestamp"))
            if ts is None:
                continue
            by_ts[ts] = {
                "timestamp_ms": ts,
                "index_price": _float_or_none(item.get("index_price")),
                "prev_index_price": _float_or_none(item.get("prev_index_price")),
                "interest_1h": _float_or_none(item.get("interest_1h")),
                "interest_8h": _float_or_none(item.get("interest_8h")),
            }
        w_start = w_end

    rows = [by_ts[ts] for ts in sorted(by_ts)]
    size_bytes = 0
    if rows:
        table = pa.Table.from_pylist(rows, schema=schema)
        size_bytes = atomic_write_parquet(table, path, compression="zstd", compression_level=6, acl_stop_at=storage)

    LOGGER.info("deribit_perp_funding_1h_synced currency=%s windows=%d total=%d bytes=%d", ccy, windows, len(rows), size_bytes)
    return {
        "currency": ccy,
        "path": str(path),
        "windows": windows,
        "rows": len(rows),
        "bytes": size_bytes,
        "first_utc": utc_iso_from_ms(rows[0]["timestamp_ms"]) if rows else None,
        "last_utc": utc_iso_from_ms(rows[-1]["timestamp_ms"]) if rows else None,
    }


def _extract_tv_bars(payload: dict[str, Any]) -> list[dict[str, Any]]:
    res = payload.get("result") or {}
    if not isinstance(res, dict) or res.get("status") != "ok":
        return []
    ticks = res.get("ticks") or []
    opens = res.get("open") or []
    highs = res.get("high") or []
    lows = res.get("low") or []
    closes = res.get("close") or []
    vols = res.get("volume") or []
    costs = res.get("cost") or []
    n = len(ticks)
    bars: list[dict[str, Any]] = []
    for i in range(n):
        ts = _int_or_none(ticks[i])
        if ts is None:
            continue
        o = _float_or_none(opens[i]) if i < len(opens) else None
        h = _float_or_none(highs[i]) if i < len(highs) else None
        l = _float_or_none(lows[i]) if i < len(lows) else None
        c = _float_or_none(closes[i]) if i < len(closes) else None
        # Reject upstream Deribit TradingView zero-price / inverted placeholder bars.
        if (
            o is None
            or h is None
            or l is None
            or c is None
            or o <= 0.0
            or h <= 0.0
            or l <= 0.0
            or c <= 0.0
            or h < l
            or h < o
            or h < c
            or l > o
            or l > c
        ):
            continue
        bars.append(
            {
                "timestamp_ms": ts,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": _float_or_none(vols[i]) if i < len(vols) else None,
                "cost": _float_or_none(costs[i]) if i < len(costs) else None,
            }
        )
    return bars


def sync_perp_ohlcv_5m(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
    *,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> dict[str, Any]:
    """Backfill or incrementally update perpetual 5m OHLCV in 14d windows (<5001 bar cap), partitioned by year."""
    ccy = str(currency).upper()
    storage = Path(storage)
    inst = f"{ccy}-PERPETUAL"
    root = storage / "options" / "deribit" / "perp_ohlcv_5m" / "version=v1" / f"currency={ccy}"
    schema = ohlcv_schema()
    field_names = [f.name for f in schema]

    effective_end = int(end_ms if end_ms is not None else time.time() * 1000)
    if start_ms is not None:
        effective_start = int(start_ms)
    else:
        max_ts = _max_existing_ts_in_year_tree(root)
        if max_ts is not None:
            effective_start = max_ts - OVERLAP_48H_MS
        else:
            effective_start = PERP_DEFAULT_START_MS.get(ccy, PERP_DEFAULT_START_MS["ETH"])

    by_year_new: dict[int, dict[int, dict[str, Any]]] = defaultdict(dict)
    w_start = effective_start
    windows = 0
    while w_start < effective_end:
        w_end = min(effective_end, w_start + PERP_5M_WINDOW_MS)
        payload = session.get_json(
            f"{LIVE_BASE_URL}/get_tradingview_chart_data",
            {
                "instrument_name": inst,
                "start_timestamp": w_start,
                "end_timestamp": w_end,
                "resolution": "5",
            },
        )
        windows += 1
        for bar in _extract_tv_bars(payload):
            yr = _year_from_ms(bar["timestamp_ms"])
            by_year_new[yr][int(bar["timestamp_ms"])] = bar
        w_start = w_end

    years_written = 0
    for yr, new_map in sorted(by_year_new.items()):
        part_path = root / f"year={yr:04d}" / "part-00000.parquet"
        merged: dict[int, dict[str, Any]] = {}
        for row in _read_existing_rows(part_path, field_names):
            merged[int(row["timestamp_ms"])] = row
        merged.update(new_map)
        rows = [merged[ts] for ts in sorted(merged)]
        table = pa.Table.from_pylist(rows, schema=schema)
        atomic_write_parquet(table, part_path, compression="zstd", compression_level=6, acl_stop_at=storage)
        years_written += 1

    all_files = sorted(p for p in root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    total_rows = 0
    total_bytes = 0
    first_ts: int | None = None
    last_ts: int | None = None
    for p in all_files:
        pf = pq.ParquetFile(p)
        total_rows += int(pf.metadata.num_rows)
        total_bytes += int(p.stat().st_size)
    if all_files:
        c0 = pq.ParquetFile(all_files[0]).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
        c1 = pq.ParquetFile(all_files[-1]).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
        first_ts = min(int(x) for x in c0) if c0 else None
        last_ts = max(int(x) for x in c1) if c1 else None

    LOGGER.info(
        "deribit_perp_ohlcv_5m_synced currency=%s windows=%d years_written=%d total_rows=%d bytes=%d",
        ccy,
        windows,
        years_written,
        total_rows,
        total_bytes,
    )
    return {
        "currency": ccy,
        "root": str(root),
        "windows": windows,
        "years_written": years_written,
        "files": len(all_files),
        "rows": total_rows,
        "bytes": total_bytes,
        "first_utc": utc_iso_from_ms(first_ts) if first_ts is not None else None,
        "last_utc": utc_iso_from_ms(last_ts) if last_ts is not None else None,
    }


def _load_existing_future_names_by_expiry_year(root: Path) -> set[str]:
    names: set[str] = set()
    if not root.exists():
        return names
    for p in sorted(root.rglob("*.parquet")):
        if not p.is_file() or p.name.endswith(".tmp"):
            continue
        col = pq.ParquetFile(p).read(columns=["instrument_name"])["instrument_name"].to_pylist()
        for val in col:
            if val is not None:
                names.add(str(val).upper())
    return names


def sync_dated_futures_1h(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
    *,
    min_expiry_year: int = 2019,
    daily_only: bool = False,
    skip_existing: bool = True,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Sync inverse USD dated-futures dimension & 1h OHLCV (180d windows <5001 cap)."""
    ccy = str(currency).upper()
    storage = Path(storage)
    current_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    min_expiry_ms = int(datetime(min_expiry_year, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)

    dim_path = storage / "options" / "deribit" / "futures_instruments" / "version=v1" / f"currency={ccy}" / "instruments.parquet"
    ohlcv_root = storage / "options" / "deribit" / "futures_ohlcv_1h" / "version=v1" / f"currency={ccy}"
    dim_schema = futures_instruments_schema()
    bar_schema = futures_ohlcv_1h_schema()
    bar_fields = [f.name for f in bar_schema]

    active_payload = session.get_json(f"{HISTORY_BASE_URL}/get_instruments", {"currency": ccy, "kind": "future", "expired": "false"})
    expired_payload = session.get_json(f"{HISTORY_BASE_URL}/get_instruments", {"currency": ccy, "kind": "future", "expired": "true"})

    by_name: dict[str, dict[str, Any]] = {}
    for raw_list, is_exp in ((expired_payload.get("result") or [], True), (active_payload.get("result") or [], False)):
        for raw in raw_list:
            if not isinstance(raw, dict):
                continue
            name = str(raw.get("instrument_name") or "").upper()
            if not name or name.endswith("-PERPETUAL"):
                continue
            base_ccy = str(raw.get("base_currency") or "").upper()
            quote_ccy = str(raw.get("quote_currency") or "").upper()
            if base_ccy != ccy or quote_ccy != "USD":
                continue
            exp_ms = _int_or_none(raw.get("expiration_timestamp"))
            if exp_ms is None:
                continue
            by_name[name] = {
                "instrument_name": name,
                "expiry_timestamp_ms": exp_ms,
                "creation_timestamp_ms": _int_or_none(raw.get("creation_timestamp")),
                "settlement_period": str(raw.get("settlement_period")) if raw.get("settlement_period") else None,
                "contract_size": _float_or_none(raw.get("contract_size")),
                "is_expired": bool(is_exp and exp_ms <= current_ms),
            }

    dim_rows = [by_name[name] for name in sorted(by_name)]
    dim_bytes = 0
    if dim_rows:
        dim_table = pa.Table.from_pylist(dim_rows, schema=dim_schema)
        dim_bytes = atomic_write_parquet(dim_table, dim_path, compression="zstd", compression_level=6, acl_stop_at=storage)

    existing_names = _load_existing_future_names_by_expiry_year(ohlcv_root) if (skip_existing and not daily_only) else set()
    to_fetch: list[dict[str, Any]] = []
    for row in dim_rows:
        exp_ms = int(row["expiry_timestamp_ms"])
        if exp_ms < min_expiry_ms:
            continue
        if daily_only:
            if (not row["is_expired"]) or (exp_ms >= current_ms - 7 * DAY_MS):
                to_fetch.append(row)
        else:
            if row["is_expired"] and row["instrument_name"] in existing_names:
                continue
            to_fetch.append(row)

    by_year_new: dict[int, dict[tuple[int, str], dict[str, Any]]] = defaultdict(dict)
    windows = 0
    for idx, row in enumerate(to_fetch, start=1):
        name = row["instrument_name"]
        exp_ms = int(row["expiry_timestamp_ms"])
        created_ms = _int_or_none(row.get("creation_timestamp_ms"))
        fetch_end = min(exp_ms + HOUR_MS, current_ms)
        if daily_only:
            fetch_start = max(created_ms or (current_ms - OVERLAP_48H_MS), current_ms - OVERLAP_48H_MS)
        else:
            lookback_start = exp_ms - FUTURE_MAX_LOOKBACK_MS
            fetch_start = max(created_ms, lookback_start) if created_ms is not None else lookback_start
        if fetch_start >= fetch_end:
            continue

        w_start = fetch_start
        while w_start < fetch_end:
            w_end = min(fetch_end, w_start + FUTURE_1H_WINDOW_MS)
            payload = session.get_json(
                f"{LIVE_BASE_URL}/get_tradingview_chart_data",
                {
                    "instrument_name": name,
                    "start_timestamp": w_start,
                    "end_timestamp": w_end,
                    "resolution": "60",
                },
            )
            windows += 1
            for bar in _extract_tv_bars(payload):
                ts = int(bar["timestamp_ms"])
                yr = _year_from_ms(ts)
                by_year_new[yr][(ts, name)] = {
                    "timestamp_ms": ts,
                    "instrument_name": name,
                    "expiry_timestamp_ms": exp_ms,
                    "open": bar["open"],
                    "high": bar["high"],
                    "low": bar["low"],
                    "close": bar["close"],
                    "volume": bar["volume"],
                    "cost": bar["cost"],
                }
            w_start = w_end

        if idx == 1 or idx % 50 == 0 or idx == len(to_fetch):
            LOGGER.info(
                "deribit_futures_1h_progress currency=%s contracts=%d/%d windows=%d reqs=%d",
                ccy,
                idx,
                len(to_fetch),
                windows,
                session.request_count,
            )

    years_written = 0
    for yr, new_map in sorted(by_year_new.items()):
        part_path = ohlcv_root / f"year={yr:04d}" / "part-00000.parquet"
        merged: dict[tuple[int, str], dict[str, Any]] = {}
        for row in _read_existing_rows(part_path, bar_fields):
            merged[(int(row["timestamp_ms"]), str(row["instrument_name"]))] = row
        merged.update(new_map)
        rows = sorted(
            merged.values(),
            key=lambda r: (int(r["timestamp_ms"]), int(r["expiry_timestamp_ms"]), str(r["instrument_name"])),
        )
        table = pa.Table.from_pylist(rows, schema=bar_schema)
        atomic_write_parquet(table, part_path, compression="zstd", compression_level=6, acl_stop_at=storage)
        years_written += 1

    all_files = sorted(p for p in ohlcv_root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    total_rows = 0
    total_bytes = 0
    first_ts: int | None = None
    last_ts: int | None = None
    for p in all_files:
        pf = pq.ParquetFile(p)
        total_rows += int(pf.metadata.num_rows)
        total_bytes += int(p.stat().st_size)
    if all_files:
        c0 = pq.ParquetFile(all_files[0]).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
        c1 = pq.ParquetFile(all_files[-1]).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
        first_ts = min(int(x) for x in c0) if c0 else None
        last_ts = max(int(x) for x in c1) if c1 else None

    return {
        "currency": ccy,
        "instruments_path": str(dim_path),
        "instruments_count": len(dim_rows),
        "instruments_bytes": dim_bytes,
        "contracts_fetched": len(to_fetch),
        "windows": windows,
        "ohlcv_root": str(ohlcv_root),
        "years_written": years_written,
        "files": len(all_files),
        "rows": total_rows,
        "bytes": total_bytes,
        "first_utc": utc_iso_from_ms(first_ts) if first_ts is not None else None,
        "last_utc": utc_iso_from_ms(last_ts) if last_ts is not None else None,
    }


def hv_1h_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("hv_pct", pa.float64(), nullable=False),
        ]
    )


def sync_hv_1h(
    storage: Path,
    currency: str,
    session: DeribitPublicSession,
) -> dict[str, Any]:
    """Accumulate Deribit public get_historical_volatility (16-day rolling window) forward forever."""
    ccy = str(currency).upper()
    payload = session.get_json(f"{LIVE_BASE_URL}/get_historical_volatility", {"currency": ccy})
    items = payload.get("result") or []
    schema = hv_1h_schema()
    part_path = Path(storage) / "options" / "deribit" / "hv_1h" / f"currency={ccy}" / "part-00000.parquet"
    merged: dict[int, float] = {}
    for row in _read_existing_rows(part_path, ["timestamp_ms", "hv_pct"]):
        if row["timestamp_ms"] is not None and row["hv_pct"] is not None:
            merged[int(row["timestamp_ms"])] = float(row["hv_pct"])
    for pair in items:
        if not isinstance(pair, (list, tuple)) or len(pair) < 2:
            continue
        ts = _int_or_none(pair[0])
        hv = _float_or_none(pair[1])
        if ts is not None and hv is not None and hv >= 0.0:
            merged[ts] = hv
    rows = [{"timestamp_ms": k, "hv_pct": merged[k]} for k in sorted(merged)]
    nbytes = atomic_write_parquet(pa.Table.from_pylist(rows, schema=schema), part_path, acl_stop_at=Path(storage)) if rows else 0
    return {
        "currency": ccy,
        "rows": len(rows),
        "bytes": nbytes,
        "first_utc": utc_iso_from_ms(rows[0]["timestamp_ms"]) if rows else None,
        "last_utc": utc_iso_from_ms(rows[-1]["timestamp_ms"]) if rows else None,
        "path": str(part_path),
    }

