"""Binance Vision UM 5m metrics downloader (Top-30, 2020-09-01 -> T-1, dedup 576->288)."""

from __future__ import annotations

import csv
import io
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    BV_ROOT,
    CheckpointDB,
    atomic_write_parquet,
    download_zip_bytes,
    finite_float,
    list_s3_keys,
    read_zip_csv_text,
)

# Hive partition keys (`inst`, `year`) are intentionally omitted from schema.
METRICS_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("sum_open_interest", pa.float64()),
        ("sum_open_interest_value", pa.float64()),
        ("count_toptrader_long_short_ratio", pa.float64()),
        ("sum_toptrader_long_short_ratio", pa.float64()),
        ("count_long_short_ratio", pa.float64()),
        ("sum_taker_long_short_vol_ratio", pa.float64()),
    ]
)

_DAY_RE = re.compile(r"(\d{4}-\d{2}-\d{2})\.zip$")


def parse_metrics_csv(csv_text: str) -> list[dict[str, Any]]:
    by_ts: dict[int, dict[str, Any]] = {}
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        raw_t = (row.get("create_time") or "").strip()
        if not raw_t:
            continue
        try:
            dt = datetime.strptime(raw_t[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        ts_ms = int(dt.timestamp() * 1000)
        if ts_ms % 300_000 != 0:
            continue
        by_ts[ts_ms] = {
            "timestamp_ms": ts_ms,
            "known_from_ms": ts_ms,
            "sum_open_interest": finite_float(row.get("sum_open_interest")),
            "sum_open_interest_value": finite_float(row.get("sum_open_interest_value")),
            "count_toptrader_long_short_ratio": finite_float(row.get("count_toptrader_long_short_ratio")),
            "sum_toptrader_long_short_ratio": finite_float(row.get("sum_toptrader_long_short_ratio")),
            "count_long_short_ratio": finite_float(row.get("count_long_short_ratio")),
            "sum_taker_long_short_vol_ratio": finite_float(row.get("sum_taker_long_short_vol_ratio")),
        }
    return [by_ts[k] for k in sorted(by_ts)]


def _merge_write_year(dst: Path, new_rows: list[dict[str, Any]]) -> int:
    merged: dict[int, dict[str, Any]] = {}
    if dst.exists():
        with pq.ParquetFile(dst) as pf:
            for r in pf.read().to_pylist():
                merged[int(r["timestamp_ms"])] = r
    for r in new_rows:
        merged[int(r["timestamp_ms"])] = r
    ordered = [merged[k] for k in sorted(merged)]
    atomic_write_parquet(pa.Table.from_pylist(ordered, schema=METRICS_SCHEMA), dst)
    return len(ordered)


def sync_symbol_metrics(
    symbol: str,
    *,
    dataset_prefix: str = "data/futures/um/daily/metrics",
    out_subdir: str = "um_metrics_5m",
    dataset_tag: str = "um_metrics_5m",
    out_root: Path = BV_ROOT,
    checkpoint: CheckpointDB | None = None,
    max_workers: int = 6,
    recent_days_only: int | None = None,
) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    keys = list_s3_keys(f"{dataset_prefix}/{symbol}/")
    if recent_days_only is not None and recent_days_only > 0:
        keys = keys[-recent_days_only:]

    by_year: dict[str, list[tuple[str, str]]] = {}
    for key, _ in keys:
        m = _DAY_RE.search(key)
        if not m:
            continue
        day_str = m.group(1)
        year_str = day_str[:4]
        by_year.setdefault(year_str, []).append((day_str, key))

    total_new_rows = 0
    years_updated = 0
    for year_str in sorted(by_year):
        items = by_year[year_str]
        dst = out_root / out_subdir / f"inst={symbol}" / f"year={year_str}" / "part-00000.parquet"
        pending = [(d, k) for d, k in items if not ckpt.is_done(dataset_tag, symbol, d) or not dst.exists()]
        if not pending:
            continue

        year_rows: dict[int, dict[str, Any]] = {}
        day_statuses: list[tuple[str, int]] = []

        def _fetch(dk: tuple[str, str]) -> tuple[str, list[dict[str, Any]]]:
            d_s, s3k = dk
            zb = download_zip_bytes(s3k)
            if not zb:
                return d_s, []
            return d_s, parse_metrics_csv(read_zip_csv_text(zb))

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(_fetch, dk) for dk in pending]
            for fut in as_completed(futs):
                d_s, parsed = fut.result()
                day_statuses.append((d_s, len(parsed)))
                for r in parsed:
                    year_rows[r["timestamp_ms"]] = r

        if year_rows:
            _merge_write_year(dst, [year_rows[k] for k in sorted(year_rows)])
            years_updated += 1
            total_new_rows += len(year_rows)
        for d_s, cnt in day_statuses:
            ckpt.mark(dataset_tag, symbol, d_s, "DONE" if cnt > 0 else "SKIPPED_EMPTY", rows=cnt)

    return {"symbol": symbol, "years_updated": years_updated, "new_rows": total_new_rows, "total_s3_days": len(keys)}


def sync_all_um_metrics(symbols: list[str], *, recent_days_only: int | None = None, max_workers: int = 6) -> list[dict[str, Any]]:
    ckpt = CheckpointDB()
    out: list[dict[str, Any]] = []
    for i, sym in enumerate(symbols, 1):
        res = sync_symbol_metrics(sym, checkpoint=ckpt, max_workers=max_workers, recent_days_only=recent_days_only)
        print(f"[bv_metrics] {i}/{len(symbols)} {sym}: +{res['new_rows']} rows ({res['years_updated']} yrs)", flush=True)
        out.append(res)
    return out
