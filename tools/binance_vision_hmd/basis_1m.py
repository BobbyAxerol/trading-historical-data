"""Binance Vision UM markPrice/indexPrice/premiumIndex 1m klines (Top-20, 2020-01 -> T-1)."""

from __future__ import annotations

import csv
import io
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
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

# Hive partition keys (`inst`, `year`) are omitted from Parquet schema.
BASIS_KLINE_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("close_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
    ]
)

LANES = (
    ("mark_price_1m", "markPriceKlines"),
    ("index_price_1m", "indexPriceKlines"),
    ("premium_index_1m", "premiumIndexKlines"),
)

_PERIOD_RE = re.compile(r"(\d{4}-\d{2}(?:-\d{2})?)\.zip$")


def parse_kline_csv(csv_text: str) -> list[dict[str, Any]]:
    by_ts: dict[int, dict[str, Any]] = {}
    reader = csv.reader(io.StringIO(csv_text))
    for row in reader:
        if not row or len(row) < 7:
            continue
        first = row[0].strip()
        if not first or not first[0].isdigit():
            continue
        try:
            open_ms = int(first)
            close_ms = int(row[6].strip())
        except ValueError:
            continue
        if open_ms > 10**14:
            open_ms //= 1000
        if close_ms > 10**14:
            close_ms //= 1000
        o, h, l, c = finite_float(row[1]), finite_float(row[2]), finite_float(row[3]), finite_float(row[4])
        if o is None or h is None or l is None or c is None:
            continue
        by_ts[open_ms] = {
            "open_time_ms": open_ms,
            "close_time_ms": close_ms,
            "known_from_ms": close_ms + 1,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
        }
    return [by_ts[k] for k in sorted(by_ts)]


def _merge_write_year(dst: Path, new_rows: list[dict[str, Any]]) -> int:
    merged: dict[int, dict[str, Any]] = {}
    if dst.exists():
        with pq.ParquetFile(dst) as pf:
            for r in pf.read().to_pylist():
                merged[int(r["open_time_ms"])] = r
    for r in new_rows:
        merged[int(r["open_time_ms"])] = r
    ordered = [merged[k] for k in sorted(merged)]
    atomic_write_parquet(pa.Table.from_pylist(ordered, schema=BASIS_KLINE_SCHEMA), dst)
    return len(ordered)


def sync_lane_symbol(
    lane_name: str,
    s3_folder: str,
    symbol: str,
    *,
    out_root: Path = BV_ROOT,
    checkpoint: CheckpointDB | None = None,
    daily_only: bool = False,
    recent_days: int = 7,
    max_workers: int = 4,
) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    dataset_tag = f"um_basis_{lane_name}"
    monthly_keys = [] if daily_only else list_s3_keys(f"data/futures/um/monthly/{s3_folder}/{symbol}/1m/")
    daily_keys = list_s3_keys(f"data/futures/um/daily/{s3_folder}/{symbol}/1m/")

    covered_months = set()
    by_year: dict[str, list[tuple[str, str]]] = {}
    for k, _ in monthly_keys:
        m = _PERIOD_RE.search(k)
        if m:
            p = m.group(1)
            covered_months.add(p)
            by_year.setdefault(p[:4], []).append((p, k))

    if daily_only:
        daily_keys = daily_keys[-recent_days:]
    for k, _ in daily_keys:
        m = _PERIOD_RE.search(k)
        if not m:
            continue
        p = m.group(1)
        if p[:7] in covered_months:
            continue
        by_year.setdefault(p[:4], []).append((p, k))

    new_rows_total = 0
    years_updated = 0
    for year_str in sorted(by_year):
        dst = out_root / "um_basis_1m" / lane_name / f"inst={symbol}" / f"year={year_str}" / "part-00000.parquet"
        pending = [(p, k) for p, k in by_year[year_str] if not ckpt.is_done(dataset_tag, symbol, p) or not dst.exists()]
        if not pending:
            continue

        year_rows: dict[int, dict[str, Any]] = {}
        statuses: list[tuple[str, int]] = []

        def _fetch(pk: tuple[str, str]) -> tuple[str, list[dict[str, Any]]]:
            p, s3k = pk
            zb = download_zip_bytes(s3k)
            if not zb:
                return p, []
            return p, parse_kline_csv(read_zip_csv_text(zb))

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(_fetch, pk) for pk in pending]
            for fut in as_completed(futs):
                p, parsed = fut.result()
                statuses.append((p, len(parsed)))
                for r in parsed:
                    year_rows[r["open_time_ms"]] = r

        if year_rows:
            _merge_write_year(dst, [year_rows[k] for k in sorted(year_rows)])
            years_updated += 1
            new_rows_total += len(year_rows)
        for p, cnt in statuses:
            ckpt.mark(dataset_tag, symbol, p, "DONE" if cnt > 0 else "SKIPPED_EMPTY", rows=cnt)

    return {"lane": lane_name, "symbol": symbol, "years_updated": years_updated, "new_rows": new_rows_total}


def sync_all_um_basis(symbols: list[str], *, daily_only: bool = False, max_workers: int = 4) -> list[dict[str, Any]]:
    ckpt = CheckpointDB()
    results: list[dict[str, Any]] = []
    for i, sym in enumerate(symbols, 1):
        for lane_name, s3_folder in LANES:
            res = sync_lane_symbol(lane_name, s3_folder, sym, checkpoint=ckpt, daily_only=daily_only, max_workers=max_workers)
            results.append(res)
        print(f"[bv_basis] {i}/{len(symbols)} {sym} done", flush=True)
    return results
