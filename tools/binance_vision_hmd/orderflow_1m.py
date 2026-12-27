"""Binance Vision aggTrades -> 1m orderflow feature bars (Core-9, stream-aggregate-and-delete)."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import zipfile
from contextlib import closing
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    BV_ROOT,
    CORE9_UM,
    STATE_ROOT,
    CheckpointDB,
    atomic_write_parquet,
    check_disk_floor,
    download_zip_to_file,
    list_s3_keys,
)

TMP_AGG_DIR = STATE_ROOT / "tmp_agg"
_YM_RE = re.compile(r"(\d{4})-(\d{2})\.zip$")
_YMD_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})\.zip$")

# Hive partition keys (`inst`, `year`, `month`) omitted from Parquet schema.
ORDERFLOW_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("trade_count", pa.int64()),
        ("buy_trade_count", pa.int64()),
        ("sell_trade_count", pa.int64()),
        ("total_qty", pa.float64()),
        ("buy_qty", pa.float64()),
        ("sell_qty", pa.float64()),
        ("cvd_qty", pa.float64()),
        ("total_quote", pa.float64()),
        ("buy_quote", pa.float64()),
        ("sell_quote", pa.float64()),
        ("cvd_quote", pa.float64()),
        ("abs_imbalance_quote", pa.float64()),
        ("vwap", pa.float64()),
        ("open_px", pa.float64()),
        ("high_px", pa.float64()),
        ("low_px", pa.float64()),
        ("close_px", pa.float64()),
        ("large_threshold_usd", pa.float64()),
        ("large_trade_count", pa.int64()),
        ("large_buy_quote", pa.float64()),
        ("large_sell_quote", pa.float64()),
    ]
)


def large_threshold_for(symbol: str) -> float:
    return 50_000.0 if symbol in ("BTCUSDT", "ETHUSDT") else 10_000.0


def _detect_csv_has_header(csv_path: Path) -> bool:
    with csv_path.open("r", encoding="utf-8", errors="ignore") as fh:
        first = fh.readline().strip()
    return bool(first) and not first[0].isdigit()


def aggregate_aggtrades_csv(csv_path: Path, *, large_threshold_usd: float) -> pa.Table:
    """Aggregate one Binance aggTrades CSV into 1m orderflow feature bars using DuckDB.

    Binance aggTrades polarity:
      is_buyer_maker = true  -> buyer was maker -> taker was SELLER (sell)
      is_buyer_maker = false -> buyer was taker -> taker was BUYER  (buy)
    """
    has_header = _detect_csv_has_header(csv_path)
    tmp_dir = csv_path.parent / "duck_tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    with closing(duckdb.connect()) as con:
        con.execute("SET threads=2; SET memory_limit='1400MB'; SET preserve_insertion_order=false;")
        con.execute(f"SET temp_directory='{tmp_dir.as_posix()}';")
        cols_spec = "{'agg_id':'BIGINT','price':'DOUBLE','qty':'DOUBLE','first_id':'BIGINT','last_id':'BIGINT','transact_time':'BIGINT','is_buyer_maker':'VARCHAR'}"
        sql = f"""
        WITH raw AS (
            SELECT
                price,
                qty,
                price * qty AS quote_val,
                CASE WHEN transact_time > 100000000000000 THEN transact_time // 1000 ELSE transact_time END AS ts_ms,
                lower(trim(is_buyer_maker)) IN ('true', 't', '1') AS is_sell
            FROM read_csv(
                ?,
                header={str(has_header).lower()},
                columns={cols_spec},
                ignore_errors=false
            )
            WHERE price > 0 AND qty > 0
        ),
        bucketed AS (
            SELECT
                (ts_ms // 60000) * 60000 AS open_time_ms,
                ts_ms,
                price,
                qty,
                quote_val,
                is_sell,
                quote_val >= ? AS is_large
            FROM raw
        )
        SELECT
            CAST(open_time_ms AS BIGINT) AS open_time_ms,
            CAST(open_time_ms + 60000 AS BIGINT) AS known_from_ms,
            CAST(count(*) AS BIGINT) AS trade_count,
            CAST(count(*) FILTER (WHERE NOT is_sell) AS BIGINT) AS buy_trade_count,
            CAST(count(*) FILTER (WHERE is_sell) AS BIGINT) AS sell_trade_count,
            CAST(sum(qty) AS DOUBLE) AS total_qty,
            CAST(coalesce(sum(qty) FILTER (WHERE NOT is_sell), 0.0) AS DOUBLE) AS buy_qty,
            CAST(coalesce(sum(qty) FILTER (WHERE is_sell), 0.0) AS DOUBLE) AS sell_qty,
            CAST(coalesce(sum(qty) FILTER (WHERE NOT is_sell), 0.0) - coalesce(sum(qty) FILTER (WHERE is_sell), 0.0) AS DOUBLE) AS cvd_qty,
            CAST(sum(quote_val) AS DOUBLE) AS total_quote,
            CAST(coalesce(sum(quote_val) FILTER (WHERE NOT is_sell), 0.0) AS DOUBLE) AS buy_quote,
            CAST(coalesce(sum(quote_val) FILTER (WHERE is_sell), 0.0) AS DOUBLE) AS sell_quote,
            CAST(coalesce(sum(quote_val) FILTER (WHERE NOT is_sell), 0.0) - coalesce(sum(quote_val) FILTER (WHERE is_sell), 0.0) AS DOUBLE) AS cvd_quote,
            CAST(abs(coalesce(sum(quote_val) FILTER (WHERE NOT is_sell), 0.0) - coalesce(sum(quote_val) FILTER (WHERE is_sell), 0.0)) AS DOUBLE) AS abs_imbalance_quote,
            CAST(sum(quote_val) / nullif(sum(qty), 0.0) AS DOUBLE) AS vwap,
            CAST(arg_min(price, ts_ms) AS DOUBLE) AS open_px,
            CAST(max(price) AS DOUBLE) AS high_px,
            CAST(min(price) AS DOUBLE) AS low_px,
            CAST(arg_max(price, ts_ms) AS DOUBLE) AS close_px,
            CAST(? AS DOUBLE) AS large_threshold_usd,
            CAST(count(*) FILTER (WHERE is_large) AS BIGINT) AS large_trade_count,
            CAST(coalesce(sum(quote_val) FILTER (WHERE is_large AND NOT is_sell), 0.0) AS DOUBLE) AS large_buy_quote,
            CAST(coalesce(sum(quote_val) FILTER (WHERE is_large AND is_sell), 0.0) AS DOUBLE) AS large_sell_quote
        FROM bucketed
        GROUP BY open_time_ms
        ORDER BY open_time_ms
        """
        tbl = con.execute(sql, [str(csv_path), float(large_threshold_usd), float(large_threshold_usd)]).to_arrow_table()
    # Cast cleanly to exact target schema
    return tbl.cast(ORDERFLOW_SCHEMA)


def _validate_orderflow_table(tbl: pa.Table) -> None:
    if tbl.num_rows == 0:
        raise ValueError("empty orderflow table")
    rows = tbl.to_pylist()
    prev_t = -1
    for r in rows:
        t = int(r["open_time_ms"])
        if t <= prev_t or t % 60_000 != 0:
            raise ValueError(f"invalid open_time_ms ordering/grid: {t} after {prev_t}")
        prev_t = t
        if r["vwap"] is None or r["vwap"] <= 0:
            raise ValueError(f"invalid vwap at {t}: {r['vwap']}")
        if abs((r["buy_qty"] + r["sell_qty"]) - r["total_qty"]) > max(1e-6, 1e-6 * r["total_qty"]):
            raise ValueError(f"qty conservation mismatch at {t}")


def _extract_period_from_key(s3_key: str, *, is_daily: bool = False) -> str | None:
    fname = s3_key.rsplit("/", 1)[-1]
    if is_daily:
        m = _YMD_RE.search(fname)
        return m.group(0)[:-4] if m else None
    m = _YM_RE.search(fname)
    if m:
        return f"{m.group(1)}-{m.group(2)}"
    # Handle Spark-named monthly files (e.g., part-00000-....zip) using parent directory listing order fallback
    return None


def _process_zip_to_month_parquet(
    s3_key: str,
    symbol: str,
    period_ym: str,
    *,
    out_root: Path,
    tmp_dir: Path,
    merge_existing: bool = False,
) -> tuple[int, int]:
    """Download 1 zip, aggregate into ORDERFLOW_SCHEMA, write atomically, unlink zip+csv immediately."""
    check_disk_floor()
    tmp_dir.mkdir(parents=True, exist_ok=True)
    zip_path = tmp_dir / f"{symbol}-{period_ym}-{os.getpid()}.zip"
    csv_path: Path | None = None
    try:
        got = download_zip_to_file(s3_key, zip_path)
        if got is None:
            return 0, 0
        with zipfile.ZipFile(zip_path) as zf:
            csv_names = [n for n in zf.namelist() if n.endswith(".csv")] or zf.namelist()
            target_member = csv_names[0]
            csv_path = tmp_dir / f"{symbol}-{period_ym}-{os.getpid()}.csv"
            with zf.open(target_member) as src, csv_path.open("wb") as dst_fh:
                while True:
                    chunk = src.read(4 * 1024 * 1024)
                    if not chunk:
                        break
                    dst_fh.write(chunk)
        # Drop zip immediately before DuckDB runs to minimize peak temp disk!
        zip_path.unlink(missing_ok=True)

        tbl = aggregate_aggtrades_csv(csv_path, large_threshold_usd=large_threshold_for(symbol))
        _validate_orderflow_table(tbl)
        csv_path.unlink(missing_ok=True)
        csv_path = None

        yr, mo = period_ym.split("-")
        dst = out_root / "um_orderflow_1m" / f"inst={symbol}" / f"year={yr}" / f"month={mo}" / "part-00000.parquet"
        if merge_existing and dst.exists():
            with pq.ParquetFile(dst) as pf:
                old_rows = pf.read().to_pylist()
            merged = {int(r["open_time_ms"]): r for r in old_rows}
            for r in tbl.to_pylist():
                merged[int(r["open_time_ms"])] = r
            tbl = pa.Table.from_pylist([merged[k] for k in sorted(merged)], schema=ORDERFLOW_SCHEMA)
        nbytes = atomic_write_parquet(tbl, dst)
        return tbl.num_rows, nbytes
    finally:
        zip_path.unlink(missing_ok=True)
        if csv_path is not None:
            csv_path.unlink(missing_ok=True)
        duck_tmp = tmp_dir / "duck_tmp"
        if duck_tmp.exists():
            for p in duck_tmp.glob("*"):
                if p.is_file():
                    p.unlink(missing_ok=True)


def _infer_spark_month(s3_key: str) -> str | None:
    """Peek first timestamp inside a Spark-named zip using HTTP Range or full key fallback."""
    return None


def sync_symbol_orderflow(
    symbol: str,
    *,
    out_root: Path = BV_ROOT,
    tmp_dir: Path = TMP_AGG_DIR,
    checkpoint: CheckpointDB | None = None,
    only_months: set[str] | None = None,
    daily_only: bool = False,
    recent_days: int = 5,
) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    tag = "um_orderflow_1m"
    processed = 0
    total_rows = 0
    skipped_spark = 0

    if not daily_only:
        monthly_keys = list_s3_keys(f"data/futures/um/monthly/aggTrades/{symbol}/")
        for s3_key, _ in monthly_keys:
            period_ym = _extract_period_from_key(s3_key, is_daily=False)
            if period_ym is None:
                # Spark-named monthly part file (e.g. BTCUSDT part-00000-...zip): peek first row's month after download
                if only_months is not None:
                    continue
                if ckpt.is_done(tag, symbol, f"spark:{s3_key.rsplit('/', 1)[-1]}"):
                    continue
                skipped_spark += 1
                continue
            if only_months is not None and period_ym not in only_months:
                continue
            yr, mo = period_ym.split("-")
            dst = out_root / "um_orderflow_1m" / f"inst={symbol}" / f"year={yr}" / f"month={mo}" / "part-00000.parquet"
            if ckpt.is_done(tag, symbol, period_ym) and dst.exists():
                continue
            print(f"[bv_orderflow] {symbol} {period_ym} aggregating...", flush=True)
            rows, nbytes = _process_zip_to_month_parquet(
                s3_key, symbol, period_ym, out_root=out_root, tmp_dir=tmp_dir, merge_existing=False
            )
            ckpt.mark(tag, symbol, period_ym, "DONE" if rows > 0 else "SKIPPED_EMPTY", rows=rows, size_bytes=nbytes)
            processed += 1
            total_rows += rows
            print(f"[bv_orderflow] {symbol} {period_ym}: {rows} 1m bars, {nbytes/1024:.1f} KiB", flush=True)

    if only_months is None:
        daily_keys = list_s3_keys(f"data/futures/um/daily/aggTrades/{symbol}/")
        if daily_only:
            daily_keys = daily_keys[-recent_days:]
        for s3_key, _ in daily_keys:
            ymd = _extract_period_from_key(s3_key, is_daily=True)
            if not ymd:
                continue
            ym = ymd[:7]
            if not daily_only and ckpt.is_done(tag, symbol, ym):
                continue
            if ckpt.is_done(tag, symbol, ymd):
                continue
            rows, nbytes = _process_zip_to_month_parquet(
                s3_key, symbol, ym, out_root=out_root, tmp_dir=tmp_dir, merge_existing=True
            )
            ckpt.mark(tag, symbol, ymd, "DONE" if rows > 0 else "SKIPPED_EMPTY", rows=rows, size_bytes=nbytes)
            processed += 1
            total_rows += rows

    return {"symbol": symbol, "processed": processed, "rows_written": total_rows, "skipped_spark_files": skipped_spark}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Binance Vision aggTrades -> 1m orderflow feature bars")
    parser.add_argument("--symbols", nargs="*", default=list(CORE9_UM))
    parser.add_argument("--month", default=None, help="Process only one YYYY-MM month (smoke test)")
    parser.add_argument("--daily", action="store_true", help="Process only recent daily aggTrades")
    parser.add_argument("--recent-days", type=int, default=5)
    args = parser.parse_args(argv)

    only = {args.month} if args.month else None
    results = []
    for sym in args.symbols:
        results.append(
            sync_symbol_orderflow(sym, only_months=only, daily_only=args.daily, recent_days=args.recent_days)
        )
    print(json.dumps(results, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
