"""Binance Vision COIN-M perpetuals + BTC/ETH quarterly delivery contracts (1m klines + 5m metrics)."""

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
    CORE_CM_PERPS,
    CheckpointDB,
    atomic_write_parquet,
    download_zip_bytes,
    finite_float,
    list_s3_common_prefixes,
    list_s3_keys,
    read_zip_csv_text,
)
from .metrics_5m import sync_symbol_metrics

# Hive partition keys (`inst`, `year`) omitted from Parquet schema.
CM_KLINE_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("close_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume_contracts", pa.float64()),
        ("volume_base", pa.float64()),
        ("trade_count", pa.int64()),
        ("taker_buy_contracts", pa.float64()),
        ("taker_buy_base", pa.float64()),
    ]
)

_PERIOD_RE = re.compile(r"(\d{4}-\d{2}(?:-\d{2})?)\.zip$")
_QUARTERLY_RE = re.compile(r"^(BTCUSD|ETHUSD)_(\d{6})$")


def parse_cm_kline_csv(csv_text: str) -> list[dict[str, Any]]:
    by_ts: dict[int, dict[str, Any]] = {}
    reader = csv.reader(io.StringIO(csv_text))
    for r in reader:
        if not r or len(r) < 11:
            continue
        first = r[0].strip()
        if not first or not first[0].isdigit():
            continue
        try:
            open_ms = int(first)
            close_ms = int(r[6].strip())
            trades = int(float(r[8].strip()))
        except ValueError:
            continue
        o, h, l, c = finite_float(r[1]), finite_float(r[2]), finite_float(r[3]), finite_float(r[4])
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
            "volume_contracts": finite_float(r[5]),
            "volume_base": finite_float(r[7]),
            "trade_count": trades,
            "taker_buy_contracts": finite_float(r[9]),
            "taker_buy_base": finite_float(r[10]),
        }
    return [by_ts[k] for k in sorted(by_ts)]


def discover_cm_symbols() -> tuple[list[str], list[str]]:
    prefixes = list_s3_common_prefixes("data/futures/cm/monthly/klines/")
    all_syms = [p.rstrip("/").rsplit("/", 1)[-1] for p in prefixes]
    perps = [s for s in CORE_CM_PERPS if s in all_syms]
    quarterlies = sorted(s for s in all_syms if _QUARTERLY_RE.match(s))
    return perps, quarterlies


def _sync_cm_klines_symbol(symbol: str, *, checkpoint: CheckpointDB, daily_only: bool = False, max_workers: int = 4) -> dict[str, Any]:
    tag = "cm_klines_1m"
    monthly = [] if daily_only else list_s3_keys(f"data/futures/cm/monthly/klines/{symbol}/1m/")
    daily = list_s3_keys(f"data/futures/cm/daily/klines/{symbol}/1m/")
    covered = set()
    by_year: dict[str, list[tuple[str, str]]] = {}
    for k, _ in monthly:
        m = _PERIOD_RE.search(k)
        if m:
            p = m.group(1)
            covered.add(p)
            by_year.setdefault(p[:4], []).append((p, k))
    if daily_only:
        daily = daily[-7:]
    for k, _ in daily:
        m = _PERIOD_RE.search(k)
        if m:
            p = m.group(1)
            if p[:7] not in covered:
                by_year.setdefault(p[:4], []).append((p, k))

    new_rows = 0
    for yr in sorted(by_year):
        dst = BV_ROOT / "cm_futures/klines_1m" / f"inst={symbol}" / f"year={yr}" / "part-00000.parquet"
        pending = [(p, k) for p, k in by_year[yr] if not checkpoint.is_done(tag, symbol, p) or not dst.exists()]
        if not pending:
            continue
        yr_map: dict[int, dict[str, Any]] = {}
        statuses: list[tuple[str, int]] = []

        def _fetch(pk: tuple[str, str]) -> tuple[str, list[dict[str, Any]]]:
            p, s3k = pk
            zb = download_zip_bytes(s3k)
            if not zb:
                return p, []
            return p, parse_cm_kline_csv(read_zip_csv_text(zb))

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            for fut in as_completed([pool.submit(_fetch, pk) for pk in pending]):
                p, parsed = fut.result()
                statuses.append((p, len(parsed)))
                for r in parsed:
                    yr_map[r["open_time_ms"]] = r

        if yr_map:
            merged: dict[int, dict[str, Any]] = {}
            if dst.exists():
                with pq.ParquetFile(dst) as pf:
                    for r in pf.read().to_pylist():
                        merged[int(r["open_time_ms"])] = r
            merged.update(yr_map)
            ordered = [merged[k] for k in sorted(merged)]
            atomic_write_parquet(pa.Table.from_pylist(ordered, schema=CM_KLINE_SCHEMA), dst)
            new_rows += len(yr_map)
        for p, cnt in statuses:
            checkpoint.mark(tag, symbol, p, "DONE" if cnt > 0 else "SKIPPED_EMPTY", rows=cnt)
    return {"symbol": symbol, "new_rows": new_rows}


def sync_all_coinm(*, daily_only: bool = False) -> dict[str, Any]:
    ckpt = CheckpointDB()
    perps, quarterlies = discover_cm_symbols()
    if daily_only:
        quarterlies = quarterlies[-6:]
    print(f"[bv_coinm] perps={len(perps)} quarterlies={len(quarterlies)}", flush=True)

    kline_results = []
    for sym in perps + quarterlies:
        kline_results.append(_sync_cm_klines_symbol(sym, checkpoint=ckpt, daily_only=daily_only))

    metrics_results = []
    for sym in perps:
        res = sync_symbol_metrics(
            sym,
            dataset_prefix="data/futures/cm/daily/metrics",
            out_subdir="cm_futures/metrics_5m",
            dataset_tag="cm_metrics_5m",
            checkpoint=ckpt,
            recent_days_only=7 if daily_only else None,
        )
        metrics_results.append(res)
    return {"perps": perps, "quarterlies_count": len(quarterlies), "klines_new_rows": sum(r["new_rows"] for r in kline_results), "metrics_new_rows": sum(r["new_rows"] for r in metrics_results)}
