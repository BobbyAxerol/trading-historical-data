"""Binance Vision full-universe fundingRate (UM + CM), bridging post-2026-06 CM gap via DAPI."""

from __future__ import annotations

import csv
import io
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from .common import (
    BV_ROOT,
    CheckpointDB,
    atomic_write_parquet,
    download_zip_bytes,
    finite_float,
    list_s3_common_prefixes,
    list_s3_keys,
    read_zip_csv_text,
)

# Hive partition keys (`market`, `year`) omitted from Parquet schema.
FUNDING_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("calc_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("funding_interval_hours", pa.int32()),
        ("last_funding_rate", pa.float64()),
        ("source", pa.string()),
    ]
)

_YM_RE = re.compile(r"(\d{4}-\d{2})\.zip$")


def parse_funding_csv(csv_text: str, symbol: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    reader = csv.reader(io.StringIO(csv_text))
    for r in reader:
        if not r or len(r) < 3:
            continue
        first = r[0].strip()
        if not first or not first[0].isdigit():
            continue
        try:
            calc_ms = int(first)
            interval_h = int(float(r[1].strip())) if r[1].strip() else 8
        except ValueError:
            continue
        rate = finite_float(r[2])
        if rate is None:
            continue
        rows.append(
            {
                "symbol": symbol,
                "calc_time_ms": calc_ms,
                "known_from_ms": calc_ms,
                "funding_interval_hours": interval_h,
                "last_funding_rate": rate,
                "source": "binance_vision_s3",
            }
        )
    return rows


def _fetch_rest_funding(market: str, symbol: str, start_ms: int, sess: requests.Session) -> list[dict[str, Any]]:
    base = "https://fapi.binance.com/fapi/v1/fundingRate" if market == "um" else "https://dapi.binance.com/dapi/v1/fundingRate"
    out: list[dict[str, Any]] = []
    cur = start_ms
    for _ in range(10):
        time.sleep(0.18)
        resp = sess.get(base, params={"symbol": symbol, "startTime": cur, "limit": 1000}, timeout=15)
        if resp.status_code != 200:
            break
        data = resp.json()
        if not isinstance(data, list) or not data:
            break
        last_t = cur
        for item in data:
            t = int(item["fundingTime"])
            rate = finite_float(item.get("fundingRate"))
            if rate is None:
                continue
            out.append(
                {
                    "symbol": symbol,
                    "calc_time_ms": t,
                    "known_from_ms": t,
                    "funding_interval_hours": 8,
                    "last_funding_rate": rate,
                    "source": f"binance_{market}_rest",
                }
            )
            last_t = max(last_t, t)
        if len(data) < 1000 or last_t <= cur:
            break
        cur = last_t + 1
    return out


def _write_market_funding(market: str, by_year: dict[str, dict[tuple[str, int], dict[str, Any]]], out_root: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    for yr, new_map in sorted(by_year.items()):
        if not new_map:
            continue
        dst = out_root / "funding_rates" / f"market={market}" / f"year={yr}" / "part-00000.parquet"
        merged: dict[tuple[str, int], dict[str, Any]] = {}
        if dst.exists():
            with pq.ParquetFile(dst) as pf:
                for r in pf.read().to_pylist():
                    merged[(str(r["symbol"]), int(r["calc_time_ms"]))] = r
        merged.update(new_map)
        ordered = [merged[k] for k in sorted(merged)]
        atomic_write_parquet(pa.Table.from_pylist(ordered, schema=FUNDING_SCHEMA), dst)
        counts[yr] = len(ordered)
    return counts


def sync_market_funding(
    market: str,
    *,
    out_root: Path = BV_ROOT,
    bridge_rest: bool = True,
    max_workers: int = 8,
    checkpoint: CheckpointDB | None = None,
) -> dict[str, Any]:
    ckpt = checkpoint or CheckpointDB()
    tag = f"funding_{market}"
    prefixes = list_s3_common_prefixes(f"data/futures/{market}/monthly/fundingRate/")
    symbols = [p.rstrip("/").rsplit("/", 1)[-1] for p in prefixes]
    print(f"[bv_funding] {market}: discovered {len(symbols)} symbols on S3", flush=True)

    # List S3 keys for all symbols in parallel
    all_keys: list[tuple[str, str]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(list_s3_keys, f"data/futures/{market}/monthly/fundingRate/{sym}/"): sym for sym in symbols}
        for fut in as_completed(futs):
            sym = futs[fut]
            for k, _ in fut.result():
                all_keys.append((sym, k))

    pending: list[tuple[str, str, str]] = []
    latest_ms_by_sym: dict[str, int] = {}
    for sym, k in all_keys:
        m = _YM_RE.search(k)
        if not m:
            continue
        ym = m.group(1)
        if not ckpt.is_done(tag, sym, ym):
            pending.append((sym, ym, k))
        # track approximate month boundary for REST tail
        yr, mo = int(ym[:4]), int(ym[5:7])
        end_m = int(datetime(yr + (1 if mo == 12 else 0), 1 if mo == 12 else mo + 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        latest_ms_by_sym[sym] = max(latest_ms_by_sym.get(sym, 0), end_m)

    by_year: dict[str, dict[tuple[str, int], dict[str, Any]]] = {}
    statuses: list[tuple[str, str, int]] = []
    if pending:
        print(f"[bv_funding] {market}: downloading {len(pending)} monthly zips...", flush=True)

        def _dl(item: tuple[str, str, str]) -> tuple[str, str, list[dict[str, Any]]]:
            sym, ym, s3k = item
            zb = download_zip_bytes(s3k)
            if not zb:
                return sym, ym, []
            return sym, ym, parse_funding_csv(read_zip_csv_text(zb), sym)

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(_dl, it) for it in pending]
            for fut in as_completed(futs):
                sym, ym, parsed = fut.result()
                statuses.append((sym, ym, len(parsed)))
                for r in parsed:
                    yr = datetime.fromtimestamp(r["calc_time_ms"] / 1000.0, tz=timezone.utc).strftime("%Y")
                    by_year.setdefault(yr, {})[(r["symbol"], r["calc_time_ms"])] = r

    rest_rows = 0
    if bridge_rest:
        sess = requests.Session()
        sess.headers["User-Agent"] = "primus-hmd-binance-vision/1.0"
        now_ms = int(time.time() * 1000)
        # Bridge all CM symbols (post-2026-06 S3 gap) and active UM symbols (current month tail)
        info_url = "https://fapi.binance.com/fapi/v1/exchangeInfo" if market == "um" else "https://dapi.binance.com/dapi/v1/exchangeInfo"
        info = sess.get(info_url, timeout=20).json()
        live_syms = {
            s["symbol"]
            for s in info.get("symbols", [])
            if s.get("contractType") == "PERPETUAL" and (s.get("status") == "TRADING" or s.get("contractStatus") == "TRADING")
        }
        bridge_targets = sorted(live_syms)
        cutoff_ms = now_ms - 45 * 86_400_000 if market == "um" else int(datetime(2026, 6, 1, tzinfo=timezone.utc).timestamp() * 1000)
        print(f"[bv_funding] {market}: bridging REST tail for {len(bridge_targets)} live perps...", flush=True)
        for sym in bridge_targets:
            start_ms = max(cutoff_ms, latest_ms_by_sym.get(sym, cutoff_ms) - 86_400_000) if market == "um" else min(cutoff_ms, latest_ms_by_sym.get(sym, cutoff_ms))
            rows = _fetch_rest_funding(market, sym, start_ms, sess)
            rest_rows += len(rows)
            for r in rows:
                yr = datetime.fromtimestamp(r["calc_time_ms"] / 1000.0, tz=timezone.utc).strftime("%Y")
                by_year.setdefault(yr, {})[(r["symbol"], r["calc_time_ms"])] = r

    counts = _write_market_funding(market, by_year, out_root)
    for sym, ym, cnt in statuses:
        ckpt.mark(tag, sym, ym, "DONE" if cnt > 0 else "SKIPPED_EMPTY", rows=cnt)

    return {"market": market, "symbols": len(symbols), "zips_downloaded": len(pending), "rest_rows": rest_rows, "years": counts}


def sync_all_funding(*, bridge_rest: bool = True) -> dict[str, Any]:
    ckpt = CheckpointDB()
    return {
        "um": sync_market_funding("um", bridge_rest=bridge_rest, checkpoint=ckpt),
        "cm": sync_market_funding("cm", bridge_rest=bridge_rest, checkpoint=ckpt),
    }
