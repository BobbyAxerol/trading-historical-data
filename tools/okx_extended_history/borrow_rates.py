"""OKX Savings/Borrow public 1h interest rate history (24 currencies, 2021/2022 -> present)."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import requests

from .common import (
    BORROW_ROOT,
    CHECKPOINT_PATH,
    OkxHttpSession,
    check_disk_floor,
    finite_float,
    init_checkpoint,
    int_or_none,
    overlap_merge_parquet,
)

# Strictly omits Hive partition keys: ccy, year.
BORROW_1H_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("borrow_rate_annual", pa.float64()),
        ("lending_rate_annual", pa.float64()),
        ("lending_amt", pa.float64()),
        ("rate_role", pa.string()),
        ("native_rate_basis", pa.string()),
        ("product_scope", pa.string()),
    ]
)

BORROW_CURRENCIES: tuple[str, ...] = (
    # Stablecoins (2)
    "USDT",
    "USDC",
    # Core-9 (9)
    "BTC",
    "ETH",
    "SOL",
    "BNB",
    "DOGE",
    "XRP",
    "ADA",
    "AVAX",
    "LINK",
    # Top-liquidity Alts / DeFi (13)
    "SUI",
    "LTC",
    "BCH",
    "DOT",
    "UNI",
    "AAVE",
    "ARB",
    "OP",
    "NEAR",
    "APT",
    "TON",
    "HYPE",
    "OKB",
)


def _is_backfilled(ccy: str, ckpt_path: Path) -> bool:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        return db.execute("SELECT 1 FROM borrow_backfilled WHERE ccy=?", (ccy,)).fetchone() is not None


def _mark_backfilled(ccy: str, rows: int, first_ms: int | None, last_ms: int | None, ckpt_path: Path) -> None:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        db.execute(
            "INSERT INTO borrow_backfilled (ccy, rows, first_ms, last_ms, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(ccy) DO UPDATE SET rows=excluded.rows, first_ms=excluded.first_ms, "
            "last_ms=excluded.last_ms, updated_at=excluded.updated_at",
            (ccy, int(rows), first_ms, last_ms, datetime.now(timezone.utc).isoformat()),
        )
        db.commit()


def parse_lending_rows(raw_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in raw_items:
        ts = int_or_none(item.get("ts"))
        if ts is None:
            continue
        b_rate = finite_float(item.get("rate"))
        l_rate = finite_float(item.get("lendingRate"))
        if b_rate is None and l_rate is None:
            continue
        out.append(
            {
                "timestamp_ms": ts,
                "known_from_ms": ts,  # matches okx_core_history_v1 borrow convention
                "borrow_rate_annual": b_rate,
                "lending_rate_annual": l_rate,
                "lending_amt": finite_float(item.get("amt")),
                "rate_role": "public_borrow",
                "native_rate_basis": "ANNUAL",
                "product_scope": "public_savings_borrow_reference",
            }
        )
    return out


def sync_borrow_rates(
    *,
    daily: bool = False,
    currencies: tuple[str, ...] = BORROW_CURRENCIES,
    out_root: Path = BORROW_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    http: OkxHttpSession | None = None,
) -> dict[str, Any]:
    check_disk_floor()
    init_checkpoint(ckpt_path)
    client = http or OkxHttpSession(requests_per_second=3.5)
    summary: dict[str, Any] = {"currencies": {}, "total_rows_fetched": 0}
    max_pages = 1 if daily else 700  # 700 * 100h = 70,000h (~8 years)

    for ccy in currencies:
        if not daily and _is_backfilled(ccy, ckpt_path):
            summary["currencies"][ccy] = {"skipped": "already_backfilled"}
            continue
        by_ts: dict[int, dict[str, Any]] = {}
        after: str | None = None
        unsupported_ccy = False
        for _ in range(max_pages):
            params: dict[str, Any] = {"ccy": ccy, "limit": "100"}
            if after is not None:
                params["after"] = after
            try:
                j = client.get_json("/api/v5/finance/savings/lending-rate-history", params)
            except requests.HTTPError as exc:
                resp = exc.response
                if resp is not None and resp.status_code == 400 and '"51000"' in (resp.text or ""):
                    unsupported_ccy = True
                    print(f"[okx_ext.borrow] {ccy}: unsupported by OKX lending-rate-history (HTTP 400 code=51000), skipping", flush=True)
                    break
                raise
            items = j.get("data") or []
            if not items:
                break
            parsed = parse_lending_rows(items)
            oldest_ms: int | None = None
            added = 0
            for r in parsed:
                ts = int(r["timestamp_ms"])
                if ts not in by_ts:
                    by_ts[ts] = r
                    added += 1
                oldest_ms = ts if oldest_ms is None else min(oldest_ms, ts)
            if oldest_ms is None or added == 0:
                break
            if after is not None and oldest_ms >= int(after):
                break
            after = str(oldest_ms)

        rows = [by_ts[k] for k in sorted(by_ts)]
        if rows:
            by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for r in rows:
                yr = datetime.fromtimestamp(int(r["timestamp_ms"]) / 1000.0, tz=timezone.utc).year
                by_year[yr].append(r)
            for yr, yr_rows in sorted(by_year.items()):
                dst = out_root / f"ccy={ccy}" / f"year={yr:04d}" / "part-00000.parquet"
                overlap_merge_parquet(
                    dst,
                    yr_rows,
                    BORROW_1H_SCHEMA,
                    ts_col="timestamp_ms",
                    key_fn=lambda r: int(r["timestamp_ms"]),
                    sort_cols=[("timestamp_ms", "ascending")],
                )
            if not daily:
                _mark_backfilled(ccy, len(rows), rows[0]["timestamp_ms"], rows[-1]["timestamp_ms"], ckpt_path)
            summary["currencies"][ccy] = {"rows": len(rows), "first_ms": rows[0]["timestamp_ms"], "last_ms": rows[-1]["timestamp_ms"]}
            summary["total_rows_fetched"] += len(rows)
            print(f"[okx_ext.borrow] {ccy}: rows={len(rows):,} first_ms={rows[0]['timestamp_ms']} last_ms={rows[-1]['timestamp_ms']}", flush=True)
        else:
            if not daily:
                _mark_backfilled(ccy, 0, None, None, ckpt_path)
            summary["currencies"][ccy] = {"rows": 0, **({"skipped": "unsupported_ccy_51000"} if unsupported_ccy else {})}
            if not unsupported_ccy:
                print(f"[okx_ext.borrow] {ccy}: 0 rows", flush=True)

    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OKX Borrow/Lending rates 1h sync (24 currencies)")
    p.add_argument("--daily", action="store_true")
    args = p.parse_args(argv)
    print(json.dumps(sync_borrow_rates(daily=args.daily), indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
