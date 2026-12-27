"""Deribit USDC linear options expansion: instruments, historical trades, 5m snapshot, and live 5m chain.

Separate from BTC/ETH coin-settled `instruments.parquet` and `trades_sync.py` so BTC/ETH loaders
remain 100% pure and unchanged. Hive partition keys (`currency`, `year`, `date`) are omitted from
every Parquet schema.
"""

from __future__ import annotations

import argparse
import gc
import json
import math
import re
import sqlite3
import sys
import time
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from tools.deribit_options_live.common import (
    HISTORY_BASE_URL,
    LIVE_BASE_URL,
    PHYSICAL_STORAGE,
    STATE_ROOT,
    DeribitPublicSession,
    atomic_write_json,
    atomic_write_parquet,
)
from tools.macro_onchain_live.common import check_disk_floor

DAY_MS = 86_400_000
INTERVAL_5M_MS = 300_000
USDC_FLOOR_DAY = date(2024, 11, 21)
USDC_CKPT_PATH = STATE_ROOT / "usdc_sync.sqlite"

_USDC_OPT_RE = re.compile(r"^([A-Z0-9]+)_USDC-(\d{1,2}[A-Z]{3}\d{2})-([0-9.]+(?:D[0-9]+)?)-([CP])$")

USDC_INST_SCHEMA = pa.schema(
    [
        ("instrument_name", pa.string()),
        ("base_currency", pa.string()),
        ("quote_currency", pa.string()),
        ("expiry_timestamp_ms", pa.int64()),
        ("creation_timestamp_ms", pa.int64()),
        ("strike", pa.float64()),
        ("option_type", pa.int8()),
        ("contract_size", pa.float64()),
        ("tick_size", pa.float64()),
        ("is_expired", pa.bool_()),
    ]
)

USDC_TRADE_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("base_currency", pa.string()),
        ("trade_id", pa.string()),
        ("trade_seq", pa.int64()),
        ("direction", pa.int8()),
        ("price", pa.float64()),
        ("amount", pa.float64()),
        ("iv", pa.float64()),
        ("index_price", pa.float64()),
        ("mark_price", pa.float64()),
        ("block_trade_id", pa.string()),
        ("liquidation", pa.string()),
    ]
)

USDC_SNAP5M_SCHEMA = pa.schema(
    [
        ("bucket_ts_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("base_currency", pa.string()),
        ("trade_count", pa.int64()),
        ("volume_base", pa.float64()),
        ("volume_usdc", pa.float64()),
        ("open_px", pa.float64()),
        ("high_px", pa.float64()),
        ("low_px", pa.float64()),
        ("close_px", pa.float64()),
        ("vwap_px", pa.float64()),
        ("last_iv", pa.float64()),
        ("last_index_price", pa.float64()),
        ("last_mark_price", pa.float64()),
        ("block_trade_count", pa.int64()),
    ]
)

USDC_CHAIN5M_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_at_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("base_currency", pa.string()),
        ("expiry_date", pa.string()),
        ("strike", pa.float64()),
        ("option_type", pa.int8()),
        ("bid_price", pa.float64()),
        ("ask_price", pa.float64()),
        ("mid_price", pa.float64()),
        ("mark_price", pa.float64()),
        ("last_price", pa.float64()),
        ("mark_iv", pa.float64()),
        ("underlying_price", pa.float64()),
        ("open_interest", pa.float64()),
        ("volume_24h", pa.float64()),
        ("volume_usd_24h", pa.float64()),
    ]
)


def _f(v: Any) -> float | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def parse_usdc_option_name(name: str) -> tuple[str, str, float, int] | None:
    m = _USDC_OPT_RE.match(name.upper())
    if not m:
        return None
    base, ddmmmyy, strike_s, cp = m.groups()
    try:
        exp_iso = datetime.strptime(ddmmmyy, "%d%b%y").strftime("%Y-%m-%d")
    except ValueError:
        return None
    strike = float(strike_s.replace("D", "."))
    return base, exp_iso, strike, 1 if cp == "C" else -1


def _init_ckpt(path: Path = USDC_CKPT_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS usdc_days (
                day TEXT PRIMARY KEY,
                rows INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        db.commit()


def _day_done(day_str: str, path: Path = USDC_CKPT_PATH) -> bool:
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        return db.execute("SELECT 1 FROM usdc_days WHERE day=?", (day_str,)).fetchone() is not None


def _mark_day(day_str: str, rows: int, path: Path = USDC_CKPT_PATH) -> None:
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute(
            "INSERT INTO usdc_days (day, rows, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(day) DO UPDATE SET rows=excluded.rows, updated_at=excluded.updated_at",
            (day_str, int(rows), datetime.now(timezone.utc).isoformat()),
        )
        db.commit()


def sync_usdc_instruments(storage: Path = PHYSICAL_STORAGE, session: DeribitPublicSession | None = None) -> dict[str, Any]:
    client = session or DeribitPublicSession(requests_per_second=6.0)
    by_name: dict[str, dict[str, Any]] = {}
    for expired in (False, True):
        res = client.get_json(
            f"{LIVE_BASE_URL}/get_instruments",
            {"currency": "USDC", "kind": "option", "expired": str(expired).lower()},
        ).get("result") or []
        for it in res:
            name = str(it.get("instrument_name") or "").upper()
            if not name:
                continue
            by_name[name] = {
                "instrument_name": name,
                "base_currency": str(it.get("base_currency") or name.split("_", 1)[0]),
                "quote_currency": str(it.get("quote_currency") or "USDC"),
                "expiry_timestamp_ms": int(it.get("expiration_timestamp") or 0),
                "creation_timestamp_ms": int(it["creation_timestamp"]) if it.get("creation_timestamp") else None,
                "strike": _f(it.get("strike")),
                "option_type": 1 if str(it.get("option_type") or "").lower() == "call" else -1,
                "contract_size": _f(it.get("contract_size")),
                "tick_size": _f(it.get("tick_size")),
                "is_expired": bool(expired),
            }
    dst = Path(storage) / "options/deribit/instruments/version=v1/instruments_USDC.parquet"
    rows = [by_name[k] for k in sorted(by_name)]
    nbytes = atomic_write_parquet(pa.Table.from_pylist(rows, schema=USDC_INST_SCHEMA), dst, acl_stop_at=Path(storage))
    return {"instruments": len(rows), "bytes": nbytes, "path": str(dst)}


def _build_snap5m_from_trades(trades: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[int, str], list[dict[str, Any]]] = defaultdict(list)
    for t in trades:
        b = (int(t["timestamp_ms"]) // INTERVAL_5M_MS) * INTERVAL_5M_MS
        groups[(b, t["instrument_name"])].append(t)
    out: list[dict[str, Any]] = []
    for (bucket, inst), items in sorted(groups.items()):
        items.sort(key=lambda r: (r["timestamp_ms"], r["trade_seq"]))
        pxs = [float(r["price"]) for r in items if r["price"] is not None]
        vol_base = sum(float(r["amount"] or 0.0) for r in items)
        vol_usdc = sum(float(r["amount"] or 0.0) * float(r["price"] or 0.0) for r in items)
        last = items[-1]
        out.append(
            {
                "bucket_ts_ms": bucket,
                "instrument_name": inst,
                "base_currency": last["base_currency"],
                "trade_count": len(items),
                "volume_base": vol_base,
                "volume_usdc": vol_usdc,
                "open_px": pxs[0] if pxs else None,
                "high_px": max(pxs) if pxs else None,
                "low_px": min(pxs) if pxs else None,
                "close_px": pxs[-1] if pxs else None,
                "vwap_px": (vol_usdc / vol_base) if vol_base > 0 else None,
                "last_iv": last["iv"],
                "last_index_price": last["index_price"],
                "last_mark_price": last["mark_price"],
                "block_trade_count": sum(1 for r in items if r["block_trade_id"]),
            }
        )
    return out


def sync_usdc_trades(
    storage: Path = PHYSICAL_STORAGE,
    *,
    start_day: date | None = None,
    end_day: date | None = None,
    daily: bool = False,
    session: DeribitPublicSession | None = None,
    ckpt_path: Path = USDC_CKPT_PATH,
) -> dict[str, Any]:
    check_disk_floor()
    _init_ckpt(ckpt_path)
    client = session or DeribitPublicSession(requests_per_second=8.0)
    today = datetime.now(timezone.utc).date()
    e_day = end_day or (today - timedelta(days=1))
    s_day = (e_day - timedelta(days=2)) if daily else (start_day or USDC_FLOOR_DAY)

    by_year_trades: dict[int, list[dict[str, Any]]] = defaultdict(list)
    days_fetched = 0
    total_fetched_rows = 0

    cur = s_day
    while cur <= e_day:
        d_str = cur.isoformat()
        if not daily and _day_done(d_str, ckpt_path):
            cur += timedelta(days=1)
            continue
        start_ms = int(datetime(cur.year, cur.month, cur.day, tzinfo=timezone.utc).timestamp() * 1000)
        end_ms = start_ms + DAY_MS - 1
        cursor = start_ms
        day_trades: dict[tuple[str, int], dict[str, Any]] = {}
        while cursor <= end_ms:
            payload = client.get_json(
                f"{HISTORY_BASE_URL}/get_last_trades_by_currency_and_time",
                {
                    "currency": "USDC",
                    "kind": "option",
                    "start_timestamp": cursor,
                    "end_timestamp": end_ms,
                    "count": 10000,
                    "sorting": "asc",
                },
            )
            result = payload.get("result") or {}
            trades = result.get("trades") or []
            if not trades:
                break
            max_ts = cursor
            for t in trades:
                inst = str(t.get("instrument_name") or "").upper()
                seq = int(t.get("trade_seq") or 0)
                ts_ms = int(t["timestamp"])
                max_ts = max(max_ts, ts_ms)
                base = inst.split("_", 1)[0] if "_" in inst else "USDC"
                day_trades[(inst, seq)] = {
                    "timestamp_ms": ts_ms,
                    "instrument_name": inst,
                    "base_currency": base,
                    "trade_id": str(t.get("trade_id") or ""),
                    "trade_seq": seq,
                    "direction": 1 if t.get("direction") == "buy" else -1,
                    "price": _f(t.get("price")),
                    "amount": _f(t.get("amount")),
                    "iv": _f(t.get("iv")),
                    "index_price": _f(t.get("index_price")),
                    "mark_price": _f(t.get("mark_price")),
                    "block_trade_id": str(t["block_trade_id"]) if t.get("block_trade_id") else None,
                    "liquidation": str(t["liquidation"]) if t.get("liquidation") else None,
                }
            if not result.get("has_more"):
                break
            if max_ts == cursor and len(trades) < 10000:
                break
            cursor = max_ts if max_ts > cursor else cursor + 1

        rows = sorted(day_trades.values(), key=lambda r: (r["timestamp_ms"], r["instrument_name"], r["trade_seq"]))
        if rows:
            by_year_trades[cur.year].extend(rows)
            total_fetched_rows += len(rows)
        _mark_day(d_str, len(rows), ckpt_path)
        days_fetched += 1
        if days_fetched % 30 == 0:
            print(f"[deribit_usdc] fetched {days_fetched} days (latest={d_str}, rows={total_fetched_rows})", flush=True)
        cur += timedelta(days=1)

    years_written: list[int] = []
    for yr, new_rows in sorted(by_year_trades.items()):
        t_dst = Path(storage) / f"options/deribit/trades/version=v1/currency=USDC/year={yr:04d}/part-00000.parquet"
        merged: dict[tuple[str, int], dict[str, Any]] = {}
        if t_dst.is_file():
            with pq.ParquetFile(t_dst) as pf:
                for r in pf.read().to_pylist():
                    merged[(str(r["instrument_name"]), int(r["trade_seq"]))] = r
        for r in new_rows:
            merged[(str(r["instrument_name"]), int(r["trade_seq"]))] = r
        ordered = sorted(merged.values(), key=lambda r: (r["timestamp_ms"], r["instrument_name"], r["trade_seq"]))
        atomic_write_parquet(pa.Table.from_pylist(ordered, schema=USDC_TRADE_SCHEMA), t_dst, acl_stop_at=Path(storage))

        snap_rows = _build_snap5m_from_trades(ordered)
        s_dst = Path(storage) / f"options/deribit/snapshot_5m/version=v1/currency=USDC/year={yr:04d}/part-00000.parquet"
        atomic_write_parquet(pa.Table.from_pylist(snap_rows, schema=USDC_SNAP5M_SCHEMA), s_dst, acl_stop_at=Path(storage))
        years_written.append(yr)
        print(f"[deribit_usdc] year={yr}: trades={len(ordered)} snap5m={len(snap_rows)}", flush=True)

    return {"days_fetched": days_fetched, "new_trade_rows": total_fetched_rows, "years_written": years_written}


def capture_usdc_chain_5m(storage: Path = PHYSICAL_STORAGE, session: DeribitPublicSession | None = None) -> dict[str, Any]:
    client = session or DeribitPublicSession(requests_per_second=4.0)
    now_ms = int(time.time() * 1000)
    snap_ms = (now_ms // INTERVAL_5M_MS) * INTERVAL_5M_MS
    day = datetime.fromtimestamp(snap_ms / 1000.0, tz=timezone.utc).date()
    items = client.get_json(f"{LIVE_BASE_URL}/get_book_summary_by_currency", {"currency": "USDC", "kind": "option"}).get("result") or []
    new_rows: list[dict[str, Any]] = []
    for it in items:
        name = str(it.get("instrument_name") or "").upper()
        parsed = parse_usdc_option_name(name)
        if not parsed:
            continue
        base, exp_iso, strike, opt_type = parsed
        new_rows.append(
            {
                "snapshot_ts_ms": snap_ms,
                "captured_at_ms": now_ms,
                "instrument_name": name,
                "base_currency": base,
                "expiry_date": exp_iso,
                "strike": strike,
                "option_type": opt_type,
                "bid_price": _f(it.get("bid_price")),
                "ask_price": _f(it.get("ask_price")),
                "mid_price": _f(it.get("mid_price")),
                "mark_price": _f(it.get("mark_price")),
                "last_price": _f(it.get("last")),
                "mark_iv": _f(it.get("mark_iv")),
                "underlying_price": _f(it.get("underlying_price")),
                "open_interest": _f(it.get("open_interest")),
                "volume_24h": _f(it.get("volume")),
                "volume_usd_24h": _f(it.get("volume_usd")),
            }
        )
    dst = Path(storage) / f"options/deribit/chain_snapshot_5m/version=v1/currency=USDC/year={day.year:04d}/month={day.month:02d}/day={day.day:02d}/part-00000.parquet"
    new_by_key: dict[tuple[int, str], dict[str, Any]] = {}
    for r in new_rows:
        new_by_key[(int(r["snapshot_ts_ms"]), str(r["instrument_name"]))] = r
    new_table = pa.Table.from_pylist([new_by_key[k] for k in sorted(new_by_key)], schema=USDC_CHAIN5M_SCHEMA)
    if dst.is_file():
        with pq.ParquetFile(dst) as pf:
            old_table = pf.read()
        if old_table.schema != USDC_CHAIN5M_SCHEMA:
            old_table = old_table.select(USDC_CHAIN5M_SCHEMA.names).cast(USDC_CHAIN5M_SCHEMA)
        kept = old_table.filter(pc.not_equal(old_table["snapshot_ts_ms"], pa.scalar(snap_ms, pa.int64())))
        if kept.num_rows > 0:
            merged_table = pa.concat_tables([kept, new_table]).sort_by(
                [("snapshot_ts_ms", "ascending"), ("instrument_name", "ascending")]
            )
        else:
            merged_table = new_table
        del old_table, kept
    else:
        merged_table = new_table
    daily_rows = merged_table.num_rows
    nbytes = atomic_write_parquet(merged_table, dst, acl_stop_at=Path(storage))
    del merged_table, new_table, new_by_key
    gc.collect()
    pa.default_memory_pool().release_unused()
    return {"active_contracts": len(new_rows), "daily_rows": daily_rows, "bytes": nbytes, "path": str(dst)}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Deribit USDC linear options sync")
    p.add_argument("--all", action="store_true")
    p.add_argument("--daily", action="store_true")
    p.add_argument("--chain", action="store_true")
    p.add_argument("--start-day", default=None)
    p.add_argument("--end-day", default=None)
    args = p.parse_args(argv)
    out: dict[str, Any] = {}
    if args.all or args.daily:
        out["instruments"] = sync_usdc_instruments()
        sd = date.fromisoformat(args.start_day) if args.start_day else None
        ed = date.fromisoformat(args.end_day) if args.end_day else None
        out["trades"] = sync_usdc_trades(start_day=sd, end_day=ed, daily=args.daily)
    if args.chain:
        out["chain_5m"] = capture_usdc_chain_5m()
    print(json.dumps(out, indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
