"""Deribit BTC/ETH futures & perpetual block trades + 1m trade-flow aggregator (resumable, streaming).

Processes each 10,000-trade page incrementally via `DayTradeAccumulator` so peak memory stays
flat (< 150 MB) even on 1M+ trade volatile days. Flushes year Parquet files every 3 days.
"""

from __future__ import annotations

import argparse
import gc
import json
import math
import sqlite3
import sys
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
    PHYSICAL_STORAGE,
    STATE_ROOT,
    DeribitPublicSession,
    atomic_write_parquet,
)
from tools.macro_onchain_live.common import check_disk_floor

DAY_MS = 86_400_000
MINUTE_MS = 60_000
DEFAULT_START_DAY = date(2024, 11, 21)
FUT_CKPT_PATH = STATE_ROOT / "futures_trades_sync.sqlite"

BLOCK_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("trade_id", pa.string()),
        ("trade_seq", pa.int64()),
        ("block_trade_id", pa.string()),
        ("direction", pa.int8()),
        ("price", pa.float64()),
        ("amount_usd", pa.float64()),
        ("index_price", pa.float64()),
        ("mark_price", pa.float64()),
    ]
)

FLOW_1M_SCHEMA = pa.schema(
    [
        ("open_time_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("trade_count", pa.int64()),
        ("buy_usd", pa.float64()),
        ("sell_usd", pa.float64()),
        ("cvd_usd", pa.float64()),
        ("block_trade_count", pa.int64()),
        ("block_usd", pa.float64()),
        ("vwap", pa.float64()),
        ("open_px", pa.float64()),
        ("high_px", pa.float64()),
        ("low_px", pa.float64()),
        ("close_px", pa.float64()),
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


def _init_ckpt(path: Path = FUT_CKPT_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS fut_days (
                currency TEXT NOT NULL,
                day TEXT NOT NULL,
                raw_trades INTEGER NOT NULL,
                block_trades INTEGER NOT NULL,
                flow_bars INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (currency, day)
            )
            """
        )
        db.commit()


def _day_done(ccy: str, day_str: str, path: Path = FUT_CKPT_PATH) -> bool:
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        return db.execute("SELECT 1 FROM fut_days WHERE currency=? AND day=?", (ccy, day_str)).fetchone() is not None


def _mark_day(ccy: str, day_str: str, raw_n: int, blk_n: int, bar_n: int, path: Path = FUT_CKPT_PATH) -> None:
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute(
            "INSERT INTO fut_days (currency, day, raw_trades, block_trades, flow_bars, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(currency, day) DO UPDATE SET "
            "raw_trades=excluded.raw_trades, block_trades=excluded.block_trades, flow_bars=excluded.flow_bars, updated_at=excluded.updated_at",
            (ccy, day_str, raw_n, blk_n, bar_n, datetime.now(timezone.utc).isoformat()),
        )
        db.commit()


class DayTradeAccumulator:
    """Constant-memory streaming aggregator for one UTC day of ascending Deribit futures trades."""

    def __init__(self, *, dedup_window_ms: int = 5_000) -> None:
        self.dedup_window_ms = int(dedup_window_ms)
        self._seen_at_ts: dict[int, set[tuple[str, int]]] = {}
        self._blocks: dict[tuple[str, int], dict[str, Any]] = {}
        self._buckets: dict[tuple[int, str], dict[str, Any]] = {}
        self.raw_count = 0

    def add_page(self, trades: list[dict[str, Any]], *, prune_before_ms: int | None = None) -> int:
        page_max_ts = 0
        for t in trades:
            ts_ms = int(t["timestamp"])
            if ts_ms > page_max_ts:
                page_max_ts = ts_ms
            inst = str(t.get("instrument_name") or "").upper()
            seq = int(t.get("trade_seq") or 0)
            seen_set = self._seen_at_ts.setdefault(ts_ms, set())
            dedup_key = (inst, seq)
            if dedup_key in seen_set:
                continue
            seen_set.add(dedup_key)
            self.raw_count += 1

            px = _f(t.get("price"))
            amt = _f(t.get("amount")) or 0.0
            if px is None or px <= 0:
                continue
            is_buy = t.get("direction") == "buy"
            blk_id = str(t["block_trade_id"]) if t.get("block_trade_id") else None
            if blk_id:
                self._blocks[dedup_key] = {
                    "timestamp_ms": ts_ms,
                    "instrument_name": inst,
                    "trade_id": str(t.get("trade_id") or ""),
                    "trade_seq": seq,
                    "block_trade_id": blk_id,
                    "direction": 1 if is_buy else -1,
                    "price": px,
                    "amount_usd": amt,
                    "index_price": _f(t.get("index_price")),
                    "mark_price": _f(t.get("mark_price")),
                }
            open_ms = (ts_ms // MINUTE_MS) * MINUTE_MS
            bkey = (open_ms, inst)
            order_key = (ts_ms, seq)
            b = self._buckets.get(bkey)
            if b is None:
                self._buckets[bkey] = {
                    "open_time_ms": open_ms,
                    "instrument_name": inst,
                    "trade_count": 1,
                    "buy_usd": amt if is_buy else 0.0,
                    "sell_usd": 0.0 if is_buy else amt,
                    "block_trade_count": 1 if blk_id else 0,
                    "block_usd": amt if blk_id else 0.0,
                    "_px_vol": px * amt,
                    "_vol": amt,
                    "_open_key": order_key,
                    "_close_key": order_key,
                    "open_px": px,
                    "high_px": px,
                    "low_px": px,
                    "close_px": px,
                }
            else:
                b["trade_count"] += 1
                if is_buy:
                    b["buy_usd"] += amt
                else:
                    b["sell_usd"] += amt
                if blk_id:
                    b["block_trade_count"] += 1
                    b["block_usd"] += amt
                b["_px_vol"] += px * amt
                b["_vol"] += amt
                if order_key < b["_open_key"]:
                    b["_open_key"] = order_key
                    b["open_px"] = px
                if order_key > b["_close_key"]:
                    b["_close_key"] = order_key
                    b["close_px"] = px
                if px > b["high_px"]:
                    b["high_px"] = px
                if px < b["low_px"]:
                    b["low_px"] = px

        cutoff = prune_before_ms if prune_before_ms is not None else (page_max_ts - self.dedup_window_ms)
        if cutoff > 0:
            stale = [ts for ts in self._seen_at_ts if ts < cutoff]
            for ts in stale:
                del self._seen_at_ts[ts]
        return page_max_ts

    def finalize(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        blocks = sorted(
            self._blocks.values(),
            key=lambda r: (r["timestamp_ms"], r["instrument_name"], r["trade_seq"]),
        )
        flows: list[dict[str, Any]] = []
        for key in sorted(self._buckets):
            b = dict(self._buckets[key])
            vol = b.pop("_vol")
            pv = b.pop("_px_vol")
            b.pop("_open_key", None)
            b.pop("_close_key", None)
            b["cvd_usd"] = b["buy_usd"] - b["sell_usd"]
            b["vwap"] = (pv / vol) if vol > 0 else b["close_px"]
            flows.append(b)
        self._seen_at_ts.clear()
        self._blocks.clear()
        self._buckets.clear()
        return blocks, flows


def _aggregate_day_trades(trades: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    acc = DayTradeAccumulator()
    acc.add_page(trades, prune_before_ms=0)
    return acc.finalize()


def _flush_year(storage: Path, ccy: str, year: int, blocks: list[dict[str, Any]], flows: list[dict[str, Any]]) -> None:
    if blocks:
        b_dst = Path(storage) / f"options/deribit/futures_block_trades/currency={ccy}/year={year:04d}/part-00000.parquet"
        b_ts_set = pa.array(sorted({int(r["timestamp_ms"]) for r in blocks}), type=pa.int64())
        merged_b: dict[tuple[str, int], dict[str, Any]] = {}
        non_overlap_b = None
        if b_dst.is_file():
            with pq.ParquetFile(b_dst) as pf:
                old_b = pf.read()
            if old_b.schema != BLOCK_SCHEMA:
                old_b = old_b.select(BLOCK_SCHEMA.names).cast(BLOCK_SCHEMA)
            mask_b = pc.is_in(old_b["timestamp_ms"], value_set=b_ts_set)
            non_overlap_b = old_b.filter(pc.invert(mask_b))
            overlap_b = old_b.filter(mask_b)
            if overlap_b.num_rows > 0:
                for r in overlap_b.to_pylist():
                    merged_b[(str(r["instrument_name"]), int(r["trade_seq"]))] = r
            del old_b, overlap_b, mask_b
        for r in blocks:
            merged_b[(str(r["instrument_name"]), int(r["trade_seq"]))] = r
        ordered_b = sorted(merged_b.values(), key=lambda r: (r["timestamp_ms"], r["instrument_name"], r["trade_seq"]))
        ov_tbl_b = pa.Table.from_pylist(ordered_b, schema=BLOCK_SCHEMA)
        if non_overlap_b is not None and non_overlap_b.num_rows > 0:
            out_b = pa.concat_tables([non_overlap_b, ov_tbl_b]).sort_by(
                [("timestamp_ms", "ascending"), ("instrument_name", "ascending"), ("trade_seq", "ascending")]
            )
        else:
            out_b = ov_tbl_b
        atomic_write_parquet(out_b, b_dst, acl_stop_at=Path(storage))
        del out_b, ov_tbl_b, non_overlap_b, merged_b, ordered_b, b_ts_set

    if flows:
        f_dst = Path(storage) / f"options/deribit/futures_flow_1m/currency={ccy}/year={year:04d}/part-00000.parquet"
        f_ts_set = pa.array(sorted({int(r["open_time_ms"]) for r in flows}), type=pa.int64())
        merged_f: dict[tuple[int, str], dict[str, Any]] = {}
        non_overlap_f = None
        if f_dst.is_file():
            with pq.ParquetFile(f_dst) as pf:
                old_f = pf.read()
            if old_f.schema != FLOW_1M_SCHEMA:
                old_f = old_f.select(FLOW_1M_SCHEMA.names).cast(FLOW_1M_SCHEMA)
            mask_f = pc.is_in(old_f["open_time_ms"], value_set=f_ts_set)
            non_overlap_f = old_f.filter(pc.invert(mask_f))
            overlap_f = old_f.filter(mask_f)
            if overlap_f.num_rows > 0:
                for r in overlap_f.to_pylist():
                    merged_f[(int(r["open_time_ms"]), str(r["instrument_name"]))] = r
            del old_f, overlap_f, mask_f
        for r in flows:
            merged_f[(int(r["open_time_ms"]), str(r["instrument_name"]))] = r
        ordered_f = [merged_f[k] for k in sorted(merged_f)]
        ov_tbl_f = pa.Table.from_pylist(ordered_f, schema=FLOW_1M_SCHEMA)
        if non_overlap_f is not None and non_overlap_f.num_rows > 0:
            out_f = pa.concat_tables([non_overlap_f, ov_tbl_f]).sort_by(
                [("open_time_ms", "ascending"), ("instrument_name", "ascending")]
            )
        else:
            out_f = ov_tbl_f
        atomic_write_parquet(out_f, f_dst, acl_stop_at=Path(storage))
        del out_f, ov_tbl_f, non_overlap_f, merged_f, ordered_f, f_ts_set

    gc.collect()
    pa.default_memory_pool().release_unused()


def sync_futures_trades(
    storage: Path = PHYSICAL_STORAGE,
    *,
    currencies: tuple[str, ...] = ("BTC", "ETH"),
    start_day: date | None = None,
    end_day: date | None = None,
    daily: bool = False,
    session: DeribitPublicSession | None = None,
    ckpt_path: Path = FUT_CKPT_PATH,
) -> dict[str, Any]:
    check_disk_floor()
    _init_ckpt(ckpt_path)
    client = session or DeribitPublicSession(requests_per_second=8.0)
    today = datetime.now(timezone.utc).date()
    e_day = end_day or (today - timedelta(days=1))
    s_day = (e_day - timedelta(days=2)) if daily else (start_day or DEFAULT_START_DAY)

    summary: dict[str, Any] = {}
    for ccy in currencies:
        cur = s_day
        pending_blocks: dict[int, list[dict[str, Any]]] = defaultdict(list)
        pending_flows: dict[int, list[dict[str, Any]]] = defaultdict(list)
        done_days = 0
        raw_total = 0
        blk_total = 0
        while cur <= e_day:
            d_str = cur.isoformat()
            if not daily and _day_done(ccy, d_str, ckpt_path):
                cur += timedelta(days=1)
                continue
            start_ms = int(datetime(cur.year, cur.month, cur.day, tzinfo=timezone.utc).timestamp() * 1000)
            end_ms = start_ms + DAY_MS - 1
            cursor = start_ms
            acc = DayTradeAccumulator()
            while cursor <= end_ms:
                payload = client.get_json(
                    f"{HISTORY_BASE_URL}/get_last_trades_by_currency_and_time",
                    {
                        "currency": ccy,
                        "kind": "future",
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
                max_ts = acc.add_page(trades, prune_before_ms=max(0, cursor - 5_000))
                if not result.get("has_more"):
                    break
                if max_ts == cursor and len(trades) < 10000:
                    break
                cursor = max_ts if max_ts > cursor else cursor + 1

            raw_day = acc.raw_count
            blocks, flows = acc.finalize()
            del acc
            pending_blocks[cur.year].extend(blocks)
            pending_flows[cur.year].extend(flows)
            raw_total += raw_day
            blk_total += len(blocks)
            _mark_day(ccy, d_str, raw_day, len(blocks), len(flows), ckpt_path)
            done_days += 1
            # Flush every 3 days + collect garbage so resident memory stays well below 250 MB.
            if done_days % 3 == 0:
                for yr in sorted(set(pending_blocks) | set(pending_flows)):
                    _flush_year(storage, ccy, yr, pending_blocks.pop(yr, []), pending_flows.pop(yr, []))
                gc.collect()
                print(f"[deribit_fut_trades] {ccy} latest={d_str} days={done_days} raw={raw_total} blocks={blk_total}", flush=True)
            cur += timedelta(days=1)

        for yr in sorted(set(pending_blocks) | set(pending_flows)):
            _flush_year(storage, ccy, yr, pending_blocks.pop(yr, []), pending_flows.pop(yr, []))
        gc.collect()
        summary[ccy] = {"days_fetched": done_days, "raw_trades": raw_total, "block_trades": blk_total}
    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Deribit futures/perp block trades & 1m flow sync")
    p.add_argument("--currencies", default="BTC,ETH")
    p.add_argument("--daily", action="store_true")
    p.add_argument("--start-day", default=None)
    p.add_argument("--end-day", default=None)
    args = p.parse_args(argv)
    ccys = tuple(c.strip().upper() for c in args.currencies.split(",") if c.strip())
    sd = date.fromisoformat(args.start_day) if args.start_day else None
    ed = date.fromisoformat(args.end_day) if args.end_day else None
    res = sync_futures_trades(currencies=ccys, start_day=sd, end_day=ed, daily=args.daily)
    print(json.dumps(res, indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
