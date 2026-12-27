"""Forced liquidations collectors: OKX REST poller + continuous Binance/Bybit WebSocket daemon."""

from __future__ import annotations

import asyncio
import gc
import json
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import websockets

from .common import (
    BYBIT_ROOT,
    CORE9_COINS,
    LIQ_ROOT,
    VenueHttpSession,
    atomic_write_parquet,
    check_disk_floor,
    finite_float,
    int_or_none,
)

# Hive partition key (`date`) omitted from Parquet schema.
LIQ_SCHEMA = pa.schema(
    [
        ("event_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("venue", pa.string()),
        ("instrument_name", pa.string()),
        ("underlying", pa.string()),
        ("side", pa.string()),
        ("pos_side", pa.string()),
        ("price", pa.float64()),
        ("size", pa.float64()),
        ("notional_usd", pa.float64()),
        ("bankruptcy_loss", pa.float64()),
    ]
)

OKX_LIQ_ULYS = tuple(f"{c}-USDT" for c in CORE9_COINS)


def _flush_venue_events(venue: str, rows: list[dict[str, Any]], *, out_root: Path = LIQ_ROOT) -> int:
    if not rows:
        return 0
    by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        d = datetime.fromtimestamp(int(r["event_ts_ms"]) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        by_day[d].append(r)

    total_written = 0
    for d, day_rows in sorted(by_day.items()):
        dst = out_root / venue / f"date={d}" / "part-00000.parquet"
        ts_set = pa.array(sorted({int(r["event_ts_ms"]) for r in day_rows}), type=pa.int64())
        merged: dict[tuple[Any, ...], dict[str, Any]] = {}
        non_overlap = None
        if dst.exists():
            with pq.ParquetFile(dst) as pf:
                old_tbl = pf.read()
            if old_tbl.schema != LIQ_SCHEMA:
                old_tbl = old_tbl.select(LIQ_SCHEMA.names).cast(LIQ_SCHEMA)
            mask = pc.is_in(old_tbl["event_ts_ms"], value_set=ts_set)
            non_overlap = old_tbl.filter(pc.invert(mask))
            overlap = old_tbl.filter(mask)
            if overlap.num_rows > 0:
                for r in overlap.to_pylist():
                    k = (int(r["event_ts_ms"]), str(r["instrument_name"]), str(r["side"]), str(r["pos_side"]), float(r["price"]), float(r["size"]))
                    merged[k] = r
            del old_tbl, overlap, mask
        for r in day_rows:
            k = (int(r["event_ts_ms"]), str(r["instrument_name"]), str(r["side"]), str(r["pos_side"]), float(r["price"]), float(r["size"]))
            merged[k] = r
        ordered = [merged[k] for k in sorted(merged)]
        ov_tbl = pa.Table.from_pylist(ordered, schema=LIQ_SCHEMA)
        if non_overlap is not None and non_overlap.num_rows > 0:
            out_tbl = pa.concat_tables([non_overlap, ov_tbl]).sort_by(
                [("event_ts_ms", "ascending"), ("instrument_name", "ascending")]
            )
        else:
            out_tbl = ov_tbl
        atomic_write_parquet(out_tbl, dst)
        total_written += out_tbl.num_rows
        del out_tbl, ov_tbl, non_overlap, merged, ordered, ts_set
    gc.collect()
    pa.default_memory_pool().release_unused()
    return total_written


def poll_okx_liquidations(
    http: VenueHttpSession,
    *,
    ulys: tuple[str, ...] = OKX_LIQ_ULYS,
    max_pages: int = 1,
    out_root: Path = LIQ_ROOT,
) -> dict[str, Any]:
    check_disk_floor()
    now_ms = int(time.time() * 1000)
    collected: list[dict[str, Any]] = []
    for uly in ulys:
        after: str | None = None
        for _ in range(max_pages):
            params: dict[str, Any] = {"instType": "SWAP", "uly": uly, "state": "filled", "limit": 100}
            if after:
                params["after"] = after
            resp = http.get_json("https://www.okx.com/api/v5/public/liquidation-orders", params)
            batches = resp.get("data") or []
            if not batches:
                break
            oldest_ts = None
            count_in_page = 0
            for b in batches:
                inst = str(b.get("instId") or f"{uly}-SWAP")
                for d in b.get("details") or []:
                    ts = int_or_none(d.get("ts") or d.get("time"))
                    px = finite_float(d.get("bkPx"))
                    sz = finite_float(d.get("sz"))
                    if ts is None or px is None or sz is None or px <= 0 or sz < 0:
                        continue
                    collected.append(
                        {
                            "event_ts_ms": ts,
                            "captured_ts_ms": now_ms,
                            "known_from_ms": max(ts, now_ms),
                            "venue": "okx",
                            "instrument_name": inst,
                            "underlying": uly,
                            "side": str(d.get("side") or ""),
                            "pos_side": str(d.get("posSide") or ""),
                            "price": px,
                            "size": sz,
                            "notional_usd": None,  # OKX sz is in contracts; multiply by ctVal if needed downstream
                            "bankruptcy_loss": finite_float(d.get("bkLoss")),
                        }
                    )
                    count_in_page += 1
                    oldest_ts = ts if oldest_ts is None else min(oldest_ts, ts)
            if count_in_page == 0 or oldest_ts is None:
                break
            after = str(oldest_ts)
    day_rows = _flush_venue_events("okx", collected, out_root=out_root)
    return {"polled_events": len(collected), "day_total_rows": day_rows}


def parse_binance_force_order(msg: dict[str, Any], *, captured_ts_ms: int) -> dict[str, Any] | None:
    payload = msg.get("data") if isinstance(msg.get("data"), dict) else msg
    o = payload.get("o")
    if not isinstance(o, dict):
        return None
    ts = int_or_none(o.get("T") or payload.get("E"))
    px = finite_float(o.get("ap") or o.get("p"))
    qty = finite_float(o.get("z") or o.get("l") or o.get("q"))
    sym = str(o.get("s") or "")
    if ts is None or px is None or qty is None or px <= 0 or qty < 0 or not sym:
        return None
    side = str(o.get("S") or "").lower()
    return {
        "event_ts_ms": ts,
        "captured_ts_ms": captured_ts_ms,
        "known_from_ms": max(ts, captured_ts_ms),
        "venue": "binance",
        "instrument_name": sym,
        "underlying": sym,
        "side": side,
        "pos_side": "long" if side == "sell" else "short",
        "price": px,
        "size": qty,
        "notional_usd": px * qty,
        "bankruptcy_loss": None,
    }


def parse_bybit_liquidation_msg(msg: dict[str, Any], *, captured_ts_ms: int) -> list[dict[str, Any]]:
    topic = str(msg.get("topic") or "")
    if not topic.startswith("allLiquidation."):
        return []
    data = msg.get("data")
    items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
    out: list[dict[str, Any]] = []
    for d in items:
        ts = int_or_none(d.get("T") or msg.get("ts"))
        px = finite_float(d.get("p"))
        qty = finite_float(d.get("v"))
        sym = str(d.get("s") or topic.split(".", 1)[-1])
        if ts is None or px is None or qty is None or px <= 0 or qty < 0 or not sym:
            continue
        side = str(d.get("S") or "").lower()
        out.append(
            {
                "event_ts_ms": ts,
                "captured_ts_ms": captured_ts_ms,
                "known_from_ms": max(ts, captured_ts_ms),
                "venue": "bybit",
                "instrument_name": sym,
                "underlying": sym,
                "side": side,
                "pos_side": "long" if side == "sell" else "short",
                "price": px,
                "size": qty,
                "notional_usd": px * qty,
                "bankruptcy_loss": None,
            }
        )
    return out


async def run_ws_daemon(*, out_root: Path = LIQ_ROOT, flush_interval_s: float = 60.0) -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    buffers: dict[str, list[dict[str, Any]]] = {"binance": [], "bybit": []}
    uni_path = BYBIT_ROOT / "_metadata/universe.json"
    bybit_syms = (
        list(json.loads(uni_path.read_text(encoding="utf-8")).get("top30_symbols", []))
        if uni_path.exists()
        else [f"{c}USDT" for c in CORE9_COINS]
    )

    async def _binance_loop() -> None:
        backoff = 2.0
        url = "wss://fstream.binance.com/market/ws/!forceOrder@arr"
        while not stop_event.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                    backoff = 2.0
                    print("[liq_ws] binance connected", flush=True)
                    while not stop_event.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=30.0)
                        except asyncio.TimeoutError:
                            continue
                        ev = parse_binance_force_order(json.loads(raw), captured_ts_ms=int(time.time() * 1000))
                        if ev:
                            buffers["binance"].append(ev)
            except Exception as exc:
                print(f"[liq_ws] binance error: {type(exc).__name__}: {exc}", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(60.0, backoff * 2.0)

    async def _bybit_loop() -> None:
        backoff = 2.0
        url = "wss://stream.bybit.com/v5/public/linear"
        while not stop_event.is_set():
            try:
                async with websockets.connect(url, ping_interval=None) as ws:
                    backoff = 2.0
                    for i in range(0, len(bybit_syms), 10):
                        args = [f"allLiquidation.{s}" for s in bybit_syms[i : i + 10]]
                        await ws.send(json.dumps({"op": "subscribe", "args": args}))
                    print(f"[liq_ws] bybit subscribed {len(bybit_syms)} symbols", flush=True)
                    last_ping = time.monotonic()
                    while not stop_event.is_set():
                        if time.monotonic() - last_ping >= 18.0:
                            await ws.send(json.dumps({"op": "ping"}))
                            last_ping = time.monotonic()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
                        except asyncio.TimeoutError:
                            continue
                        for ev in parse_bybit_liquidation_msg(json.loads(raw), captured_ts_ms=int(time.time() * 1000)):
                            buffers["bybit"].append(ev)
            except Exception as exc:
                print(f"[liq_ws] bybit error: {type(exc).__name__}: {exc}", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(60.0, backoff * 2.0)

    async def _flush_loop() -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=flush_interval_s)
            except asyncio.TimeoutError:
                pass
            for v in ("binance", "bybit"):
                if buffers[v]:
                    batch = buffers[v]
                    buffers[v] = []
                    _flush_venue_events(v, batch, out_root=out_root)
                    print(f"[liq_ws] flushed {v}: {len(batch)} events", flush=True)

    await asyncio.gather(_binance_loop(), _bybit_loop(), _flush_loop())


def main() -> int:
    asyncio.run(run_ws_daemon())
    return 0


if __name__ == "__main__":
    sys.exit(main())
