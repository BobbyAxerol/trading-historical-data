"""Capture live 5m full option-chain snapshots from OKX (BTC-USD, ETH-USD) and Bybit (BTC, ETH, SOL).

Hive-free Parquet hygiene: partition keys (`underlying`/`base` and `date`) are NEVER stored as
columns inside the Parquet file. Single-file reads always use `pq.ParquetFile(path).read()`.
"""

from __future__ import annotations

import gc
import math
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_parquet
from tools.macro_onchain_live.common import HttpSession, check_disk_floor

CHAINS_ROOT = PHYSICAL_STORAGE / "options/live_chains"
OKX_UNDERLYINGS = ("BTC-USD", "ETH-USD")
BYBIT_BASES = ("BTC", "ETH", "SOL")
STEP_MS = 300_000

OKX_CHAIN_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("expiry_date", pa.string()),
        ("strike", pa.float64()),
        ("option_type", pa.int8()),
        ("forward_price", pa.float64()),
        ("bid_price", pa.float64()),
        ("ask_price", pa.float64()),
        ("last_price", pa.float64()),
        ("bid_iv", pa.float64()),
        ("ask_iv", pa.float64()),
        ("mark_iv", pa.float64()),
        ("real_iv", pa.float64()),
        ("delta", pa.float64()),
        ("gamma", pa.float64()),
        ("vega", pa.float64()),
        ("theta", pa.float64()),
        ("delta_bs", pa.float64()),
        ("gamma_bs", pa.float64()),
        ("vega_bs", pa.float64()),
        ("theta_bs", pa.float64()),
        ("volume_24h", pa.float64()),
        ("volume_ccy_24h", pa.float64()),
        ("quote_currency", pa.string()),
    ]
)

BYBIT_CHAIN_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("captured_ts_ms", pa.int64()),
        ("instrument_name", pa.string()),
        ("quote_currency", pa.string()),
        ("expiry_date", pa.string()),
        ("strike", pa.float64()),
        ("option_type", pa.int8()),
        ("underlying_price", pa.float64()),
        ("index_price", pa.float64()),
        ("bid_price", pa.float64()),
        ("ask_price", pa.float64()),
        ("mark_price", pa.float64()),
        ("last_price", pa.float64()),
        ("bid_iv", pa.float64()),
        ("ask_iv", pa.float64()),
        ("mark_iv", pa.float64()),
        ("delta", pa.float64()),
        ("gamma", pa.float64()),
        ("vega", pa.float64()),
        ("theta", pa.float64()),
        ("open_interest", pa.float64()),
        ("volume_24h", pa.float64()),
        ("turnover_24h", pa.float64()),
    ]
)

_OKX_RE = re.compile(r"^[A-Z0-9]+-([A-Z0-9]+)-(\d{6})-([0-9.]+)-([CP])$")
_BYBIT_RE = re.compile(r"^[A-Z0-9]+-(\d{1,2}[A-Z]{3}\d{2})-([0-9.]+)-([CP])-([A-Z0-9]+)$")


def _f(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def parse_okx_option_id(inst_id: str) -> tuple[str, str, float, int] | None:
    m = _OKX_RE.match(inst_id)
    if not m:
        return None
    quote, yymmdd, strike_s, cp = m.groups()
    try:
        exp_iso = datetime.strptime(yymmdd, "%y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        return None
    return quote, exp_iso, float(strike_s), 1 if cp == "C" else -1


def parse_bybit_option_id(symbol: str) -> tuple[str, str, float, int] | None:
    m = _BYBIT_RE.match(symbol)
    if not m:
        return None
    ddmmmyy, strike_s, cp, quote = m.groups()
    try:
        exp_iso = datetime.strptime(ddmmmyy, "%d%b%y").strftime("%Y-%m-%d")
    except ValueError:
        return None
    return quote, exp_iso, float(strike_s), 1 if cp == "C" else -1


def _append_dedup(path: Path, new_rows: list[dict[str, Any]], schema: pa.Schema) -> int:
    if not new_rows:
        return 0
    ts_set = pa.array(sorted({int(r["snapshot_ts_ms"]) for r in new_rows}), type=pa.int64())
    merged: dict[tuple[int, str], dict[str, Any]] = {}
    non_overlap = None
    if path.exists():
        with pq.ParquetFile(path) as pf:
            old_tbl = pf.read()
        if old_tbl.schema != schema:
            old_tbl = old_tbl.select(schema.names).cast(schema)
        mask = pc.is_in(old_tbl["snapshot_ts_ms"], value_set=ts_set)
        non_overlap = old_tbl.filter(pc.invert(mask))
        overlap = old_tbl.filter(mask)
        if overlap.num_rows > 0:
            for row in overlap.to_pylist():
                merged[(int(row["snapshot_ts_ms"]), str(row["instrument_name"]))] = row
        del old_tbl, overlap, mask
    for row in new_rows:
        merged[(int(row["snapshot_ts_ms"]), str(row["instrument_name"]))] = row
    ordered = [merged[k] for k in sorted(merged)]
    ov_tbl = pa.Table.from_pylist(ordered, schema=schema)
    if non_overlap is not None and non_overlap.num_rows > 0:
        table = pa.concat_tables([non_overlap, ov_tbl]).sort_by(
            [("snapshot_ts_ms", "ascending"), ("instrument_name", "ascending")]
        )
    else:
        table = ov_tbl
    total = table.num_rows
    atomic_write_parquet(table, path)
    del table, ov_tbl, non_overlap, merged, ordered, ts_set
    gc.collect()
    pa.default_memory_pool().release_unused()
    return total


def capture_okx_chain(
    http: HttpSession,
    *,
    snapshot_ts_ms: int,
    captured_ts_ms: int,
    out_root: Path = CHAINS_ROOT,
) -> dict[str, Any]:
    day_str = datetime.fromtimestamp(snapshot_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
    out: dict[str, Any] = {}
    for uly in OKX_UNDERLYINGS:
        summ = http.get_json(f"https://www.okx.com/api/v5/public/opt-summary?uly={uly}")
        tks = http.get_json(f"https://www.okx.com/api/v5/market/tickers?instType=OPTION&uly={uly}")
        tk_map = {str(x["instId"]): x for x in (tks.get("data") or []) if x.get("instId")}
        rows: list[dict[str, Any]] = []
        for s in summ.get("data") or []:
            inst_id = str(s.get("instId") or "")
            parsed = parse_okx_option_id(inst_id)
            if not parsed:
                continue
            quote, exp_iso, strike, opt_type = parsed
            tk = tk_map.get(inst_id) or {}
            rows.append(
                {
                    "snapshot_ts_ms": snapshot_ts_ms,
                    "captured_ts_ms": captured_ts_ms,
                    "instrument_name": inst_id,
                    "expiry_date": exp_iso,
                    "strike": strike,
                    "option_type": opt_type,
                    "forward_price": _f(s.get("fwdPx")),
                    "bid_price": _f(tk.get("bidPx")),
                    "ask_price": _f(tk.get("askPx")),
                    "last_price": _f(tk.get("last")),
                    "bid_iv": _f(s.get("bidVol")),
                    "ask_iv": _f(s.get("askVol")),
                    "mark_iv": _f(s.get("markVol")),
                    "real_iv": _f(s.get("realVol")),
                    "delta": _f(s.get("delta")),
                    "gamma": _f(s.get("gamma")),
                    "vega": _f(s.get("vega")),
                    "theta": _f(s.get("theta")),
                    "delta_bs": _f(s.get("deltaBS")),
                    "gamma_bs": _f(s.get("gammaBS")),
                    "vega_bs": _f(s.get("vegaBS")),
                    "theta_bs": _f(s.get("thetaBS")),
                    "volume_24h": _f(tk.get("vol24h")),
                    "volume_ccy_24h": _f(tk.get("volCcy24h")),
                    "quote_currency": quote,
                }
            )
        dst = out_root / "okx_option_chain_5m" / f"underlying={uly}" / f"date={day_str}" / "part-00000.parquet"
        total = _append_dedup(dst, rows, OKX_CHAIN_SCHEMA)
        out[uly] = {"captured_rows": len(rows), "day_total_rows": total}
    return out


def capture_bybit_chain(
    http: HttpSession,
    *,
    snapshot_ts_ms: int,
    captured_ts_ms: int,
    out_root: Path = CHAINS_ROOT,
) -> dict[str, Any]:
    day_str = datetime.fromtimestamp(snapshot_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
    out: dict[str, Any] = {}
    for base in BYBIT_BASES:
        resp = http.get_json(f"https://api.bybit.com/v5/market/tickers?category=option&baseCoin={base}")
        items = (resp.get("result") or {}).get("list") or []
        rows: list[dict[str, Any]] = []
        for x in items:
            sym = str(x.get("symbol") or "")
            parsed = parse_bybit_option_id(sym)
            if not parsed:
                continue
            quote, exp_iso, strike, opt_type = parsed
            rows.append(
                {
                    "snapshot_ts_ms": snapshot_ts_ms,
                    "captured_ts_ms": captured_ts_ms,
                    "instrument_name": sym,
                    "quote_currency": quote,
                    "expiry_date": exp_iso,
                    "strike": strike,
                    "option_type": opt_type,
                    "underlying_price": _f(x.get("underlyingPrice")),
                    "index_price": _f(x.get("indexPrice")),
                    "bid_price": _f(x.get("bid1Price")),
                    "ask_price": _f(x.get("ask1Price")),
                    "mark_price": _f(x.get("markPrice")),
                    "last_price": _f(x.get("lastPrice")),
                    "bid_iv": _f(x.get("bid1Iv")),
                    "ask_iv": _f(x.get("ask1Iv")),
                    "mark_iv": _f(x.get("markIv")),
                    "delta": _f(x.get("delta")),
                    "gamma": _f(x.get("gamma")),
                    "vega": _f(x.get("vega")),
                    "theta": _f(x.get("theta")),
                    "open_interest": _f(x.get("openInterest")),
                    "volume_24h": _f(x.get("volume24h")),
                    "turnover_24h": _f(x.get("turnover24h")),
                }
            )
        dst = out_root / "bybit_option_chain_5m" / f"base={base}" / f"date={day_str}" / "part-00000.parquet"
        total = _append_dedup(dst, rows, BYBIT_CHAIN_SCHEMA)
        out[base] = {"captured_rows": len(rows), "day_total_rows": total}
    return out


def run_once(*, out_root: Path = CHAINS_ROOT) -> dict[str, Any]:
    check_disk_floor()
    now_ms = int(time.time() * 1000)
    snap_ms = (now_ms // STEP_MS) * STEP_MS
    http = HttpSession(requests_per_second=4.0, user_agent="primus-hmd-options-live-chains/1.0")
    okx = capture_okx_chain(http, snapshot_ts_ms=snap_ms, captured_ts_ms=now_ms, out_root=out_root)
    bybit = capture_bybit_chain(http, snapshot_ts_ms=snap_ms, captured_ts_ms=now_ms, out_root=out_root)
    return {"snapshot_ts_ms": snap_ms, "captured_ts_ms": now_ms, "okx": okx, "bybit": bybit}


def main() -> int:
    import json

    res = run_once()
    print(json.dumps(res, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
