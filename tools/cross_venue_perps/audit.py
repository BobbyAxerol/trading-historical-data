"""Fail-closed audit across Hyperliquid, Bybit Perps, and Cross-Exchange Liquidations."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from .common import BYBIT_ROOT, CROSS_VENUE_META_ROOT, HL_ROOT, LIQ_ROOT, atomic_write_json


def _scan(root: Path, *, label: str, forbidden: tuple[str, ...], keys: tuple[str, ...], required: bool = True) -> tuple[dict[str, Any], list[str]]:
    files = sorted(root.rglob("*.parquet")) if root.exists() else []
    if not files:
        if not required:
            return {"dataset": label, "files": 0, "rows": 0, "bytes": 0, "note": "awaiting_first_event"}, []
        return {"dataset": label, "files": 0, "rows": 0, "bytes": 0}, [f"{label}: no parquet files under {root}"]
    violations: list[str] = []
    rows = 0
    nbytes = 0
    for fp in files:
        nbytes += fp.stat().st_size
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        cols = set(tbl.schema.names)
        for fc in forbidden:
            if fc in cols:
                violations.append(f"{fp}: forbidden hive key '{fc}' inside schema")
        if tbl.num_rows == 0:
            violations.append(f"{fp}: empty parquet")
            continue
        tups = list(zip(*[tbl[k].to_pylist() for k in keys]))
        if len(set(tups)) != tbl.num_rows:
            violations.append(f"{fp}: duplicate keys {keys}")
        rows += tbl.num_rows
    return {"dataset": label, "files": len(files), "rows": rows, "bytes": nbytes}, violations


def audit_cross_venue(
    *,
    hl_root: Path = HL_ROOT,
    bybit_root: Path = BYBIT_ROOT,
    liq_root: Path = LIQ_ROOT,
    meta_root: Path = CROSS_VENUE_META_ROOT,
) -> dict[str, Any]:
    specs = [
        ("hl_funding_1h", hl_root / "funding_1h", ("coin", "year"), ("timestamp_ms",), True),
        ("hl_ohlcv_1d", hl_root / "ohlcv_1d", ("coin",), ("open_time_ms",), True),
        ("hl_ohlcv_1h", hl_root / "ohlcv_1h", ("coin", "year"), ("open_time_ms",), True),
        ("hl_context_5m", hl_root / "context_5m", ("date",), ("snapshot_ts_ms", "coin"), True),
        ("hl_predicted_funding_5m", hl_root / "predicted_funding_5m", ("date",), ("snapshot_ts_ms", "coin", "venue"), True),
        ("bybit_funding", bybit_root / "funding", ("inst", "year"), ("funding_time_ms",), True),
        ("bybit_klines_1h", bybit_root / "klines_1h", ("inst", "year"), ("open_time_ms",), True),
        ("bybit_premium_1h", bybit_root / "premium_index_1h", ("inst", "year"), ("open_time_ms",), True),
        ("bybit_oi_5m", bybit_root / "open_interest_5m", ("inst", "year"), ("timestamp_ms",), True),
        ("bybit_tickers_5m", bybit_root / "tickers_5m", ("date",), ("snapshot_ts_ms", "symbol"), True),
        ("liq_okx", liq_root / "okx", ("date",), ("event_ts_ms", "instrument_name", "side", "pos_side", "price", "size"), True),
        ("liq_binance", liq_root / "binance", ("date",), ("event_ts_ms", "instrument_name", "side", "pos_side", "price", "size"), False),
        ("liq_bybit", liq_root / "bybit", ("date",), ("event_ts_ms", "instrument_name", "side", "pos_side", "price", "size"), False),
    ]
    checks = []
    violations = []
    for label, path, forb, keys, req in specs:
        c, v = _scan(path, label=label, forbidden=forb, keys=keys, required=req)
        checks.append(c)
        violations.extend(v)

    rep = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "checks": checks,
    }
    atomic_write_json(meta_root / "cross_venue_perps_audit_report.json", rep)
    return rep


def main() -> int:
    rep = audit_cross_venue()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
