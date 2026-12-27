"""Fail-closed audit for macro/cross-asset and on-chain Parquet datasets."""

from __future__ import annotations

import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from .common import MACRO_ONCHAIN_META_ROOT, MACRO_ROOT, ONCHAIN_ROOT, atomic_write_json

EXPECTED_FILES: dict[str, tuple[Path, tuple[str, ...], str | None]] = {
    "cboe_vol_daily": (MACRO_ROOT / "cboe_vol_daily.parquet", ("symbol", "timestamp_ms"), "close"),
    "cboe_vx_futures_raw": (MACRO_ROOT / "cboe_vx_futures_raw.parquet", ("trade_date", "expiry_date"), "settle"),
    "cboe_vx_term_structure_daily": (MACRO_ROOT / "cboe_vx_term_structure_daily.parquet", ("trade_date",), "vx1_settle"),
    "yahoo_cross_asset_daily": (MACRO_ROOT / "yahoo_cross_asset_daily.parquet", ("symbol", "timestamp_ms"), "close"),
    "defillama_stablecoins_daily": (ONCHAIN_ROOT / "defillama_stablecoins_daily.parquet", ("scope", "symbol", "timestamp_ms"), "circulating_usd"),
    "defillama_stablecoin_chains_daily": (ONCHAIN_ROOT / "defillama_stablecoin_chains_daily.parquet", ("scope", "symbol", "timestamp_ms"), "circulating_usd"),
    "defillama_chain_tvl_daily": (ONCHAIN_ROOT / "defillama_chain_tvl_daily.parquet", ("chain", "timestamp_ms"), "tvl_usd"),
    "defillama_protocol_fundamentals_daily": (ONCHAIN_ROOT / "defillama_protocol_fundamentals_daily.parquet", ("protocol_slug", "metric", "timestamp_ms"), "value_usd"),
    "defillama_yields_daily": (ONCHAIN_ROOT / "defillama_yields_daily.parquet", ("pool_id", "timestamp_ms"), None),
    "coinmetrics_community_1d": (ONCHAIN_ROOT / "coinmetrics_community_1d.parquet", ("asset", "metric", "timestamp_ms"), None),
    "btc_network_1d": (ONCHAIN_ROOT / "btc_network_1d.parquet", ("source", "metric", "timestamp_ms"), "value"),
    "eth_network_1d": (ONCHAIN_ROOT / "eth_network_1d.parquet", ("source", "metric", "timestamp_ms"), "value"),
}


def audit_macro_onchain(
    *,
    macro_root: Path = MACRO_ROOT,
    onchain_root: Path = ONCHAIN_ROOT,
    meta_root: Path = MACRO_ONCHAIN_META_ROOT,
) -> dict[str, Any]:
    violations: list[str] = []
    checks: list[dict[str, Any]] = []

    mapping = {
        name: (
            (macro_root if path.parent == MACRO_ROOT else onchain_root) / path.name,
            keys,
            nonneg_col,
        )
        for name, (path, keys, nonneg_col) in EXPECTED_FILES.items()
    }

    for name, (fp, key_cols, nonneg_col) in mapping.items():
        if not fp.exists():
            violations.append(f"{name}: missing file {fp}")
            continue
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        if tbl.num_rows == 0:
            violations.append(f"{name}: zero rows")
            continue
        cols = set(tbl.schema.names)
        if "known_from_ms" not in cols or "timestamp_ms" not in cols:
            violations.append(f"{name}: missing causal timestamp columns")
        else:
            ts_list = tbl["timestamp_ms"].to_pylist()
            kf_list = tbl["known_from_ms"].to_pylist()
            if any(kf < ts for ts, kf in zip(ts_list, kf_list)):
                violations.append(f"{name}: known_from_ms < timestamp_ms causality violation")
        key_arrays = [tbl[k].to_pylist() for k in key_cols]
        seen = set(zip(*key_arrays))
        if len(seen) != tbl.num_rows:
            violations.append(f"{name}: duplicate keys ({tbl.num_rows - len(seen)} dups)")
        if nonneg_col and nonneg_col in cols:
            vals = tbl[nonneg_col].to_pylist()
            bad = sum(1 for v in vals if v is None or not math.isfinite(float(v)) or float(v) < 0.0)
            if bad:
                violations.append(f"{name}: {bad} invalid/negative values in '{nonneg_col}'")
            if name in ("cboe_vol_daily", "cboe_vx_futures_raw", "cboe_vx_term_structure_daily", "yahoo_cross_asset_daily"):
                zero_px = sum(1 for v in vals if v is not None and float(v) <= 0.0)
                if zero_px:
                    violations.append(f"{name}: {zero_px} non-positive prices in '{nonneg_col}'")

        d_col = "date" if "date" in cols else "trade_date"
        dates = tbl[d_col].to_pylist()
        checks.append(
            {
                "dataset": name,
                "rows": tbl.num_rows,
                "bytes": fp.stat().st_size,
                "first_date": min(dates),
                "last_date": max(dates),
            }
        )

    report = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "checks": checks,
    }
    atomic_write_json(meta_root / "macro_onchain_audit_report.json", report)
    return report


def main() -> int:
    rep = audit_macro_onchain()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
