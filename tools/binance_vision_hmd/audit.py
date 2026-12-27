"""Fail-closed audit across all Binance Vision HMD datasets."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from .common import BV_ROOT, atomic_write_json


def _scan_dir(
    root: Path,
    *,
    label: str,
    forbidden_cols: tuple[str, ...],
    key_cols: tuple[str, ...],
    positive_col: str | None = None,
) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    files = sorted(root.rglob("*.parquet")) if root.exists() else []
    if not files:
        return {"dataset": label, "files": 0, "rows": 0, "bytes": 0}, [f"{label}: no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    for fp in files:
        total_bytes += fp.stat().st_size
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        cols = set(tbl.schema.names)
        for fc in forbidden_cols:
            if fc in cols:
                violations.append(f"{fp}: forbidden hive key '{fc}' in schema")
        if tbl.num_rows == 0:
            violations.append(f"{fp}: zero rows")
            continue
        if len(key_cols) == 1:
            vals = tbl[key_cols[0]].to_pylist()
            if len(set(vals)) != tbl.num_rows:
                violations.append(f"{fp}: duplicate {key_cols[0]}")
        else:
            tups = list(zip(*[tbl[k].to_pylist() for k in key_cols]))
            if len(set(tups)) != tbl.num_rows:
                violations.append(f"{fp}: duplicate {key_cols}")
        if positive_col and positive_col in cols:
            bad = sum(1 for v in tbl[positive_col].to_pylist() if v is None or float(v) <= 0.0)
            if bad:
                violations.append(f"{fp}: {bad} non-positive values in {positive_col}")
        total_rows += tbl.num_rows
    return {"dataset": label, "files": len(files), "rows": total_rows, "bytes": total_bytes}, violations


def audit_binance_vision(*, root: Path = BV_ROOT, require_orderflow: bool = False) -> dict[str, Any]:
    specs = [
        ("um_metrics_5m", root / "um_metrics_5m", ("inst", "year"), ("timestamp_ms",), None),
        ("um_basis_mark_1m", root / "um_basis_1m/mark_price_1m", ("inst", "year"), ("open_time_ms",), "close"),
        ("um_basis_index_1m", root / "um_basis_1m/index_price_1m", ("inst", "year"), ("open_time_ms",), "close"),
        ("um_basis_premium_1m", root / "um_basis_1m/premium_index_1m", ("inst", "year"), ("open_time_ms",), None),
        ("funding_rates", root / "funding_rates", ("market", "year"), ("symbol", "calc_time_ms"), None),
        ("cm_klines_1m", root / "cm_futures/klines_1m", ("inst", "year"), ("open_time_ms",), "close"),
        ("cm_metrics_5m", root / "cm_futures/metrics_5m", ("inst", "year"), ("timestamp_ms",), None),
    ]
    if require_orderflow or (root / "um_orderflow_1m").exists():
        specs.append(("um_orderflow_1m", root / "um_orderflow_1m", ("inst", "year", "month"), ("open_time_ms",), "vwap"))

    checks: list[dict[str, Any]] = []
    violations: list[str] = []
    for label, sub, forb, keys, pos_col in specs:
        c, v = _scan_dir(sub, label=label, forbidden_cols=forb, key_cols=keys, positive_col=pos_col)
        checks.append(c)
        violations.extend(v)

    report = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "checks": checks,
    }
    atomic_write_json(root / "_metadata/binance_vision_audit_report.json", report)
    return report


def main() -> int:
    rep = audit_binance_vision()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
