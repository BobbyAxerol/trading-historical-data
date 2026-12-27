"""Fail-closed audit for OKX & Bybit live 5m option-chain snapshots."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from tools.deribit_options_live.common import atomic_write_json
from .chain_5m import CHAINS_ROOT


def audit_chains(*, root: Path = CHAINS_ROOT) -> dict[str, Any]:
    violations: list[str] = []
    checks: list[dict[str, Any]] = []
    for venue, hive_key in (("okx_option_chain_5m", "underlying"), ("bybit_option_chain_5m", "base")):
        base = root / venue
        files = sorted(base.rglob("*.parquet")) if base.exists() else []
        if not files:
            violations.append(f"{venue}: no parquet files found")
            continue
        total_rows = 0
        for fp in files:
            with pq.ParquetFile(fp) as pf:
                tbl = pf.read()
                cols = set(tbl.schema.names)
            for forbidden in (hive_key, "date"):
                if forbidden in cols:
                    violations.append(f"{fp}: forbidden hive key '{forbidden}' inside schema")
            if tbl.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            snaps = tbl["snapshot_ts_ms"].to_pylist()
            insts = tbl["instrument_name"].to_pylist()
            strikes = tbl["strike"].to_pylist()
            if len(set(zip(snaps, insts))) != len(snaps):
                violations.append(f"{fp}: duplicate (snapshot_ts_ms, instrument_name)")
            if any(s is None or s <= 0 for s in strikes):
                violations.append(f"{fp}: non-positive strike")
            total_rows += tbl.num_rows
        checks.append({"venue": venue, "files": len(files), "rows": total_rows})

    report = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "checks": checks,
    }
    atomic_write_json(root / "_metadata/options_live_chains_audit_report.json", report)
    return report


def main() -> int:
    rep = audit_chains()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
