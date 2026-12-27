"""Module 1C: OKX public BETH & BNSOL Staking APY daily history (365d rolling + forward accumulate)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    STAKING_ROOT,
    check_floor_safe,
    finite_float,
    group_rows_by_year,
    int_or_none,
    make_rest_session,
    overlap_merge_parquet,
)

# Strictly omits Hive keys: asset, year.
STAKING_APY_SCHEMA = pa.schema(
    [
        ("timestamp_ms", pa.int64()),
        ("apy_annual", pa.float64()),
        ("known_from_ms", pa.int64()),
        ("source", pa.string()),
    ]
)

STAKING_ENDPOINTS: tuple[tuple[str, str], ...] = (
    ("BETH", "/api/v5/finance/staking-defi/eth/apy-history"),
    ("BNSOL", "/api/v5/finance/staking-defi/sol/apy-history"),
)


def parse_staking_rows(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in items:
        ts = int_or_none(item.get("ts"))
        rate = finite_float(item.get("rate"))
        if ts is None or rate is None:
            continue
        out.append(
            {
                "timestamp_ms": ts,
                "apy_annual": rate,
                "known_from_ms": ts,
                "source": "okx_staking_defi_public",
            }
        )
    return out


def sync_staking_apy(*, root: Path = STAKING_ROOT, rest_rps: float = 2.0) -> dict[str, Any]:
    rest = make_rest_session(rest_rps)
    out: dict[str, Any] = {}
    for asset, path in STAKING_ENDPOINTS:
        payload = rest.get_json(path, params={"days": "365"})
        if str(payload.get("code", "0")) != "0":
            raise RuntimeError(f"OKX staking APY error for {asset}: {payload}")
        rows = parse_staking_rows(payload.get("data") or [])
        check_floor_safe()
        total = 0
        for yr, grp in group_rows_by_year(rows, "timestamp_ms").items():
            dst = root / f"asset={asset}" / f"year={yr}" / "part-000.parquet"
            total += overlap_merge_parquet(
                dst,
                grp,
                STAKING_APY_SCHEMA,
                ts_col="timestamp_ms",
                key_fn=lambda r: int(r["timestamp_ms"]),
                sort_cols=[("timestamp_ms", "ascending")],
            )
        out[asset] = {"fetched": len(rows), "total_in_touched_years": total}
        print(f"[arbops.staking] {asset}: fetched={len(rows)}", flush=True)
    return out
