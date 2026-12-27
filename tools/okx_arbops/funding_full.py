"""Module 1B: OKX Funding Rate full history (2022-01+) across 3 COIN-M + Top-60 USDT-SWAP."""

from __future__ import annotations

import csv
import io
import json
import zipfile
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    ARBOPS_META_ROOT,
    CDN_FUNDING_DAILY,
    CDN_FUNDING_MONTHLY,
    CHECKPOINT_PATH,
    FUNDING_ROOT,
    HOUR_MS,
    OkxHttpSession,
    atomic_write_json,
    atomic_write_parquet,
    check_floor_safe,
    current_ym,
    finite_float,
    group_rows_by_year,
    init_checkpoint,
    int_or_none,
    is_unit_done,
    iter_month_days_until_yesterday,
    iter_recent_days,
    iter_year_months,
    make_cdn_session,
    make_rest_session,
    mark_unit_done,
    overlap_merge_parquet,
    prev_ym,
)

# Strictly omits Hive keys: inst, year.
FUNDING_SCHEMA = pa.schema(
    [
        ("funding_time_ms", pa.int64()),
        ("funding_rate", pa.float64()),
        ("realized_rate", pa.float64()),
        ("funding_interval_hours", pa.float64()),
        ("known_from_ms", pa.int64()),
        ("source", pa.string()),
    ]
)

MANDATORY_COINM: tuple[str, ...] = ("BTC-USD-SWAP", "ETH-USD-SWAP", "SOL-USD-SWAP")
MANDATORY_ALTSCALP: tuple[str, ...] = (
    "BTC-USDT-SWAP",
    "ETH-USDT-SWAP",
    "SOL-USDT-SWAP",
    "SUI-USDT-SWAP",
    "APT-USDT-SWAP",
    "NEAR-USDT-SWAP",
    "AVAX-USDT-SWAP",
    "OP-USDT-SWAP",
    "ARB-USDT-SWAP",
    "LINK-USDT-SWAP",
    "ADA-USDT-SWAP",
    "DOGE-USDT-SWAP",
)
TOP_USDT_TARGET = 60
START_YM = "2022-01"


def resolve_funding_universe(rest: OkxHttpSession, meta_root: Path = ARBOPS_META_ROOT) -> list[str]:
    """Deterministically persist and reuse Top-60 USDT-SWAP + mandatory 12 altscalp + 3 COIN-M."""
    u_path = meta_root / "funding_universe.json"
    if u_path.is_file():
        doc = json.loads(u_path.read_text(encoding="utf-8"))
        syms = [str(s).upper() for s in doc.get("symbols", [])]
        if syms:
            return syms

    payload = rest.get_json("/api/v5/market/tickers", params={"instType": "SWAP"})
    data = payload.get("data") or []
    usdt = [t for t in data if str(t.get("instId", "")).endswith("-USDT-SWAP")]
    usdt.sort(key=lambda t: (finite_float(t.get("volCcy24h")) or 0.0) * (finite_float(t.get("last")) or 0.0), reverse=True)

    selected_usdt: list[str] = list(MANDATORY_ALTSCALP)
    seen = set(selected_usdt)
    for t in usdt:
        iid = str(t["instId"]).upper()
        if iid in seen:
            continue
        selected_usdt.append(iid)
        seen.add(iid)
        if len(selected_usdt) >= TOP_USDT_TARGET:
            break

    symbols = list(MANDATORY_COINM) + selected_usdt
    atomic_write_json(
        u_path,
        {
            "coinm": list(MANDATORY_COINM),
            "mandatory_altscalp": list(MANDATORY_ALTSCALP),
            "usdt_count": len(selected_usdt),
            "total": len(symbols),
            "symbols": symbols,
        },
    )
    return symbols


def parse_funding_zip(zbytes: bytes) -> list[dict[str, Any]]:
    """Parse OKX module=3 CSV ZIP: instrument_name,funding_rate,funding_time."""
    out: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        for name in zf.namelist():
            if not name.endswith(".csv"):
                continue
            with zf.open(name) as raw:
                reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8", errors="replace"))
                for rec in reader:
                    ft = int_or_none(rec.get("funding_time"))
                    fr = finite_float(rec.get("funding_rate"))
                    if ft is None or fr is None:
                        continue
                    out.append(
                        {
                            "funding_time_ms": ft,
                            "funding_rate": fr,
                            "realized_rate": None,
                            "funding_interval_hours": None,
                            "known_from_ms": ft,
                            "source": "cdn_mod3",
                        }
                    )
    return out


def parse_funding_rest(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in items:
        ft = int_or_none(item.get("fundingTime"))
        fr = finite_float(item.get("fundingRate"))
        rr = finite_float(item.get("realizedRate"))
        if ft is None or fr is None:
            continue
        out.append(
            {
                "funding_time_ms": ft,
                "funding_rate": fr,
                "realized_rate": rr,
                "funding_interval_hours": None,
                "known_from_ms": ft,
                "source": "rest",
            }
        )
    return out


def compute_funding_intervals(timestamps_ms: list[int]) -> list[float | None]:
    """Compute exact funding_interval_hours across sorted funding timestamps.

    Leaves None on the first observation or across gaps > 8h / non-integer-minute deltas.
    """
    out: list[float | None] = []
    prev: int | None = None
    for ts in timestamps_ms:
        if prev is None:
            out.append(None)
        else:
            delta = ts - prev
            if 0 < delta <= 8 * HOUR_MS and delta % 60_000 == 0:
                out.append(round(delta / float(HOUR_MS), 4))
            else:
                out.append(None)
        prev = ts
    return out


def _recompute_intervals_for_inst(inst_dir: Path) -> int:
    """Recompute funding_interval_hours across all year files in strictly chronological order."""
    if not inst_dir.exists():
        return 0
    files = sorted(inst_dir.glob("year=*/part-000.parquet"))
    if not files:
        return 0
    prev_ts: int | None = None
    total = 0
    for fp in files:
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        rows = tbl.sort_by([("funding_time_ms", "ascending")]).to_pylist()
        changed = False
        for r in rows:
            ts = int(r["funding_time_ms"])
            if prev_ts is None:
                iv: float | None = None
            else:
                delta = ts - prev_ts
                if 0 < delta <= 8 * HOUR_MS and delta % 60_000 == 0:
                    iv = round(delta / float(HOUR_MS), 4)
                else:
                    iv = None
            if r.get("funding_interval_hours") != iv:
                r["funding_interval_hours"] = iv
                changed = True
            prev_ts = ts
        total += len(rows)
        if changed:
            out_tbl = pa.Table.from_pylist(rows, schema=FUNDING_SCHEMA)
            atomic_write_parquet(out_tbl, fp, compression="zstd", compression_level=6)
    return total


def _write_inst_rows(root: Path, inst_id: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    check_floor_safe()
    for yr, grp in group_rows_by_year(rows, "funding_time_ms").items():
        dst = root / f"inst={inst_id}" / f"year={yr}" / "part-000.parquet"
        overlap_merge_parquet(
            dst,
            grp,
            FUNDING_SCHEMA,
            ts_col="funding_time_ms",
            key_fn=lambda r: int(r["funding_time_ms"]),
            sort_cols=[("funding_time_ms", "ascending")],
        )


def sync_funding_full(
    *,
    daily: bool = False,
    root: Path = FUNDING_ROOT,
    meta_root: Path = ARBOPS_META_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    rest_rps: float = 2.5,
    cdn_rps: float = 4.0,
) -> dict[str, Any]:
    init_checkpoint(ckpt_path)
    rest = make_rest_session(rest_rps)
    cdn = make_cdn_session(cdn_rps)
    symbols = resolve_funding_universe(rest, meta_root)
    c_ym = current_ym()
    p_ym = prev_ym(c_ym)
    total_written = 0
    summary: list[dict[str, Any]] = []

    for inst_id in symbols:
        buf: list[dict[str, Any]] = []
        if not daily:
            for ym in iter_year_months(START_YM, p_ym):
                if is_unit_done("funding_cdn", inst_id, ym, ckpt_path):
                    continue
                ymc = ym.replace("-", "")
                url = CDN_FUNDING_MONTHLY.format(ymc=ymc, inst_id=inst_id, ym=ym)
                zb = cdn.get_bytes_or_none(url)
                if zb is None:
                    mark_unit_done("funding_cdn", inst_id, ym, 0, ckpt_path)
                    continue
                rows = parse_funding_zip(zb)
                buf.extend(rows)
                mark_unit_done("funding_cdn", inst_id, ym, len(rows), ckpt_path)

        days = iter_recent_days(10) if daily else iter_month_days_until_yesterday(c_ym)
        for ymd in days:
            if not daily and is_unit_done("funding_cdn_d", inst_id, ymd, ckpt_path):
                continue
            ymd_c = ymd.replace("-", "")
            url = CDN_FUNDING_DAILY.format(ymd_c=ymd_c, inst_id=inst_id, ymd=ymd)
            zb = cdn.get_bytes_or_none(url)
            if zb is None:
                continue
            rows = parse_funding_zip(zb)
            buf.extend(rows)
            mark_unit_done("funding_cdn_d", inst_id, ymd, len(rows), ckpt_path)

        # Merge CDN rows first, then REST tail (REST preserves realized_rate when present)
        if buf:
            _write_inst_rows(root, inst_id, buf)

        payload = rest.get_json("/api/v5/public/funding-rate-history", params={"instId": inst_id, "limit": "100"})
        rest_rows = parse_funding_rest(payload.get("data") or []) if str(payload.get("code", "0")) == "0" else []
        if rest_rows:
            _write_inst_rows(root, inst_id, rest_rows)

        total_rows = _recompute_intervals_for_inst(root / f"inst={inst_id}")
        total_written += len(buf) + len(rest_rows)
        summary.append({"inst_id": inst_id, "total_rows": total_rows, "new_rows": len(buf) + len(rest_rows)})
        print(f"[arbops.funding] {inst_id}: total={total_rows:,} new={len(buf) + len(rest_rows):,}", flush=True)

    return {
        "symbols_count": len(symbols),
        "new_rows": total_written,
        "symbols": summary,
        "cdn_requests": cdn.request_count,
        "rest_requests": rest.request_count,
    }
