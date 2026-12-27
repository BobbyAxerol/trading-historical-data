"""Module 1E (part 1): OKX Option Trades history (CDN module=1, BTC-USD & ETH-USD)."""

from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    CDN_OPTION_TRADES_DAILY,
    CDN_OPTION_TRADES_MONTHLY,
    CHECKPOINT_PATH,
    OPTION_TRADES_ROOT,
    check_floor_safe,
    current_ym,
    finite_float,
    group_rows_by_ym,
    init_checkpoint,
    int_or_none,
    is_unit_done,
    iter_month_days_until_yesterday,
    iter_recent_days,
    iter_year_months,
    make_cdn_session,
    mark_unit_done,
    overlap_merge_parquet,
    prev_ym,
)

# Strictly omits Hive keys: inst_family, year, month.
OPTION_TRADES_SCHEMA = pa.schema(
    [
        ("created_time_ms", pa.int64()),
        ("trade_id", pa.int64()),
        ("instrument_name", pa.string()),
        ("expiry_date", pa.string()),
        ("strike", pa.float64()),
        ("option_type", pa.string()),
        ("side", pa.string()),
        ("price", pa.float64()),
        ("size", pa.float64()),
        ("trade_source", pa.string()),
        ("known_from_ms", pa.int64()),
    ]
)

OPTION_FAMILIES: tuple[str, ...] = ("BTC-USD", "ETH-USD")
START_YM = "2022-01"

_OPT_RE = re.compile(r"^[A-Z0-9]+-[A-Z0-9]+-(\d{6})-([0-9]+(?:\.[0-9]+)?)-([CP])$")


def parse_option_id(inst_name: str) -> tuple[str, float, str] | None:
    m = _OPT_RE.match(str(inst_name).upper())
    if not m:
        return None
    yymmdd, strike_s, opt_type = m.groups()
    try:
        exp_date = datetime.strptime(yymmdd, "%y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        return None
    strike = finite_float(strike_s)
    if strike is None or strike <= 0:
        return None
    return exp_date, strike, opt_type


def parse_option_trades_zip(zbytes: bytes) -> tuple[list[dict[str, Any]], int]:
    """Parse OKX module=1 option trades CSV ZIP. Returns (rows, rejected_count)."""
    out: list[dict[str, Any]] = []
    rejected = 0
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        for name in zf.namelist():
            if not name.endswith(".csv"):
                continue
            with zf.open(name) as raw:
                reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8", errors="replace"))
                for rec in reader:
                    inst = str(rec.get("instrument_name") or "").strip().upper()
                    parsed = parse_option_id(inst)
                    tid = int_or_none(rec.get("trade_id"))
                    ts = int_or_none(rec.get("created_time"))
                    px = finite_float(rec.get("price"))
                    sz = finite_float(rec.get("size"))
                    side = str(rec.get("side") or "").strip().lower()
                    if parsed is None or tid is None or ts is None or px is None or sz is None or px <= 0 or sz <= 0:
                        rejected += 1
                        continue
                    exp_date, strike, opt_type = parsed
                    out.append(
                        {
                            "created_time_ms": ts,
                            "trade_id": tid,
                            "instrument_name": inst,
                            "expiry_date": exp_date,
                            "strike": strike,
                            "option_type": opt_type,
                            "side": side,
                            "price": px,
                            "size": sz,
                            "trade_source": str(rec.get("source") or ""),
                            "known_from_ms": ts,
                        }
                    )
    return out, rejected


def _write_ym(root: Path, fam: str, ym: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    check_floor_safe()
    yr, mo = ym.split("-")
    dst = root / f"inst_family={fam}" / f"year={yr}" / f"month={mo}" / "part-000.parquet"
    overlap_merge_parquet(
        dst,
        rows,
        OPTION_TRADES_SCHEMA,
        ts_col="created_time_ms",
        key_fn=lambda r: (str(r["instrument_name"]), int(r["trade_id"]), int(r["created_time_ms"])),
        sort_cols=[("created_time_ms", "ascending"), ("instrument_name", "ascending"), ("trade_id", "ascending")],
    )


def sync_option_trades(
    *,
    daily: bool = False,
    root: Path = OPTION_TRADES_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    cdn_rps: float = 4.0,
) -> dict[str, Any]:
    init_checkpoint(ckpt_path)
    cdn = make_cdn_session(cdn_rps)
    c_ym = current_ym()
    p_ym = prev_ym(c_ym)
    summary: dict[str, Any] = {}

    for fam in OPTION_FAMILIES:
        written = 0
        rejected = 0
        if not daily:
            for ym in iter_year_months(START_YM, p_ym):
                if is_unit_done("option_trades_cdn", fam, ym, ckpt_path):
                    continue
                ymc = ym.replace("-", "")
                url = CDN_OPTION_TRADES_MONTHLY.format(ymc=ymc, fam=fam, ym=ym)
                zb = cdn.get_bytes_or_none(url)
                if zb is None:
                    mark_unit_done("option_trades_cdn", fam, ym, 0, ckpt_path)
                    continue
                rows, rej = parse_option_trades_zip(zb)
                rejected += rej
                for r_ym, grp in group_rows_by_ym(rows, "created_time_ms").items():
                    _write_ym(root, fam, r_ym, grp)
                written += len(rows)
                mark_unit_done("option_trades_cdn", fam, ym, len(rows), ckpt_path)
                print(f"[arbops.options] {fam} {ym}: rows={len(rows):,} rej={rej}", flush=True)

        days = iter_recent_days(10) if daily else iter_month_days_until_yesterday(c_ym)
        for ymd in days:
            if not daily and is_unit_done("option_trades_cdn_d", fam, ymd, ckpt_path):
                continue
            ymd_c = ymd.replace("-", "")
            url = CDN_OPTION_TRADES_DAILY.format(ymd_c=ymd_c, fam=fam, ymd=ymd)
            zb = cdn.get_bytes_or_none(url)
            if zb is None:
                continue
            rows, rej = parse_option_trades_zip(zb)
            rejected += rej
            for r_ym, grp in group_rows_by_ym(rows, "created_time_ms").items():
                _write_ym(root, fam, r_ym, grp)
            written += len(rows)
            mark_unit_done("option_trades_cdn_d", fam, ymd, len(rows), ckpt_path)

        summary[fam] = {"rows_written": written, "rejected": rejected}
        print(f"[arbops.options] {fam}: written={written:,} rejected={rejected}", flush=True)

    return {"families": summary, "cdn_requests": cdn.request_count}
