"""OKX Dated Delivery Futures 1m backfill & daily tail (USDT archive, USD_UM & COIN live).

Strict hygiene:
  * Separates margin regimes (`USDT` linear archive, `USD_UM` unified linear live, `COIN` inverse live).
  * Excludes `USDC` (discontinued/illiquid) and pre-2023-09 OKX recycled-slot months.
  * Rejects any bar with `confirm != 1`, `open_time_ms >= expiry_ts_ms`, or DTE > 460 days.
  * Preserves native contract units (`vol_contracts`), never backdating current `ctVal`.
  * Omits Hive partition keys (`margin_regime`, `inst_family`, `year`) from Parquet schema.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sqlite3
import sys
import time
import zipfile
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    CHECKPOINT_PATH,
    DAY_MS,
    DELIVERY_ROOT,
    MIN_MS,
    OKX_CDN_CANDLES_DAILY,
    OKX_CDN_CANDLES_MONTHLY,
    OkxHttpSession,
    check_disk_floor,
    finite_float,
    init_checkpoint,
    int_or_none,
    overlap_merge_parquet,
)

# Strictly omits Hive partition keys: margin_regime, inst_family, year.
DELIVERY_1M_SCHEMA = pa.schema(
    [
        ("instrument_name", pa.string()),
        ("expiry_ts_ms", pa.int64()),
        ("ct_type", pa.string()),
        ("settle_ccy", pa.string()),
        ("open_time_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("vol_contracts", pa.float64()),
        ("vol_ccy", pa.float64()),
        ("vol_quote", pa.float64()),
    ]
)

MAX_DTE_MS = 460 * DAY_MS

_DELIV_RE = re.compile(r"^([A-Z0-9]+)-(USDT|USD|USD_UM)-(\d{6})$")

# (margin_regime, inst_family, ct_type, settle_ccy, start_ym, end_ym_inclusive_or_None, live_active)
FAMILY_SPECS: tuple[tuple[str, str, str, str, str, str | None, bool], ...] = (
    ("USDT", "BTC-USDT", "linear", "USDT", "2023-09", "2026-06", False),
    ("USDT", "ETH-USDT", "linear", "USDT", "2023-09", "2026-06", False),
    ("USDT", "XRP-USDT", "linear", "USDT", "2023-09", "2026-06", False),
    ("USD_UM", "BTC-USD_UM", "linear", "USD", "2026-01", None, True),
    ("USD_UM", "ETH-USD_UM", "linear", "USD", "2026-01", None, True),
    ("USD_UM", "SOL-USD_UM", "linear", "USD", "2026-01", None, True),
    ("COIN", "BTC-USD", "inverse", "BTC", "2023-09", None, True),
    ("COIN", "ETH-USD", "inverse", "ETH", "2023-09", None, True),
    ("COIN", "XRP-USD", "inverse", "XRP", "2023-09", None, False),
    ("COIN", "LTC-USD", "inverse", "LTC", "2023-09", None, False),
)


def parse_delivery_expiry_ms(inst_name: str) -> tuple[str, str, int] | None:
    """Parse OKX delivery contract ID -> (base_ccy, quote_tag, expiry_ts_ms at 08:00:00Z)."""
    m = _DELIV_RE.match(str(inst_name).upper())
    if not m:
        return None
    base, qtag, yymmdd = m.groups()
    try:
        dt = datetime.strptime(yymmdd, "%y%m%d").replace(hour=8, tzinfo=timezone.utc)
    except ValueError:
        return None
    return base, qtag, int(dt.timestamp() * 1000)


def _iter_months(start_ym: str, end_ym: str) -> list[str]:
    sy, sm = (int(x) for x in start_ym.split("-"))
    ey, em = (int(x) for x in end_ym.split("-"))
    out: list[str] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y += 1
            m = 1
    return out


def _month_done(regime: str, fam: str, ym: str, ckpt_path: Path) -> bool:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        return (
            db.execute(
                "SELECT 1 FROM delivery_months WHERE margin_regime=? AND inst_family=? AND ym=?",
                (regime, fam, ym),
            ).fetchone()
            is not None
        )


def _mark_month(
    regime: str,
    fam: str,
    ym: str,
    status: str,
    rows: int,
    rej_recycled: int,
    rej_post: int,
    ckpt_path: Path,
) -> None:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        db.execute(
            "INSERT INTO delivery_months "
            "(margin_regime, inst_family, ym, status, rows, rejected_recycled, rejected_post_expiry, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(margin_regime, inst_family, ym) DO UPDATE SET "
            "status=excluded.status, rows=excluded.rows, rejected_recycled=excluded.rejected_recycled, "
            "rejected_post_expiry=excluded.rejected_post_expiry, updated_at=excluded.updated_at",
            (regime, fam, ym, status, int(rows), int(rej_recycled), int(rej_post), datetime.now(timezone.utc).isoformat()),
        )
        db.commit()


def validate_delivery_row(
    *,
    inst_name: str,
    open_time_ms: int | None,
    o: float | None,
    h: float | None,
    lo: float | None,
    c: float | None,
    vol_contracts: float | None,
    vol_ccy: float | None,
    vol_quote: float | None,
    confirm: int | None,
    expected_family: str,
    ct_type: str,
    settle_ccy: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """Fail-closed validation returning (row_dict, None) or (None, rejection_reason)."""
    inst = str(inst_name).upper()
    if confirm != 1:
        return None, "unconfirmed"
    parsed = parse_delivery_expiry_ms(inst)
    if parsed is None:
        return None, "bad_inst_id"
    base, qtag, expiry_ms = parsed
    if f"{base}-{qtag}" != expected_family:
        return None, "wrong_family"
    if open_time_ms is None:
        return None, "bad_ts"
    if open_time_ms >= expiry_ms:
        return None, "post_expiry"
    if (expiry_ms - open_time_ms) > MAX_DTE_MS:
        return None, "recycled_slot"
    if o is None or h is None or lo is None or c is None or o <= 0 or h <= 0 or lo <= 0 or c <= 0:
        return None, "non_positive_price"
    if h < max(o, c) or lo > min(o, c) or h < lo:
        return None, "ohlc_inversion"
    if vol_contracts is None or vol_contracts < 0:
        return None, "bad_volume"
    return (
        {
            "instrument_name": inst,
            "expiry_ts_ms": expiry_ms,
            "ct_type": ct_type,
            "settle_ccy": settle_ccy,
            "open_time_ms": int(open_time_ms),
            "known_from_ms": int(open_time_ms) + MIN_MS,
            "open": float(o),
            "high": float(h),
            "low": float(lo),
            "close": float(c),
            "vol_contracts": float(vol_contracts),
            "vol_ccy": vol_ccy if (vol_ccy is not None and vol_ccy >= 0) else None,
            "vol_quote": vol_quote if (vol_quote is not None and vol_quote >= 0) else None,
        },
        None,
    )


def parse_futureschain_zip(
    raw_zip: bytes,
    *,
    expected_family: str,
    ct_type: str,
    settle_ccy: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    rows: list[dict[str, Any]] = []
    stats: dict[str, int] = defaultdict(int)
    with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
        for member in zf.namelist():
            if not member.endswith(".csv"):
                continue
            with zf.open(member) as fh:
                reader = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"))
                hdr = next(reader, None)
                if not hdr:
                    continue
                for rec in reader:
                    if len(rec) < 10:
                        stats["short_row"] += 1
                        continue
                    row, err = validate_delivery_row(
                        inst_name=rec[0],
                        open_time_ms=int_or_none(rec[8]),
                        o=finite_float(rec[1]),
                        h=finite_float(rec[2]),
                        lo=finite_float(rec[3]),
                        c=finite_float(rec[4]),
                        vol_contracts=finite_float(rec[5]),
                        vol_ccy=finite_float(rec[6]),
                        vol_quote=finite_float(rec[7]),
                        confirm=int_or_none(rec[9]),
                        expected_family=expected_family,
                        ct_type=ct_type,
                        settle_ccy=settle_ccy,
                    )
                    if err is not None:
                        stats[err] += 1
                    elif row is not None:
                        rows.append(row)
    return rows, dict(stats)


def _flush_family_rows(
    regime: str,
    fam: str,
    rows: list[dict[str, Any]],
    *,
    out_root: Path,
) -> int:
    if not rows:
        return 0
    by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        yr = datetime.fromtimestamp(int(r["open_time_ms"]) / 1000.0, tz=timezone.utc).year
        by_year[yr].append(r)
    total = 0
    for yr, yr_rows in sorted(by_year.items()):
        dst = out_root / f"margin_regime={regime}" / f"inst_family={fam}" / f"year={yr:04d}" / "part-00000.parquet"
        total += overlap_merge_parquet(
            dst,
            yr_rows,
            DELIVERY_1M_SCHEMA,
            ts_col="open_time_ms",
            key_fn=lambda r: (str(r["instrument_name"]), int(r["open_time_ms"])),
            sort_cols=[("open_time_ms", "ascending"), ("instrument_name", "ascending")],
        )
    return total


def _fetch_live_family_rest(
    http: OkxHttpSession,
    *,
    fam: str,
    ct_type: str,
    settle_ccy: str,
    cutoff_ms: int,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    resp = http.get_json("/api/v5/public/instruments", {"instType": "FUTURES", "instFamily": fam})
    insts = [
        str(x["instId"]).upper()
        for x in (resp.get("data") or [])
        if "XPERP" not in str(x.get("instId", "")).upper()
    ]
    rows: list[dict[str, Any]] = []
    stats: dict[str, int] = defaultdict(int)
    for inst in sorted(insts):
        after: str | None = None
        for _ in range(250):
            params: dict[str, Any] = {"instId": inst, "bar": "1m", "limit": "300"}
            if after:
                params["after"] = after
            j = http.get_json("/api/v5/market/history-candles", params)
            data = j.get("data") or []
            if not data:
                break
            oldest_ts = None
            for rec in data:
                if len(rec) < 9:
                    continue
                ts = int_or_none(rec[0])
                if ts is None:
                    continue
                oldest_ts = ts if oldest_ts is None else min(oldest_ts, ts)
                if ts < cutoff_ms:
                    continue
                row, err = validate_delivery_row(
                    inst_name=inst,
                    open_time_ms=ts,
                    o=finite_float(rec[1]),
                    h=finite_float(rec[2]),
                    lo=finite_float(rec[3]),
                    c=finite_float(rec[4]),
                    vol_contracts=finite_float(rec[5]),
                    vol_ccy=finite_float(rec[6]),
                    vol_quote=finite_float(rec[7]),
                    confirm=int_or_none(rec[8]),
                    expected_family=fam,
                    ct_type=ct_type,
                    settle_ccy=settle_ccy,
                )
                if err is not None:
                    stats[err] += 1
                elif row is not None:
                    rows.append(row)
            if oldest_ts is None or oldest_ts < cutoff_ms:
                break
            if after is not None and str(oldest_ts) == after:
                break
            after = str(oldest_ts)
    return rows, dict(stats)


def sync_delivery_1m(
    *,
    daily: bool = False,
    out_root: Path = DELIVERY_ROOT,
    ckpt_path: Path = CHECKPOINT_PATH,
    http: OkxHttpSession | None = None,
) -> dict[str, Any]:
    check_disk_floor()
    init_checkpoint(ckpt_path)
    client = http or OkxHttpSession(requests_per_second=3.0)
    today = datetime.now(timezone.utc).date()
    prev_month_end = today.replace(day=1) - timedelta(days=1)
    prev_ym = prev_month_end.strftime("%Y-%m")
    month_start = today.replace(day=1)
    month_start_ms = int(datetime(month_start.year, month_start.month, 1, tzinfo=timezone.utc).timestamp() * 1000)

    summary: dict[str, Any] = {"families": {}, "total_rows_fetched": 0, "total_rejected_recycled": 0, "total_rejected_post_expiry": 0}
    for regime, fam, ct_type, settle_ccy, start_ym, end_ym_opt, live_active in FAMILY_SPECS:
        target_end_ym = min(end_ym_opt, prev_ym) if end_ym_opt else prev_ym
        months = _iter_months(start_ym, target_end_ym) if start_ym <= target_end_ym else []
        fam_rows_fetched = 0
        fam_months_downloaded = 0
        fam_months_404 = 0
        fam_rej_recycled = 0
        fam_rej_post = 0
        pending_buf: list[dict[str, Any]] = []

        for ym in months:
            if _month_done(regime, fam, ym, ckpt_path):
                continue
            check_disk_floor()
            ymc = ym.replace("-", "")
            url = OKX_CDN_CANDLES_MONTHLY.format(ymc=ymc, fam=fam, ym=ym)
            blob = client.get_bytes_or_none(url)
            if blob is None:
                _mark_month(regime, fam, ym, "NOT_AVAILABLE_404", 0, 0, 0, ckpt_path)
                fam_months_404 += 1
                continue
            parsed_rows, stats = parse_futureschain_zip(
                blob, expected_family=fam, ct_type=ct_type, settle_ccy=settle_ccy
            )
            rej_r = stats.get("recycled_slot", 0)
            rej_p = stats.get("post_expiry", 0)
            fam_rej_recycled += rej_r
            fam_rej_post += rej_p
            pending_buf.extend(parsed_rows)
            fam_rows_fetched += len(parsed_rows)
            fam_months_downloaded += 1
            # Flush every 4 months to keep peak RAM bounded
            if len(pending_buf) >= 1_200_000:
                _flush_family_rows(regime, fam, pending_buf, out_root=out_root)
                pending_buf.clear()
            _mark_month(regime, fam, ym, "DONE", len(parsed_rows), rej_r, rej_p, ckpt_path)

        if pending_buf:
            _flush_family_rows(regime, fam, pending_buf, out_root=out_root)
            pending_buf.clear()

        # Live/current-month tail for active regimes (USD_UM + COIN BTC/ETH)
        live_rows_fetched = 0
        daily_zip_days = 0
        if live_active:
            check_disk_floor()
            start_d = max(month_start, today - timedelta(days=3)) if daily else month_start
            cur_d = start_d
            tail_rows: list[dict[str, Any]] = []
            while cur_d < today:
                ymd = cur_d.isoformat()
                url_d = OKX_CDN_CANDLES_DAILY.format(ymd_c=ymd.replace("-", ""), fam=fam, ymd=ymd)
                blob_d = client.get_bytes_or_none(url_d)
                if blob_d is not None:
                    d_rows, d_stats = parse_futureschain_zip(
                        blob_d, expected_family=fam, ct_type=ct_type, settle_ccy=settle_ccy
                    )
                    fam_rej_recycled += d_stats.get("recycled_slot", 0)
                    fam_rej_post += d_stats.get("post_expiry", 0)
                    tail_rows.extend(d_rows)
                    daily_zip_days += 1
                cur_d += timedelta(days=1)

            cutoff_ms = int((datetime.now(timezone.utc) - timedelta(hours=48)).timestamp() * 1000) if daily else month_start_ms
            rest_rows, r_stats = _fetch_live_family_rest(
                client, fam=fam, ct_type=ct_type, settle_ccy=settle_ccy, cutoff_ms=cutoff_ms
            )
            fam_rej_recycled += r_stats.get("recycled_slot", 0)
            fam_rej_post += r_stats.get("post_expiry", 0)
            tail_rows.extend(rest_rows)
            if tail_rows:
                _flush_family_rows(regime, fam, tail_rows, out_root=out_root)
                live_rows_fetched = len(tail_rows)
                tail_rows.clear()

        summary["families"][f"{regime}/{fam}"] = {
            "months_downloaded": fam_months_downloaded,
            "months_404": fam_months_404,
            "archive_rows": fam_rows_fetched,
            "daily_zip_days": daily_zip_days,
            "live_rows": live_rows_fetched,
            "rejected_recycled_slot": fam_rej_recycled,
            "rejected_post_expiry": fam_rej_post,
        }
        summary["total_rows_fetched"] += fam_rows_fetched + live_rows_fetched
        summary["total_rejected_recycled"] += fam_rej_recycled
        summary["total_rejected_post_expiry"] += fam_rej_post
        print(
            f"[okx_ext.delivery] {regime}/{fam}: archive_m={fam_months_downloaded} (404={fam_months_404}) "
            f"archive_rows={fam_rows_fetched:,} live_rows={live_rows_fetched:,} rej_recycled={fam_rej_recycled} rej_post={fam_rej_post}",
            flush=True,
        )

    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OKX Delivery Futures 1m sync")
    p.add_argument("--daily", action="store_true")
    args = p.parse_args(argv)
    print(json.dumps(sync_delivery_1m(daily=args.daily), indent=2, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
