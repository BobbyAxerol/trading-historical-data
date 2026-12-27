"""Free public cross-asset & volatility index collectors (CBOE CDN + VX Futures + Yahoo Chart API)."""

from __future__ import annotations

import csv
import io
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    MACRO_ONCHAIN_META_ROOT,
    MACRO_ROOT,
    US_CLOSE_OFFSET_MS,
    HttpSession,
    atomic_write_json,
    atomic_write_parquet,
    check_disk_floor,
    date_to_utc_ms,
    ms_to_iso_date,
)

CBOE_INDICES = {
    "VIX": "VIX_History.csv",
    "VVIX": "VVIX_History.csv",
    "SKEW": "SKEW_History.csv",
    "VIX3M": "VIX3M_History.csv",
    "VIX9D": "VIX9D_History.csv",
    "VIX6M": "VIX6M_History.csv",
}

YAHOO_SYMBOLS = (
    ("^GSPC", "SPX"),
    ("^NDX", "NDX"),
    ("DX-Y.NYB", "DXY"),
    ("GC=F", "GOLD"),
    ("^TNX", "US10Y"),
    ("^VIX", "VIX"),
    ("^VVIX", "VVIX"),
    ("^SKEW", "SKEW"),
    ("COIN", "COIN"),
    ("MSTR", "MSTR"),
    ("IBIT", "IBIT"),
    ("FBTC", "FBTC"),
    ("ETHA", "ETHA"),
)

CBOE_VOL_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
    ]
)

VX_RAW_SCHEMA = pa.schema(
    [
        ("trade_date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("expiry_date", pa.string()),
        ("contract_code", pa.string()),
        ("days_to_expiry", pa.int32()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("settle", pa.float64()),
        ("change", pa.float64()),
        ("total_volume", pa.int64()),
        ("efp", pa.int64()),
        ("open_interest", pa.int64()),
    ]
)

VX_TERM_SCHEMA = pa.schema(
    [
        ("trade_date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("vx1_expiry", pa.string()),
        ("vx1_dte", pa.int32()),
        ("vx1_settle", pa.float64()),
        ("vx2_expiry", pa.string()),
        ("vx2_dte", pa.int32()),
        ("vx2_settle", pa.float64()),
        ("vx1_vx2_spread", pa.float64()),
        ("contango_pct", pa.float64()),
        ("constant_30d_vx", pa.float64()),
        ("vix_spot_close", pa.float64()),
        ("vx1_vix_basis", pa.float64()),
    ]
)

YAHOO_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("yahoo_ticker", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("adj_close", pa.float64()),
        ("volume", pa.float64()),
    ]
)


def _pos_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) and fv > 0.0 else None


def _any_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def _int_val(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return None


def _parse_any_date(raw: str) -> date | None:
    s = raw.strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def parse_cboe_index_csv(csv_text: str, symbol: str) -> list[dict[str, Any]]:
    by_day: dict[int, dict[str, Any]] = {}
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        norm = {str(k).strip().upper(): (v.strip() if isinstance(v, str) else "") for k, v in row.items() if k is not None}
        d = _parse_any_date(norm.get("DATE", ""))
        if d is None:
            continue
        close_raw = norm.get("CLOSE") or norm.get(symbol.upper()) or norm.get("VALUE")
        if close_raw is None:
            for k, v in norm.items():
                if k != "DATE" and v:
                    close_raw = v
                    break
        close = _pos_float(close_raw)
        if close is None:
            continue
        ts_ms = date_to_utc_ms(d)
        by_day[ts_ms] = {
            "symbol": symbol,
            "date": d.isoformat(),
            "timestamp_ms": ts_ms,
            "known_from_ms": ts_ms + US_CLOSE_OFFSET_MS,
            "open": _pos_float(norm.get("OPEN")),
            "high": _pos_float(norm.get("HIGH")),
            "low": _pos_float(norm.get("LOW")),
            "close": close,
        }
    return [by_day[k] for k in sorted(by_day)]


def cfe_vx_expiry(year: int, month: int) -> date:
    """Standard CFE monthly VIX futures expiry: 30 calendar days before 3rd Friday of following month."""
    ny, nm = (year + 1, 1) if month == 12 else (year, month + 1)
    d = date(ny, nm, 1)
    fridays: list[date] = []
    while d.month == nm:
        if d.weekday() == 4:
            fridays.append(d)
        d += timedelta(days=1)
    return fridays[2] - timedelta(days=30)


def parse_vx_futures_csv(csv_text: str, expiry_date: date) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    reader = csv.DictReader(io.StringIO(csv_text))
    exp_iso = expiry_date.isoformat()
    for row in reader:
        norm = {str(k).strip().upper(): (v.strip() if isinstance(v, str) else "") for k, v in row.items() if k is not None}
        td = _parse_any_date(norm.get("TRADE DATE", ""))
        if td is None:
            continue
        dte = (expiry_date - td).days
        if dte < 0:
            continue
        settle = _pos_float(norm.get("SETTLE"))
        if settle is None:
            continue
        ts_ms = date_to_utc_ms(td)
        rows.append(
            {
                "trade_date": td.isoformat(),
                "timestamp_ms": ts_ms,
                "known_from_ms": ts_ms + US_CLOSE_OFFSET_MS,
                "expiry_date": exp_iso,
                "contract_code": norm.get("FUTURES", ""),
                "days_to_expiry": int(dte),
                "open": _pos_float(norm.get("OPEN")),
                "high": _pos_float(norm.get("HIGH")),
                "low": _pos_float(norm.get("LOW")),
                "close": _pos_float(norm.get("CLOSE")),
                "settle": settle,
                "change": _any_float(norm.get("CHANGE")),
                "total_volume": _int_val(norm.get("TOTAL VOLUME")),
                "efp": _int_val(norm.get("EFP")),
                "open_interest": _int_val(norm.get("OPEN INTEREST")),
            }
        )
    return rows


def build_vx_term_structure(raw_rows: list[dict[str, Any]], vix_spot_by_date: dict[str, float]) -> list[dict[str, Any]]:
    by_trade_date: dict[str, list[dict[str, Any]]] = {}
    for r in raw_rows:
        if r["days_to_expiry"] >= 1 and r["settle"] is not None and r["settle"] > 0:
            by_trade_date.setdefault(r["trade_date"], []).append(r)

    out: list[dict[str, Any]] = []
    for td in sorted(by_trade_date):
        curve = sorted(by_trade_date[td], key=lambda x: (x["days_to_expiry"], x["expiry_date"]))
        if len(curve) < 2:
            continue
        c1, c2 = curve[0], curve[1]
        d1, s1 = int(c1["days_to_expiry"]), float(c1["settle"])
        d2, s2 = int(c2["days_to_expiry"]), float(c2["settle"])
        spread = s2 - s1
        contango_pct = (s2 / s1 - 1.0) * 100.0 if s1 > 0 else None

        const_30d: float | None = None
        if d1 <= 30 <= d2 and d2 > d1:
            w = (30.0 - d1) / (d2 - d1)
            const_30d = s1 * (1.0 - w) + s2 * w
        elif d1 > 30:
            const_30d = s1
        else:
            for j in range(len(curve) - 1):
                a, b = curve[j], curve[j + 1]
                if a["days_to_expiry"] <= 30 <= b["days_to_expiry"] and b["days_to_expiry"] > a["days_to_expiry"]:
                    w = (30.0 - a["days_to_expiry"]) / (b["days_to_expiry"] - a["days_to_expiry"])
                    const_30d = float(a["settle"]) * (1.0 - w) + float(b["settle"]) * w
                    break

        spot = vix_spot_by_date.get(td)
        basis = (s1 - spot) if spot is not None else None
        ts_ms = int(c1["timestamp_ms"])
        out.append(
            {
                "trade_date": td,
                "timestamp_ms": ts_ms,
                "known_from_ms": ts_ms + US_CLOSE_OFFSET_MS,
                "vx1_expiry": c1["expiry_date"],
                "vx1_dte": d1,
                "vx1_settle": s1,
                "vx2_expiry": c2["expiry_date"],
                "vx2_dte": d2,
                "vx2_settle": s2,
                "vx1_vx2_spread": spread,
                "contango_pct": contango_pct,
                "constant_30d_vx": const_30d,
                "vix_spot_close": spot,
                "vx1_vix_basis": basis,
            }
        )
    return out


def sync_cboe_vol_and_vx(
    http: HttpSession,
    *,
    out_root: Path = MACRO_ROOT,
    meta_root: Path = MACRO_ONCHAIN_META_ROOT,
    start_year: int = 2013,
) -> dict[str, Any]:
    check_disk_floor()
    vol_rows: list[dict[str, Any]] = []
    idx_counts: dict[str, int] = {}
    vix_spot: dict[str, float] = {}
    for sym, fname in CBOE_INDICES.items():
        text = http.get_text(f"https://cdn.cboe.com/api/global/us_indices/daily_prices/{fname}", allow_404=True)
        if not text:
            continue
        parsed = parse_cboe_index_csv(text, sym)
        vol_rows.extend(parsed)
        idx_counts[sym] = len(parsed)
        if sym == "VIX":
            vix_spot = {r["date"]: float(r["close"]) for r in parsed}

    vol_rows.sort(key=lambda r: (r["symbol"], r["timestamp_ms"]))
    vol_bytes = atomic_write_parquet(
        pa.Table.from_pylist(vol_rows, schema=CBOE_VOL_SCHEMA), out_root / "cboe_vol_daily.parquet"
    )

    today = datetime.now(timezone.utc).date()
    end_year = today.year + 1
    months: list[tuple[int, int]] = []
    for y in range(start_year, end_year + 1):
        for m in range(1, 13):
            if y == end_year and m > min(12, today.month + 3):
                continue
            months.append((y, m))

    def _fetch_month(ym: tuple[int, int]) -> tuple[str | None, list[dict[str, Any]]]:
        from .common import PublicApiError

        y, m = ym
        base_exp = cfe_vx_expiry(y, m)
        sess = HttpSession(requests_per_second=6.0, max_retries=3, user_agent="Mozilla/5.0")
        for off in (0, -1, 1):
            exp = base_exp + timedelta(days=off)
            url = f"https://cdn.cboe.com/data/us/futures/market_statistics/historical_data/VX/VX_{exp.isoformat()}.csv"
            try:
                txt = sess.get_text(url, allow_404=True)
            except PublicApiError as exc:
                # CBOE S3 CDN returns HTTP 403 AccessDenied for non-existent contract CSV keys.
                if "HTTP 403" in str(exc) and "AccessDenied" in str(exc):
                    continue
                raise
            if txt and "Trade Date" in txt[:120]:
                return exp.isoformat(), parse_vx_futures_csv(txt, exp)
        return None, []

    dedup_raw: dict[tuple[str, str], dict[str, Any]] = {}
    found_contracts: list[str] = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(_fetch_month, ym) for ym in months]
        for fut in as_completed(futs):
            exp_iso, parsed = fut.result()
            if exp_iso:
                found_contracts.append(exp_iso)
                for r in parsed:
                    dedup_raw[(r["trade_date"], r["expiry_date"])] = r

    raw_rows = [dedup_raw[k] for k in sorted(dedup_raw)]
    term_rows = build_vx_term_structure(raw_rows, vix_spot)
    raw_bytes = atomic_write_parquet(
        pa.Table.from_pylist(raw_rows, schema=VX_RAW_SCHEMA), out_root / "cboe_vx_futures_raw.parquet"
    )
    term_bytes = atomic_write_parquet(
        pa.Table.from_pylist(term_rows, schema=VX_TERM_SCHEMA), out_root / "cboe_vx_term_structure_daily.parquet"
    )
    found_contracts.sort()
    atomic_write_json(
        meta_root / "cboe_vx_contracts.json",
        {
            "contracts_found": len(found_contracts),
            "first_expiry": found_contracts[0] if found_contracts else None,
            "last_expiry": found_contracts[-1] if found_contracts else None,
            "contracts": found_contracts,
        },
    )
    return {
        "vol_indices": idx_counts,
        "vol_rows": len(vol_rows),
        "vol_bytes": vol_bytes,
        "vx_contracts": len(found_contracts),
        "vx_raw_rows": len(raw_rows),
        "vx_raw_bytes": raw_bytes,
        "vx_term_rows": len(term_rows),
        "vx_term_bytes": term_bytes,
        "vx_date_range": [term_rows[0]["trade_date"], term_rows[-1]["trade_date"]] if term_rows else [],
    }


def parse_yahoo_chart(payload: dict[str, Any], *, ticker: str, symbol: str) -> list[dict[str, Any]]:
    results = (payload.get("chart") or {}).get("result") or []
    if not results:
        return []
    node = results[0]
    timestamps = node.get("timestamp") or []
    quote = ((node.get("indicators") or {}).get("quote") or [{}])[0]
    adj_list = (((node.get("indicators") or {}).get("adjclose") or [{}])[0]).get("adjclose") or []
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    vols = quote.get("volume") or []

    by_day: dict[str, dict[str, Any]] = {}
    for i, raw_ts in enumerate(timestamps):
        if raw_ts is None:
            continue
        close = _pos_float(closes[i] if i < len(closes) else None)
        if close is None:
            continue
        d_iso = ms_to_iso_date(int(raw_ts) * 1000)
        ts_ms = date_to_utc_ms(d_iso)
        adj = _pos_float(adj_list[i] if i < len(adj_list) else None)
        vol = _any_float(vols[i] if i < len(vols) else None)
        if vol is not None and vol < 0:
            vol = None
        by_day[d_iso] = {
            "symbol": symbol,
            "yahoo_ticker": ticker,
            "date": d_iso,
            "timestamp_ms": ts_ms,
            "known_from_ms": ts_ms + US_CLOSE_OFFSET_MS,
            "open": _pos_float(opens[i] if i < len(opens) else None),
            "high": _pos_float(highs[i] if i < len(highs) else None),
            "low": _pos_float(lows[i] if i < len(lows) else None),
            "close": close,
            "adj_close": adj,
            "volume": vol,
        }
    return [by_day[k] for k in sorted(by_day)]


def sync_yahoo_cross_asset(http: HttpSession, *, out_root: Path = MACRO_ROOT) -> dict[str, Any]:
    check_disk_floor()
    import time
    from urllib.parse import quote

    now_s = int(time.time()) + 86_400
    rows: list[dict[str, Any]] = []
    counts: dict[str, dict[str, Any]] = {}
    for ticker, sym in YAHOO_SYMBOLS:
        # Use explicit period1/period2 instead of range=max so Yahoo returns TRUE daily bars (not monthly downsamples).
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(ticker, safe='')}?period1=0&period2={now_s}&interval=1d"
        payload = http.get_json(url, allow_404=True)
        if not isinstance(payload, dict):
            continue
        parsed = parse_yahoo_chart(payload, ticker=ticker, symbol=sym)
        rows.extend(parsed)
        counts[sym] = {
            "ticker": ticker,
            "rows": len(parsed),
            "first": parsed[0]["date"] if parsed else None,
            "last": parsed[-1]["date"] if parsed else None,
        }
    rows.sort(key=lambda r: (r["symbol"], r["timestamp_ms"]))
    size_bytes = atomic_write_parquet(
        pa.Table.from_pylist(rows, schema=YAHOO_SCHEMA), out_root / "yahoo_cross_asset_daily.parquet"
    )
    return {"symbols": counts, "total_rows": len(rows), "bytes": size_bytes}


def sync_all_cross_asset(*, http: HttpSession | None = None, out_root: Path = MACRO_ROOT) -> dict[str, Any]:
    sess = http or HttpSession(requests_per_second=1.5, user_agent="Mozilla/5.0")
    return {
        "cboe": sync_cboe_vol_and_vx(sess, out_root=out_root),
        "yahoo": sync_yahoo_cross_asset(sess, out_root=out_root),
        "total_requests": sess.request_count,
    }
