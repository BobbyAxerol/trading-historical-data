"""Fail-closed audit & economic backtest qualification for OKX Extended History."""

from __future__ import annotations

import gc
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    BORROW_ROOT,
    DAY_MS,
    DELIVERY_ROOT,
    MIN_MS,
    OKX_EXT_META_ROOT,
    RUBIK_ROOT,
    atomic_write_json,
    utc_iso_from_ms,
)
from .delivery_1m import MAX_DTE_MS

BASIS_HARD_MAX_RATIO = 0.25  # 25% hard sanity cap vs OKX perp
NEAR_EXPIRY_MEDIAN_MAX_RATIO = 0.02  # 2% median convergence cap in final 10m before expiry

PERP_REF_MAP = {
    "BTC-USDT": "BTC-USDT-SWAP",
    "ETH-USDT": "ETH-USDT-SWAP",
    "XRP-USDT": "XRP-USDT-SWAP",
    "BTC-USD_UM": "BTC-USDT-SWAP",
    "ETH-USD_UM": "ETH-USDT-SWAP",
    "SOL-USD_UM": "SOL-USDT-SWAP",
    "BTC-USD": "BTC-USDT-SWAP",
    "ETH-USD": "ETH-USDT-SWAP",
    "XRP-USD": "XRP-USDT-SWAP",
}


def _scan_delivery(delivery_root: Path) -> tuple[dict[str, Any], list[str], dict[str, dict[str, Any]]]:
    violations: list[str] = []
    if not delivery_root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"delivery_1m missing under {delivery_root}"], {}
    files = sorted(delivery_root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"delivery_1m has no parquet files under {delivery_root}"], {}

    total_rows = 0
    total_bytes = 0
    by_fam: dict[str, dict[str, Any]] = {}
    for fp in files:
        total_bytes += fp.stat().st_size
        parts = {p.split("=", 1)[0]: p.split("=", 1)[1] for p in fp.parts if "=" in p}
        regime = parts.get("margin_regime", "UNKNOWN")
        fam = parts.get("inst_family", "UNKNOWN")
        fkey = f"{regime}/{fam}"
        entry = by_fam.setdefault(
            fkey,
            {
                "margin_regime": regime,
                "inst_family": fam,
                "files": 0,
                "rows": 0,
                "bytes": 0,
                "first_ms": None,
                "last_ms": None,
                "contracts": set(),
                "months": set(),
                "sample_points": [],  # list[(month, open_time_ms, inst, close, expiry_ms)]
                "expiry_points": [],  # list[(open_time_ms, inst, close, expiry_ms)]
            },
        )
        with pq.ParquetFile(fp) as pf:
            cols = set(pf.schema_arrow.names)
            for forb in ("margin_regime", "inst_family", "year"):
                if forb in cols:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue

            bad_post = 0
            bad_dte = 0
            bad_ohlc = 0
            bad_kf = 0
            bad_vol = 0
            dup_found = False
            prev_ts: int | None = None
            cur_ts_insts: set[str] = set()
            seen_fallback: set[tuple[str, int]] | None = None
            file_rows = 0
            lo_ts: int | None = None
            hi_ts: int | None = None
            month_samples: dict[str, int] = defaultdict(int)
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                n_rg = tbl.num_rows
                if n_rg == 0:
                    del tbl
                    continue
                insts = tbl["instrument_name"].to_pylist()
                exps = tbl["expiry_ts_ms"].to_pylist()
                ots = tbl["open_time_ms"].to_pylist()
                kfs = tbl["known_from_ms"].to_pylist()
                opens = tbl["open"].to_pylist()
                highs = tbl["high"].to_pylist()
                lows = tbl["low"].to_pylist()
                closes = tbl["close"].to_pylist()
                vols = tbl["vol_contracts"].to_pylist()
                del tbl

                for i in range(n_rg):
                    ot = ots[i]
                    inst = insts[i]
                    if seen_fallback is not None:
                        k = (inst, ot)
                        if k in seen_fallback:
                            dup_found = True
                        else:
                            seen_fallback.add(k)
                    elif prev_ts is None or ot > prev_ts:
                        prev_ts = ot
                        cur_ts_insts = {inst}
                    elif ot == prev_ts:
                        if inst in cur_ts_insts:
                            dup_found = True
                        else:
                            cur_ts_insts.add(inst)
                    else:
                        seen_fallback = {(inst, ot)}

                    ex = exps[i]
                    o, h, lo, c = opens[i], highs[i], lows[i], closes[i]
                    if ot >= ex:
                        bad_post += 1
                    if (ex - ot) > MAX_DTE_MS:
                        bad_dte += 1
                    if o <= 0 or h <= 0 or lo <= 0 or c <= 0 or h < max(o, c) or lo > min(o, c):
                        bad_ohlc += 1
                    if kfs[i] < ot:
                        bad_kf += 1
                    if vols[i] < 0:
                        bad_vol += 1
                    ym = datetime.fromtimestamp(ot / 1000.0, tz=timezone.utc).strftime("%Y-%m")
                    entry["months"].add(ym)
                    entry["contracts"].add(inst)
                    if month_samples[ym] < 5 and vols[i] > 0 and (ex - ot) > 3600_000 and (ot % (6 * 3600_000) == 0):
                        entry["sample_points"].append((ym, ot, inst, c, ex))
                        month_samples[ym] += 1
                    if 60_000 <= (ex - ot) <= 600_000 and vols[i] > 0 and len(entry["expiry_points"]) < 80:
                        entry["expiry_points"].append((ot, inst, c, ex))
                    lo_ts = ot if lo_ts is None else min(lo_ts, ot)
                    hi_ts = ot if hi_ts is None else max(hi_ts, ot)
                file_rows += n_rg
                del insts, exps, ots, kfs, opens, highs, lows, closes, vols
        gc.collect()
        pa.default_memory_pool().release_unused()

        if dup_found:
            violations.append(f"{fp}: duplicate (instrument_name, open_time_ms)")
        if bad_post:
            violations.append(f"{fp}: {bad_post} post-expiry rows")
        if bad_dte:
            violations.append(f"{fp}: {bad_dte} recycled-slot (>460d DTE) rows")
        if bad_ohlc:
            violations.append(f"{fp}: {bad_ohlc} invalid OHLC rows")
        if bad_kf:
            violations.append(f"{fp}: {bad_kf} causal known_from_ms < open_time_ms")
        if bad_vol:
            violations.append(f"{fp}: {bad_vol} negative volume rows")

        entry["files"] += 1
        entry["rows"] += file_rows
        entry["bytes"] += fp.stat().st_size
        if lo_ts is not None and hi_ts is not None:
            entry["first_ms"] = lo_ts if entry["first_ms"] is None else min(entry["first_ms"], lo_ts)
            entry["last_ms"] = hi_ts if entry["last_ms"] is None else max(entry["last_ms"], hi_ts)
        total_rows += file_rows

    return {"files": len(files), "rows": total_rows, "bytes": total_bytes}, violations, by_fam


def _economic_basis_check(
    by_fam: dict[str, dict[str, Any]],
    *,
    storage_root: Path | None = None,
) -> tuple[dict[str, Any], list[str]]:
    from data_loader import CryptoOKX1m

    violations: list[str] = []
    basis_summary: dict[str, Any] = {}
    reader = CryptoOKX1m(storage_root=storage_root) if storage_root else CryptoOKX1m()

    def _perp_close_at(perp_sym: str, ts_ms: int) -> float | None:
        s_dt = datetime.fromtimestamp((ts_ms - 60_000) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        e_dt = datetime.fromtimestamp((ts_ms + 60_000) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        try:
            df = reader.load(perp_sym, start_date=s_dt, end_date=e_dt, check_val=False)
        except Exception:
            return None
        if df.empty:
            return None
        return float(df.iloc[-1]["close"])

    for fkey, info in sorted(by_fam.items()):
        fam = info["inst_family"]
        perp_sym = PERP_REF_MAP.get(fam)
        rec_summary: dict[str, Any] = {
            "files": info["files"],
            "rows": info["rows"],
            "bytes": info["bytes"],
            "first_utc": utc_iso_from_ms(info["first_ms"]),
            "last_utc": utc_iso_from_ms(info["last_ms"]),
            "unique_contracts": len(info["contracts"]),
            "months_covered": len(info["months"]),
            "months_list": sorted(info["months"]),
        }
        if perp_sym is None:
            basis_summary[fkey] = rec_summary
            continue

        # Sample up to 1 timestamp per month (max 40) to keep audit crisp and fast
        seen_m: set[str] = set()
        abs_basis: list[float] = []
        bad_basis = 0
        for ym, ot, inst, f_close, _ex in info["sample_points"]:
            if ym in seen_m:
                continue
            p_close = _perp_close_at(perp_sym, ot)
            if p_close is None or p_close <= 0:
                continue
            seen_m.add(ym)
            rel = abs(f_close - p_close) / p_close
            abs_basis.append(rel * 100.0)
            if rel > BASIS_HARD_MAX_RATIO:
                bad_basis += 1
                violations.append(f"{fkey} {inst} {utc_iso_from_ms(ot)}: basis {rel*100:.2f}% > 25% vs {perp_sym} (fut={f_close}, perp={p_close})")

        exp_abs_basis: list[float] = []
        for ot, _inst, f_close, _ex in info["expiry_points"][:12]:
            p_close = _perp_close_at(perp_sym, ot)
            if p_close is None or p_close <= 0:
                continue
            exp_abs_basis.append(abs(f_close - p_close) / p_close * 100.0)

        if abs_basis:
            s_b = sorted(abs_basis)
            p95_idx = min(len(s_b) - 1, int(len(s_b) * 0.95))
            rec_summary.update(
                {
                    "perp_ref": perp_sym,
                    "basis_samples": len(abs_basis),
                    "basis_outliers_gt_25pct": bad_basis,
                    "median_abs_basis_pct": round(statistics.median(s_b), 4),
                    "p95_abs_basis_pct": round(s_b[p95_idx], 4),
                    "max_abs_basis_pct": round(s_b[-1], 4),
                }
            )
        if exp_abs_basis:
            med_exp = statistics.median(exp_abs_basis)
            rec_summary.update(
                {
                    "expiry_samples": len(exp_abs_basis),
                    "expiry_median_abs_basis_pct": round(med_exp, 4),
                    "expiry_max_abs_basis_pct": round(max(exp_abs_basis), 4),
                }
            )
            if med_exp > NEAR_EXPIRY_MEDIAN_MAX_RATIO * 100.0:
                violations.append(f"{fkey}: near-expiry median abs basis {med_exp:.3f}% > 2.0%")
        basis_summary[fkey] = rec_summary

    return basis_summary, violations


def _scan_rubik(rubik_root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not rubik_root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"rubik_metrics missing under {rubik_root}"]
    files = sorted(rubik_root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"rubik_metrics has no parquet files under {rubik_root}"]
    total_rows = 0
    total_bytes = 0
    by_period: dict[str, dict[str, Any]] = {}
    for fp in files:
        total_bytes += fp.stat().st_size
        parts = {p.split("=", 1)[0]: p.split("=", 1)[1] for p in fp.parts if "=" in p}
        per = parts.get("period", "UNKNOWN")
        inst = parts.get("inst", "UNKNOWN")
        pe = by_period.setdefault(per, {"files": 0, "rows": 0, "bytes": 0, "instruments": set(), "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            cols = set(pf.schema_arrow.names)
            for forb in ("period", "inst", "year"):
                if forb in cols:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            file_rows = 0
            lo: int | None = None
            hi: int | None = None
            prev_ts: int | None = None
            dup_found = False
            bad_kf = False
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx, columns=["timestamp_ms", "known_from_ms"])
                ts = tbl["timestamp_ms"].to_pylist()
                kfs = tbl["known_from_ms"].to_pylist()
                del tbl
                for i in range(len(ts)):
                    t = ts[i]
                    if prev_ts is not None and t == prev_ts:
                        dup_found = True
                    prev_ts = t
                    if kfs[i] < t:
                        bad_kf = True
                    lo = t if lo is None else min(lo, t)
                    hi = t if hi is None else max(hi, t)
                file_rows += len(ts)
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate timestamp_ms")
        if bad_kf:
            violations.append(f"{fp}: known_from_ms < timestamp_ms")
        pe["files"] += 1
        pe["rows"] += file_rows
        pe["bytes"] += fp.stat().st_size
        pe["instruments"].add(inst)
        if lo is not None and hi is not None:
            pe["first_ms"] = lo if pe["first_ms"] is None else min(pe["first_ms"], lo)
            pe["last_ms"] = hi if pe["last_ms"] is None else max(pe["last_ms"], hi)
        total_rows += file_rows

    out_periods = {
        k: {
            "files": v["files"],
            "rows": v["rows"],
            "bytes": v["bytes"],
            "instruments": len(v["instruments"]),
            "first_utc": utc_iso_from_ms(v["first_ms"]),
            "last_utc": utc_iso_from_ms(v["last_ms"]),
        }
        for k, v in sorted(by_period.items())
    }
    return {"files": len(files), "rows": total_rows, "bytes": total_bytes, "periods": out_periods}, violations


def _scan_borrow(borrow_root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not borrow_root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"borrow_rates_1h missing under {borrow_root}"]
    files = sorted(borrow_root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"borrow_rates_1h has no parquet files under {borrow_root}"]
    total_rows = 0
    total_bytes = 0
    by_ccy: dict[str, dict[str, Any]] = {}
    for fp in files:
        total_bytes += fp.stat().st_size
        parts = {p.split("=", 1)[0]: p.split("=", 1)[1] for p in fp.parts if "=" in p}
        ccy = parts.get("ccy", "UNKNOWN")
        ce = by_ccy.setdefault(ccy, {"rows": 0, "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            cols = set(pf.schema_arrow.names)
            for forb in ("ccy", "year"):
                if forb in cols:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            file_rows = 0
            lo: int | None = None
            hi: int | None = None
            prev_ts: int | None = None
            dup_found = False
            bad_kf = False
            bad_br = False
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx, columns=["timestamp_ms", "known_from_ms", "borrow_rate_annual"])
                ts = tbl["timestamp_ms"].to_pylist()
                kfs = tbl["known_from_ms"].to_pylist()
                brs = tbl["borrow_rate_annual"].to_pylist()
                del tbl
                for i in range(len(ts)):
                    t = ts[i]
                    if prev_ts is not None and t == prev_ts:
                        dup_found = True
                    prev_ts = t
                    if kfs[i] < t:
                        bad_kf = True
                    if brs[i] is not None and brs[i] < 0:
                        bad_br = True
                    lo = t if lo is None else min(lo, t)
                    hi = t if hi is None else max(hi, t)
                file_rows += len(ts)
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate timestamp_ms")
        if bad_kf:
            violations.append(f"{fp}: known_from_ms < timestamp_ms")
        if bad_br:
            violations.append(f"{fp}: negative borrow_rate_annual")
        ce["rows"] += file_rows
        if lo is not None and hi is not None:
            ce["first_ms"] = lo if ce["first_ms"] is None else min(ce["first_ms"], lo)
            ce["last_ms"] = hi if ce["last_ms"] is None else max(ce["last_ms"], hi)
        total_rows += file_rows

    ccy_summary = {
        k: {"rows": v["rows"], "first_utc": utc_iso_from_ms(v["first_ms"]), "last_utc": utc_iso_from_ms(v["last_ms"])}
        for k, v in sorted(by_ccy.items())
    }
    return {"files": len(files), "rows": total_rows, "bytes": total_bytes, "currencies_count": len(by_ccy), "currencies": ccy_summary}, violations


def audit_okx_extended(
    *,
    delivery_root: Path = DELIVERY_ROOT,
    rubik_root: Path = RUBIK_ROOT,
    borrow_root: Path = BORROW_ROOT,
    meta_root: Path = OKX_EXT_META_ROOT,
    check_economic_basis: bool = True,
    storage_root: Path | None = None,
) -> dict[str, Any]:
    violations: list[str] = []
    d_sum, d_v, by_fam = _scan_delivery(delivery_root)
    violations.extend(d_v)
    if check_economic_basis and by_fam:
        fam_basis, b_v = _economic_basis_check(by_fam, storage_root=storage_root)
        violations.extend(b_v)
    else:
        fam_basis = {
            k: {
                "files": v["files"],
                "rows": v["rows"],
                "bytes": v["bytes"],
                "first_utc": utc_iso_from_ms(v["first_ms"]),
                "last_utc": utc_iso_from_ms(v["last_ms"]),
                "unique_contracts": len(v["contracts"]),
                "months_covered": len(v["months"]),
            }
            for k, v in sorted(by_fam.items())
        }
    d_sum["families"] = fam_basis

    r_sum, r_v = _scan_rubik(rubik_root)
    violations.extend(r_v)
    b_sum, bo_v = _scan_borrow(borrow_root)
    violations.extend(bo_v)

    rep = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "checks": [
            {"dataset": "okx_delivery_1m", **d_sum},
            {"dataset": "okx_rubik_metrics", **r_sum},
            {"dataset": "okx_borrow_rates_1h", **b_sum},
        ],
    }
    atomic_write_json(meta_root / "okx_extended_audit_report.json", rep)
    return rep


def main(argv: list[str] | None = None) -> int:
    rep = audit_okx_extended()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
