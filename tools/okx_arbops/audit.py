"""Fail-closed audit suite for all 7 datasets in crypto/okx_arbops_v1/."""

from __future__ import annotations

import gc
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    ARBOPS_META_ROOT,
    FUNDING_ROOT,
    MARK_INDEX_ROOT,
    OHLCV_ROOT,
    OPTION_TRADES_ROOT,
    PIT_META_ROOT,
    SPREAD_BOOK_ROOT,
    STAKING_ROOT,
    atomic_write_json,
    utc_iso_from_ms,
)
from .funding_full import MANDATORY_ALTSCALP, MANDATORY_COINM


def _parts_map(fp: Path) -> dict[str, str]:
    return {p.split("=", 1)[0]: p.split("=", 1)[1] for p in fp.parts if "=" in p}


def _audit_ohlcv(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"ohlcv missing under {root}"]
    files = sorted(root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"ohlcv has no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    by_series: dict[str, dict[str, Any]] = {}
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        pm = _parts_map(fp)
        key = f"{pm.get('market')}/{pm.get('bar')}/{pm.get('inst')}"
        se = by_series.setdefault(key, {"files": 0, "rows": 0, "bytes": 0, "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            for forb in ("market", "bar", "inst", "year", "month"):
                if forb in pf.schema_arrow.names:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            prev_ts: int | None = None
            dup_found = False
            non_mono = False
            bad = 0
            file_rows = 0
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                ots = tbl["open_time_ms"].to_pylist()
                kfs = tbl["known_from_ms"].to_pylist()
                opens = tbl["open"].to_pylist()
                highs = tbl["high"].to_pylist()
                lows = tbl["low"].to_pylist()
                closes = tbl["close"].to_pylist()
                del tbl
                for i in range(len(ots)):
                    ot = ots[i]
                    if prev_ts is not None:
                        if ot == prev_ts:
                            dup_found = True
                        elif ot < prev_ts:
                            non_mono = True
                    prev_ts = ot
                    o, h, lo, c = opens[i], highs[i], lows[i], closes[i]
                    if (
                        o is None
                        or h is None
                        or lo is None
                        or c is None
                        or not all(math.isfinite(x) and x > 0 for x in (o, h, lo, c))
                        or h < max(o, c)
                        or lo > min(o, c)
                        or kfs[i] < ot
                    ):
                        bad += 1
                    se["first_ms"] = ot if se["first_ms"] is None else min(se["first_ms"], ot)
                    se["last_ms"] = ot if se["last_ms"] is None else max(se["last_ms"], ot)
                file_rows += len(ots)
                del ots, kfs, opens, highs, lows, closes
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate open_time_ms")
        if non_mono:
            violations.append(f"{fp}: non-monotonic open_time_ms")
        if bad:
            violations.append(f"{fp}: {bad} invalid OHLC/causal rows")
        se["files"] += 1
        se["rows"] += file_rows
        se["bytes"] += sz
        total_rows += file_rows
    series_out = {
        k: {
            "files": v["files"],
            "rows": v["rows"],
            "bytes": v["bytes"],
            "first_utc": utc_iso_from_ms(v["first_ms"]),
            "last_utc": utc_iso_from_ms(v["last_ms"]),
        }
        for k, v in sorted(by_series.items())
    }
    return {"files": len(files), "rows": total_rows, "bytes": total_bytes, "series": series_out}, violations


def _audit_funding(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"funding_full missing under {root}"]
    files = sorted(root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"funding_full has no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    by_inst: dict[str, dict[str, Any]] = {}
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        inst = _parts_map(fp).get("inst", "UNKNOWN")
        ie = by_inst.setdefault(inst, {"rows": 0, "first_ms": None, "last_ms": None, "intervals": set()})
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        for forb in ("inst", "year"):
            if forb in tbl.schema.names:
                violations.append(f"{fp}: forbidden hive key '{forb}'")
        if tbl.num_rows == 0:
            violations.append(f"{fp}: empty parquet")
            continue
        fts = tbl["funding_time_ms"].to_pylist()
        frs = tbl["funding_rate"].to_pylist()
        ivs = tbl["funding_interval_hours"].to_pylist()
        kfs = tbl["known_from_ms"].to_pylist()
        if len(set(fts)) != len(fts):
            violations.append(f"{fp}: duplicate funding_time_ms")
        if any(fts[i] >= fts[i + 1] for i in range(len(fts) - 1)):
            violations.append(f"{fp}: non-monotonic funding_time_ms")
        bad = 0
        for i in range(len(fts)):
            fr = frs[i]
            iv = ivs[i]
            if fr is None or not math.isfinite(fr) or abs(fr) >= 0.25:
                bad += 1
            if iv is not None and (not math.isfinite(iv) or iv <= 0 or iv > 8.0):
                bad += 1
            if iv is not None:
                ie["intervals"].add(iv)
            if kfs[i] < fts[i]:
                bad += 1
        if bad:
            violations.append(f"{fp}: {bad} invalid funding rows")
        ie["rows"] += tbl.num_rows
        ie["first_ms"] = fts[0] if ie["first_ms"] is None else min(ie["first_ms"], fts[0])
        ie["last_ms"] = fts[-1] if ie["last_ms"] is None else max(ie["last_ms"], fts[-1])
        total_rows += tbl.num_rows

    for req in list(MANDATORY_COINM) + list(MANDATORY_ALTSCALP):
        if req not in by_inst:
            violations.append(f"funding_full missing mandatory symbol {req}")

    return {
        "files": len(files),
        "rows": total_rows,
        "bytes": total_bytes,
        "symbols_count": len(by_inst),
        "symbols": {
            k: {
                "rows": v["rows"],
                "first_utc": utc_iso_from_ms(v["first_ms"]),
                "last_utc": utc_iso_from_ms(v["last_ms"]),
                "intervals_h": sorted(v["intervals"]),
            }
            for k, v in sorted(by_inst.items())
        },
    }, violations


def _audit_staking(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"staking_apy missing under {root}"]
    files = sorted(root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"staking_apy has no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    by_asset: dict[str, dict[str, Any]] = {}
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        asset = _parts_map(fp).get("asset", "UNKNOWN")
        ae = by_asset.setdefault(asset, {"rows": 0, "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        for forb in ("asset", "year"):
            if forb in tbl.schema.names:
                violations.append(f"{fp}: forbidden hive key '{forb}'")
        ts = tbl["timestamp_ms"].to_pylist()
        apys = tbl["apy_annual"].to_pylist()
        if len(set(ts)) != len(ts):
            violations.append(f"{fp}: duplicate timestamp_ms")
        if any(ts[i] >= ts[i + 1] for i in range(len(ts) - 1)):
            violations.append(f"{fp}: non-monotonic timestamp_ms")
        if any(a is None or not math.isfinite(a) or a < 0 or a > 1.0 for a in apys):
            violations.append(f"{fp}: out-of-range apy_annual (must be in [0, 1])")
        ae["rows"] += tbl.num_rows
        if ts:
            ae["first_ms"] = ts[0] if ae["first_ms"] is None else min(ae["first_ms"], ts[0])
            ae["last_ms"] = ts[-1] if ae["last_ms"] is None else max(ae["last_ms"], ts[-1])
        total_rows += tbl.num_rows
    for req in ("BETH", "BNSOL"):
        if req not in by_asset:
            violations.append(f"staking_apy missing {req}")
    return {
        "files": len(files),
        "rows": total_rows,
        "bytes": total_bytes,
        "assets": {
            k: {"rows": v["rows"], "first_utc": utc_iso_from_ms(v["first_ms"]), "last_utc": utc_iso_from_ms(v["last_ms"])}
            for k, v in sorted(by_asset.items())
        },
    }, violations


def _audit_mark_index(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"mark_index missing under {root}"]
    files = sorted(root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"mark_index has no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    by_series: dict[str, dict[str, Any]] = {}
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        pm = _parts_map(fp)
        key = f"{pm.get('kind')}/{pm.get('bar')}/{pm.get('inst')}"
        se = by_series.setdefault(key, {"files": 0, "rows": 0, "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            for forb in ("kind", "bar", "inst", "year", "month"):
                if forb in pf.schema_arrow.names:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            prev_ts: int | None = None
            dup_found = False
            non_mono = False
            bad = 0
            file_rows = 0
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                ots = tbl["open_time_ms"].to_pylist()
                kfs = tbl["known_from_ms"].to_pylist()
                opens = tbl["open"].to_pylist()
                highs = tbl["high"].to_pylist()
                lows = tbl["low"].to_pylist()
                closes = tbl["close"].to_pylist()
                del tbl
                for i in range(len(ots)):
                    ot = ots[i]
                    if prev_ts is not None:
                        if ot == prev_ts:
                            dup_found = True
                        elif ot < prev_ts:
                            non_mono = True
                    prev_ts = ot
                    o, h, lo, c = opens[i], highs[i], lows[i], closes[i]
                    if (
                        o is None
                        or h is None
                        or lo is None
                        or c is None
                        or not all(math.isfinite(x) and x > 0 for x in (o, h, lo, c))
                        or h < max(o, c)
                        or lo > min(o, c)
                        or kfs[i] < ot
                    ):
                        bad += 1
                    se["first_ms"] = ot if se["first_ms"] is None else min(se["first_ms"], ot)
                    se["last_ms"] = ot if se["last_ms"] is None else max(se["last_ms"], ot)
                file_rows += len(ots)
                del ots, kfs, opens, highs, lows, closes
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate open_time_ms")
        if non_mono:
            violations.append(f"{fp}: non-monotonic open_time_ms")
        if bad:
            violations.append(f"{fp}: {bad} invalid mark/index OHLC rows")
        se["files"] += 1
        se["rows"] += file_rows
        total_rows += file_rows
    return {
        "files": len(files),
        "rows": total_rows,
        "bytes": total_bytes,
        "series": {
            k: {
                "files": v["files"],
                "rows": v["rows"],
                "first_utc": utc_iso_from_ms(v["first_ms"]),
                "last_utc": utc_iso_from_ms(v["last_ms"]),
            }
            for k, v in sorted(by_series.items())
        },
    }, violations


def _audit_pit(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"pit_metadata missing under {root}"]
    by_kind: dict[str, dict[str, Any]] = {}
    total_rows = 0
    total_bytes = 0
    files = sorted(root.rglob("*.parquet"))
    beth_tier1_ok = False
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        kind = _parts_map(fp).get("kind", "UNKNOWN")
        ke = by_kind.setdefault(kind, {"files": 0, "rows": 0, "dates": set()})
        with pq.ParquetFile(fp) as pf:
            tbl = pf.read()
        for forb in ("kind", "year"):
            if forb in tbl.schema.names:
                violations.append(f"{fp}: forbidden hive key '{forb}'")
        if tbl.num_rows == 0:
            violations.append(f"{fp}: empty parquet")
            continue
        ke["files"] += 1
        ke["rows"] += tbl.num_rows
        ke["dates"].update(tbl["snapshot_date"].to_pylist())
        total_rows += tbl.num_rows
        if kind == "discount_tiers":
            ccys = tbl["ccy"].to_pylist()
            tiers = tbl["tier"].to_pylist()
            if any(c == "BETH" and t == 1 for c, t in zip(ccys, tiers)):
                beth_tier1_ok = True
    for req in ("instruments", "discount_tiers", "position_tiers", "loan_quota"):
        if req not in by_kind or by_kind[req]["rows"] == 0:
            violations.append(f"pit_metadata missing/empty kind={req}")
    if not beth_tier1_ok:
        violations.append("pit_metadata discount_tiers missing BETH tier 1")
    return {
        "files": len(files),
        "rows": total_rows,
        "bytes": total_bytes,
        "kinds": {k: {"files": v["files"], "rows": v["rows"], "dates_count": len(v["dates"])} for k, v in sorted(by_kind.items())},
    }, violations


def _audit_option_trades(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"option_trades missing under {root}"]
    files = sorted(root.rglob("*.parquet"))
    if not files:
        return {"files": 0, "rows": 0, "bytes": 0}, [f"option_trades has no parquet files under {root}"]
    total_rows = 0
    total_bytes = 0
    by_fam: dict[str, dict[str, Any]] = {}
    for fp in files:
        sz = fp.stat().st_size
        total_bytes += sz
        fam = _parts_map(fp).get("inst_family", "UNKNOWN")
        fe = by_fam.setdefault(fam, {"files": 0, "rows": 0, "bytes": 0, "first_ms": None, "last_ms": None})
        with pq.ParquetFile(fp) as pf:
            for forb in ("inst_family", "year", "month"):
                if forb in pf.schema_arrow.names:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            prev_ts: int | None = None
            cur_ts_keys: set[tuple[str, int]] = set()
            dup_found = False
            non_mono = False
            bad = 0
            file_rows = 0
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                n_rg = tbl.num_rows
                ts = tbl["created_time_ms"].to_pylist()
                tids = tbl["trade_id"].to_pylist()
                insts = tbl["instrument_name"].to_pylist()
                otypes = tbl["option_type"].to_pylist()
                pxs = tbl["price"].to_pylist()
                szs = tbl["size"].to_pylist()
                del tbl
                for i in range(n_rg):
                    t = ts[i]
                    pk = (insts[i], tids[i])
                    if prev_ts is None or t > prev_ts:
                        prev_ts = t
                        cur_ts_keys = {pk}
                    elif t == prev_ts:
                        if pk in cur_ts_keys:
                            dup_found = True
                        else:
                            cur_ts_keys.add(pk)
                    else:
                        non_mono = True
                    if (
                        pxs[i] is None
                        or szs[i] is None
                        or not math.isfinite(pxs[i])
                        or not math.isfinite(szs[i])
                        or pxs[i] <= 0
                        or szs[i] <= 0
                        or otypes[i] not in ("C", "P")
                    ):
                        bad += 1
                    fe["first_ms"] = t if fe["first_ms"] is None else min(fe["first_ms"], t)
                    fe["last_ms"] = t if fe["last_ms"] is None else max(fe["last_ms"], t)
                file_rows += n_rg
                del ts, tids, insts, otypes, pxs, szs
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate (instrument_name, trade_id, created_time_ms)")
        if non_mono:
            violations.append(f"{fp}: non-monotonic created_time_ms")
        if bad:
            violations.append(f"{fp}: {bad} invalid option trade rows")
        fe["files"] += 1
        fe["rows"] += file_rows
        fe["bytes"] += sz
        total_rows += file_rows
    for req in ("BTC-USD", "ETH-USD"):
        if req not in by_fam:
            violations.append(f"option_trades missing {req}")
    return {
        "files": len(files),
        "rows": total_rows,
        "bytes": total_bytes,
        "families": {
            k: {
                "files": v["files"],
                "rows": v["rows"],
                "bytes": v["bytes"],
                "first_utc": utc_iso_from_ms(v["first_ms"]),
                "last_utc": utc_iso_from_ms(v["last_ms"]),
            }
            for k, v in sorted(by_fam.items())
        },
    }, violations


def _audit_spread_book(root: Path) -> tuple[dict[str, Any], list[str]]:
    violations: list[str] = []
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}, [f"spread_book missing under {root}"]
    candle_files = sorted((root / "kind=candles").rglob("*.parquet")) if (root / "kind=candles").exists() else []
    l5_files = sorted((root / "kind=book_l5").rglob("*.parquet")) if (root / "kind=book_l5").exists() else []
    if not candle_files:
        violations.append("spread_book kind=candles missing/empty")
    if not l5_files:
        violations.append("spread_book kind=book_l5 missing/empty")
    c_rows = 0
    c_bytes = 0
    c_spreads: set[str] = set()
    for fp in candle_files:
        sz = fp.stat().st_size
        c_bytes += sz
        c_spreads.add(_parts_map(fp).get("sprd", "UNKNOWN"))
        with pq.ParquetFile(fp) as pf:
            for forb in ("kind", "bar", "sprd", "year", "month"):
                if forb in pf.schema_arrow.names:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            prev_ts: int | None = None
            dup_found = False
            non_mono = False
            bad = 0
            file_rows = 0
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                ots = tbl["open_time_ms"].to_pylist()
                opens = tbl["open"].to_pylist()
                highs = tbl["high"].to_pylist()
                lows = tbl["low"].to_pylist()
                closes = tbl["close"].to_pylist()
                del tbl
                for i in range(len(ots)):
                    ot = ots[i]
                    if prev_ts is not None:
                        if ot == prev_ts:
                            dup_found = True
                        elif ot < prev_ts:
                            non_mono = True
                    prev_ts = ot
                    o, h, lo, c = opens[i], highs[i], lows[i], closes[i]
                    if (
                        o is None
                        or h is None
                        or lo is None
                        or c is None
                        or not all(math.isfinite(x) for x in (o, h, lo, c))
                        or h < max(o, c)
                        or lo > min(o, c)
                    ):
                        bad += 1
                file_rows += len(ots)
                del ots, opens, highs, lows, closes
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate open_time_ms")
        if non_mono:
            violations.append(f"{fp}: non-monotonic open_time_ms")
        if bad:
            violations.append(f"{fp}: {bad} invalid spread OHLC rows")
        c_rows += file_rows

    l5_rows = 0
    l5_bytes = 0
    crossed_info = 0
    for fp in l5_files:
        sz = fp.stat().st_size
        l5_bytes += sz
        with pq.ParquetFile(fp) as pf:
            for forb in ("kind", "year", "month", "day"):
                if forb in pf.schema_arrow.names:
                    violations.append(f"{fp}: forbidden hive key '{forb}'")
            if pf.metadata.num_rows == 0:
                violations.append(f"{fp}: empty parquet")
                continue
            prev_ts: int | None = None
            cur_ts_sids: set[str] = set()
            dup_found = False
            file_rows = 0
            for rg_idx in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg_idx)
                n_rg = tbl.num_rows
                sids = tbl["sprd_id"].to_pylist()
                ts = tbl["snapshot_ts_ms"].to_pylist()
                b1s = tbl["bid_px_1"].to_pylist()
                a1s = tbl["ask_px_1"].to_pylist()
                bd = tbl["bid_depth_5"].to_pylist()
                ad = tbl["ask_depth_5"].to_pylist()
                del tbl
                for i in range(n_rg):
                    t = ts[i]
                    sid = sids[i]
                    if prev_ts is None or t > prev_ts:
                        prev_ts = t
                        cur_ts_sids = {sid}
                    elif t == prev_ts:
                        if sid in cur_ts_sids:
                            dup_found = True
                        else:
                            cur_ts_sids.add(sid)
                    if bd[i] is None or ad[i] is None or not math.isfinite(bd[i]) or not math.isfinite(ad[i]) or bd[i] < 0 or ad[i] < 0:
                        violations.append(f"{fp}: invalid depth at row {file_rows + i}")
                        break
                    if b1s[i] is not None and a1s[i] is not None:
                        if not (math.isfinite(b1s[i]) and math.isfinite(a1s[i])):
                            violations.append(f"{fp}: non-finite top-of-book at row {file_rows + i}")
                            break
                        if b1s[i] > a1s[i]:
                            crossed_info += 1
                file_rows += n_rg
                del sids, ts, b1s, a1s, bd, ad
        gc.collect()
        pa.default_memory_pool().release_unused()
        if dup_found:
            violations.append(f"{fp}: duplicate (sprd_id, snapshot_ts_ms)")
        l5_rows += file_rows

    return {
        "files": len(candle_files) + len(l5_files),
        "rows": c_rows + l5_rows,
        "bytes": c_bytes + l5_bytes,
        "candles": {"files": len(candle_files), "rows": c_rows, "bytes": c_bytes, "spreads_count": len(c_spreads)},
        "book_l5": {"files": len(l5_files), "rows": l5_rows, "bytes": l5_bytes, "crossed_observations_info": crossed_info},
    }, violations


def audit_okx_arbops(
    *,
    ohlcv_root: Path = OHLCV_ROOT,
    funding_root: Path = FUNDING_ROOT,
    staking_root: Path = STAKING_ROOT,
    mark_index_root: Path = MARK_INDEX_ROOT,
    pit_root: Path = PIT_META_ROOT,
    option_trades_root: Path = OPTION_TRADES_ROOT,
    spread_root: Path = SPREAD_BOOK_ROOT,
    meta_root: Path = ARBOPS_META_ROOT,
    write_report: bool = True,
) -> dict[str, Any]:
    violations: list[str] = []
    checks: list[dict[str, Any]] = []
    for name, fn, path in (
        ("okx_arbops_ohlcv_1m", _audit_ohlcv, ohlcv_root),
        ("okx_arbops_funding_full", _audit_funding, funding_root),
        ("okx_arbops_staking_apy", _audit_staking, staking_root),
        ("okx_arbops_mark_index", _audit_mark_index, mark_index_root),
        ("okx_arbops_pit_metadata", _audit_pit, pit_root),
        ("okx_arbops_option_trades", _audit_option_trades, option_trades_root),
        ("okx_arbops_spread_book", _audit_spread_book, spread_root),
    ):
        summary, vs = fn(path)
        violations.extend(vs)
        checks.append({"dataset": name, **summary})

    rep = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if not violations else "FAIL",
        "violations_count": len(violations),
        "violations": violations,
        "total_bytes": sum(int(c.get("bytes", 0)) for c in checks),
        "checks": checks,
    }
    if write_report:
        atomic_write_json(meta_root / "okx_arbops_audit_report.json", rep)
    return rep


def main() -> int:
    rep = audit_okx_arbops()
    print(json.dumps(rep, indent=2, sort_keys=True), flush=True)
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
