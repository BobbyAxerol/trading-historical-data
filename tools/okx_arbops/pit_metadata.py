"""Module 1D (part 2): Daily append-only OKX PIT Metadata & Risk Rules snapshots."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from .common import (
    PIT_META_ROOT,
    check_floor_safe,
    finite_float,
    int_or_none,
    make_rest_session,
    overlap_merge_parquet,
    utc_ms_now,
)

# Strictly omits Hive keys: kind, year.
INSTRUMENTS_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("snapshot_date", pa.string()),
        ("inst_type", pa.string()),
        ("inst_id", pa.string()),
        ("inst_family", pa.string()),
        ("uly", pa.string()),
        ("base_ccy", pa.string()),
        ("quote_ccy", pa.string()),
        ("settle_ccy", pa.string()),
        ("ct_type", pa.string()),
        ("ct_val", pa.float64()),
        ("ct_mult", pa.float64()),
        ("ct_val_ccy", pa.string()),
        ("lot_sz", pa.float64()),
        ("min_sz", pa.float64()),
        ("tick_sz", pa.float64()),
        ("max_mkt_sz", pa.float64()),
        ("list_time_ms", pa.int64()),
        ("exp_time_ms", pa.int64()),
        ("strike", pa.float64()),
        ("opt_type", pa.string()),
        ("state", pa.string()),
        ("known_from_ms", pa.int64()),
    ]
)

DISCOUNT_TIERS_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("snapshot_date", pa.string()),
        ("ccy", pa.string()),
        ("tier", pa.int32()),
        ("min_amt", pa.float64()),
        ("max_amt", pa.float64()),
        ("discount_rate", pa.float64()),
        ("liq_penalty_rate", pa.float64()),
        ("dis_ccy_eq", pa.float64()),
        ("min_discount_rate", pa.float64()),
        ("collateral_restrict", pa.bool_()),
        ("known_from_ms", pa.int64()),
    ]
)

POSITION_TIERS_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("snapshot_date", pa.string()),
        ("inst_type", pa.string()),
        ("inst_family", pa.string()),
        ("tier", pa.int32()),
        ("min_sz", pa.float64()),
        ("max_sz", pa.float64()),
        ("mmr", pa.float64()),
        ("imr", pa.float64()),
        ("max_lever", pa.float64()),
        ("opt_mgn_factor", pa.float64()),
        ("quote_max_loan", pa.float64()),
        ("base_max_loan", pa.float64()),
        ("known_from_ms", pa.int64()),
    ]
)

LOAN_QUOTA_SCHEMA = pa.schema(
    [
        ("snapshot_ts_ms", pa.int64()),
        ("snapshot_date", pa.string()),
        ("ccy", pa.string()),
        ("basic_rate", pa.float64()),
        ("quota", pa.float64()),
        ("vip_level", pa.string()),
        ("loan_quota_coef", pa.float64()),
        ("known_from_ms", pa.int64()),
    ]
)

INST_TYPES_OPT: tuple[tuple[str, str | None], ...] = (
    ("SPOT", None),
    ("SWAP", None),
    ("FUTURES", None),
    ("OPTION", "BTC-USD"),
    ("OPTION", "ETH-USD"),
)
DISCOUNT_CCYS: tuple[str, ...] = ("BETH", "ETH", "BTC", "USDC", "USDT", "SOL")
POSITION_TIER_TARGETS: tuple[tuple[str, str], ...] = (
    ("SWAP", "BTC-USDT"),
    ("SWAP", "ETH-USDT"),
    ("SWAP", "SOL-USDT"),
    ("SWAP", "BTC-USD"),
    ("SWAP", "ETH-USD"),
    ("FUTURES", "BTC-USD"),
    ("FUTURES", "ETH-USD"),
    ("FUTURES", "BTC-USD_UM"),
    ("FUTURES", "ETH-USD_UM"),
    ("FUTURES", "SOL-USD_UM"),
    ("OPTION", "BTC-USD"),
    ("OPTION", "ETH-USD"),
)


def _today_day_anchor(now_ms: int) -> tuple[int, str, str]:
    dt = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc)
    s_date = dt.strftime("%Y-%m-%d")
    yr = dt.strftime("%Y")
    # Anchor daily PIT snapshot key deterministically per UTC date so reruns overwrite cleanly.
    day_ts = int(datetime(dt.year, dt.month, dt.day, tzinfo=timezone.utc).timestamp() * 1000)
    return day_ts, s_date, yr


def _write_pit(root: Path, kind: str, yr: str, rows: list[dict[str, Any]], schema: pa.Schema, key_fn: Any) -> int:
    if not rows:
        return 0
    check_floor_safe()
    dst = root / f"kind={kind}" / f"year={yr}" / "part-000.parquet"
    return overlap_merge_parquet(
        dst,
        rows,
        schema,
        ts_col="snapshot_ts_ms",
        key_fn=key_fn,
        sort_cols=[("snapshot_ts_ms", "ascending")],
    )


def sync_pit_metadata(*, root: Path = PIT_META_ROOT, rest_rps: float = 2.5) -> dict[str, Any]:
    rest = make_rest_session(rest_rps)
    now_ms = utc_ms_now()
    day_ts, s_date, yr = _today_day_anchor(now_ms)
    # 1. Instruments
    inst_rows: list[dict[str, Any]] = []
    for itype, ifam in INST_TYPES_OPT:
        params: dict[str, str] = {"instType": itype}
        if ifam:
            params["instFamily"] = ifam
        payload = rest.get_json("/api/v5/public/instruments", params=params)
        if str(payload.get("code", "0")) != "0":
            continue
        for item in payload.get("data") or []:
            iid = str(item.get("instId") or "").strip()
            if not iid:
                continue
            inst_rows.append(
                {
                    "snapshot_ts_ms": day_ts,
                    "snapshot_date": s_date,
                    "inst_type": str(item.get("instType") or itype),
                    "inst_id": iid,
                    "inst_family": str(item.get("instFamily") or ""),
                    "uly": str(item.get("uly") or ""),
                    "base_ccy": str(item.get("baseCcy") or ""),
                    "quote_ccy": str(item.get("quoteCcy") or ""),
                    "settle_ccy": str(item.get("settleCcy") or ""),
                    "ct_type": str(item.get("ctType") or ""),
                    "ct_val": finite_float(item.get("ctVal")),
                    "ct_mult": finite_float(item.get("ctMult")),
                    "ct_val_ccy": str(item.get("ctValCcy") or ""),
                    "lot_sz": finite_float(item.get("lotSz")),
                    "min_sz": finite_float(item.get("minSz")),
                    "tick_sz": finite_float(item.get("tickSz")),
                    "max_mkt_sz": finite_float(item.get("maxMktSz")),
                    "list_time_ms": int_or_none(item.get("listTime")),
                    "exp_time_ms": int_or_none(item.get("expTime")),
                    "strike": finite_float(item.get("stk")),
                    "opt_type": str(item.get("optType") or ""),
                    "state": str(item.get("state") or ""),
                    "known_from_ms": now_ms,
                }
            )

    # 2. Discount tiers
    disc_rows: list[dict[str, Any]] = []
    for ccy in DISCOUNT_CCYS:
        payload = rest.get_json("/api/v5/public/discount-rate-interest-free-quota", params={"ccy": ccy})
        if str(payload.get("code", "0")) != "0":
            continue
        for item in payload.get("data") or []:
            min_dr = finite_float(item.get("minDiscountRate"))
            restrict = bool(item.get("collateralRestrict", False))
            for det in item.get("details") or []:
                tier = int_or_none(det.get("tier"))
                if tier is None:
                    continue
                disc_rows.append(
                    {
                        "snapshot_ts_ms": day_ts,
                        "snapshot_date": s_date,
                        "ccy": str(item.get("ccy") or ccy),
                        "tier": tier,
                        "min_amt": finite_float(det.get("minAmt")),
                        "max_amt": finite_float(det.get("maxAmt")),
                        "discount_rate": finite_float(det.get("discountRate")),
                        "liq_penalty_rate": finite_float(det.get("liqPenaltyRate")),
                        "dis_ccy_eq": finite_float(det.get("disCcyEq")),
                        "min_discount_rate": min_dr,
                        "collateral_restrict": restrict,
                        "known_from_ms": now_ms,
                    }
                )

    # 3. Position tiers
    pos_rows: list[dict[str, Any]] = []
    for itype, ifam in POSITION_TIER_TARGETS:
        payload = rest.get_json(
            "/api/v5/public/position-tiers",
            params={"instType": itype, "tdMode": "cross", "instFamily": ifam},
        )
        if str(payload.get("code", "0")) != "0":
            continue
        for item in payload.get("data") or []:
            tier = int_or_none(item.get("tier"))
            if tier is None:
                continue
            pos_rows.append(
                {
                    "snapshot_ts_ms": day_ts,
                    "snapshot_date": s_date,
                    "inst_type": itype,
                    "inst_family": ifam,
                    "tier": tier,
                    "min_sz": finite_float(item.get("minSz")),
                    "max_sz": finite_float(item.get("maxSz")),
                    "mmr": finite_float(item.get("mmr")),
                    "imr": finite_float(item.get("imr")),
                    "max_lever": finite_float(item.get("maxLever")),
                    "opt_mgn_factor": finite_float(item.get("optMgnFactor")),
                    "quote_max_loan": finite_float(item.get("quoteMaxLoan")),
                    "base_max_loan": finite_float(item.get("baseMaxLoan")),
                    "known_from_ms": now_ms,
                }
            )

    # 4. Interest rate loan quota
    loan_rows: list[dict[str, Any]] = []
    payload = rest.get_json("/api/v5/public/interest-rate-loan-quota")
    if str(payload.get("code", "0")) == "0":
        for block in payload.get("data") or []:
            basic_map: dict[str, tuple[float | None, float | None]] = {}
            for b in block.get("basic") or []:
                ccy = str(b.get("ccy") or "").upper()
                if ccy:
                    basic_map[ccy] = (finite_float(b.get("rate")), finite_float(b.get("quota")))
            # Store baseline row per ccy (vip_level='BASIC') plus VIP rows where provided
            for ccy, (rate, quota) in sorted(basic_map.items()):
                loan_rows.append(
                    {
                        "snapshot_ts_ms": day_ts,
                        "snapshot_date": s_date,
                        "ccy": ccy,
                        "basic_rate": rate,
                        "quota": quota,
                        "vip_level": "BASIC",
                        "loan_quota_coef": 1.0,
                        "known_from_ms": now_ms,
                    }
                )
            for v in block.get("vip") or []:
                lvl = str(v.get("level") or "")
                coef = finite_float(v.get("loanQuotaCoef"))
                if lvl:
                    loan_rows.append(
                        {
                            "snapshot_ts_ms": day_ts,
                            "snapshot_date": s_date,
                            "ccy": "ALL",
                            "basic_rate": None,
                            "quota": None,
                            "vip_level": lvl,
                            "loan_quota_coef": coef,
                            "known_from_ms": now_ms,
                        }
                    )

    w_inst = _write_pit(root, "instruments", yr, inst_rows, INSTRUMENTS_SCHEMA, lambda r: (r["snapshot_date"], r["inst_type"], r["inst_id"]))
    w_disc = _write_pit(root, "discount_tiers", yr, disc_rows, DISCOUNT_TIERS_SCHEMA, lambda r: (r["snapshot_date"], r["ccy"], int(r["tier"])))
    w_pos = _write_pit(
        root,
        "position_tiers",
        yr,
        pos_rows,
        POSITION_TIERS_SCHEMA,
        lambda r: (r["snapshot_date"], r["inst_type"], r["inst_family"], int(r["tier"])),
    )
    w_loan = _write_pit(root, "loan_quota", yr, loan_rows, LOAN_QUOTA_SCHEMA, lambda r: (r["snapshot_date"], r["ccy"], r["vip_level"]))

    summary = {
        "snapshot_date": s_date,
        "instruments_fetched": len(inst_rows),
        "instruments_year_total": w_inst,
        "discount_tiers_fetched": len(disc_rows),
        "discount_tiers_year_total": w_disc,
        "position_tiers_fetched": len(pos_rows),
        "position_tiers_year_total": w_pos,
        "loan_quota_fetched": len(loan_rows),
        "loan_quota_year_total": w_loan,
        "rest_requests": rest.request_count,
    }
    print(
        f"[arbops.pit] {s_date}: inst={len(inst_rows)} disc={len(disc_rows)} pos={len(pos_rows)} loan={len(loan_rows)}",
        flush=True,
    )
    return summary
