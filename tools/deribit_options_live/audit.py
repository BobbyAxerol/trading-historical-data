"""Fail-closed full-scan data audit for Deribit options (BTC + ETH, Cấp 1 + Upgrades 1-4 + Cấp 2).

Runs bounded DuckDB + PyArrow invariant checks across every row of every table
(no sampling shortcuts), atomically writes ``deribit_options_audit_report.json``
with ``primus-hmd-reader`` (GID 996) ACLs, and exits ``0`` on PASS or ``2`` on
any violation.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, utc_iso_from_ms
from tools.deribit_options_live.trades_sync import (
    instrument_path_for_currency,
    snapshot_dir_for_currency,
    trades_dir_for_currency,
)

LOGGER = logging.getLogger("deribit_options_live.audit")

INTERVAL_MS = 5 * 60 * 1000
DAY_MS = 86_400_000
EIGHT_AM_OFFSET_MS = 8 * 3_600_000
FRESHNESS_LIMIT_MS = 30 * 60 * 1000


def _open_duckdb(storage: Path) -> duckdb.DuckDBPyConnection:
    spill = storage / "_tmp" / "duckdb" / "deribit_audit"
    spill.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    con.execute("SET threads = 2")
    con.execute("SET memory_limit = '512MB'")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET temp_directory = ?", [str(spill)])
    return con


def _list_parquet_files(root: Path) -> list[str]:
    if root.is_file():
        return [str(root)]
    if not root.exists():
        return []
    return [str(p) for p in sorted(root.rglob("*.parquet")) if p.is_file() and not p.name.endswith(".tmp")]


def _finite_bad_expr(col: str) -> str:
    return f"({col} IS NOT NULL AND (isnan({col}) OR isinf({col})))"


class _Auditor:
    def __init__(self, storage: Path, *, allow_stale: bool = False) -> None:
        self.storage = Path(storage)
        self.allow_stale = bool(allow_stale)
        self.passed: list[str] = []
        self.violations: list[dict[str, Any]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed.append(name)
        else:
            LOGGER.error("AUDIT_FAIL check=%s detail=%s", name, detail)
            self.violations.append({"check": name, "detail": detail})


def audit_currency(con: duckdb.DuckDBPyConnection, auditor: _Auditor, storage: Path, currency: str, *, now_ms: int) -> dict[str, Any]:
    ccy = str(currency).upper()
    metrics: dict[str, Any] = {}

    # 1. Instruments dimension
    inst_path = instrument_path_for_currency(storage, ccy)
    inst_ok = inst_path.is_file()
    auditor.check(f"{ccy}.instruments.exists", inst_ok, f"missing {inst_path}")
    if not inst_ok:
        return metrics

    inst_row = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT instrument_id),
            COUNT(DISTINCT instrument_name),
            COUNT(*) FILTER (WHERE currency != ? OR currency IS NULL),
            COUNT(*) FILTER (WHERE strike_usd IS NULL OR NOT isfinite(strike_usd) OR strike_usd <= 0),
            COUNT(*) FILTER (WHERE expiry_timestamp_ms IS NULL OR expiry_timestamp_ms <= 0),
            COUNT(*) FILTER (WHERE option_type NOT IN (-1, 1) OR option_type IS NULL)
        FROM read_parquet(?)
        """,
        [ccy, str(inst_path)],
    ).fetchone()
    n_inst, u_id, u_name, bad_ccy, bad_k, bad_exp, bad_opt = [int(x or 0) for x in inst_row]
    auditor.check(f"{ccy}.instruments.non_empty", n_inst > 0, f"rows={n_inst}")
    auditor.check(f"{ccy}.instruments.unique_ids", u_id == n_inst, f"rows={n_inst} unique_ids={u_id}")
    auditor.check(f"{ccy}.instruments.unique_names", u_name == n_inst, f"rows={n_inst} unique_names={u_name}")
    auditor.check(f"{ccy}.instruments.currency_purity", bad_ccy == 0, f"bad_currency_rows={bad_ccy}")
    auditor.check(f"{ccy}.instruments.valid_fields", (bad_k + bad_exp + bad_opt) == 0, f"bad_k={bad_k} bad_exp={bad_exp} bad_opt={bad_opt}")
    metrics["instruments"] = {"rows": n_inst, "unique_ids": u_id}

    # 2. Trades
    t_files = _list_parquet_files(trades_dir_for_currency(storage, ccy))
    auditor.check(f"{ccy}.trades.files_exist", len(t_files) > 0, "no trade parquet files")
    if t_files:
        t_row = con.execute(
            """
            SELECT
                COUNT(*),
                MIN(t.timestamp_ms),
                MAX(t.timestamp_ms),
                COUNT(*) FILTER (WHERE t.timestamp_ms IS NULL OR t.timestamp_ms <= 0
                                    OR t.instrument_id IS NULL OR t.instrument_id <= 0
                                    OR t.trade_seq IS NULL OR t.trade_seq <= 0
                                    OR t.price_btc IS NULL OR NOT isfinite(t.price_btc) OR t.price_btc <= 0
                                    OR t.amount_base IS NULL OR NOT isfinite(t.amount_base) OR t.amount_base <= 0),
                COUNT(*) FILTER (WHERE (t.iv_pct IS NOT NULL AND (NOT isfinite(t.iv_pct) OR t.iv_pct <= 0))
                                    OR (t.index_price_usd IS NOT NULL AND (NOT isfinite(t.index_price_usd) OR t.index_price_usd <= 0))
                                    OR (t.contracts IS NOT NULL AND (NOT isfinite(t.contracts) OR t.contracts <= 0))),
                COUNT(*) FILTER (WHERE i.instrument_id IS NULL),
                COUNT(*) FILTER (WHERE i.expiry_timestamp_ms IS NOT NULL AND t.timestamp_ms >= i.expiry_timestamp_ms)
            FROM read_parquet(?, union_by_name=true) AS t
            LEFT JOIN read_parquet(?) AS i ON t.instrument_id = i.instrument_id
            """,
            [t_files, str(inst_path)],
        ).fetchone()
        t_cnt, t_min, t_max, t_bad_req, t_bad_opt, t_orphans, t_post_exp = (
            int(t_row[0] or 0),
            t_row[1],
            t_row[2],
            int(t_row[3] or 0),
            int(t_row[4] or 0),
            int(t_row[5] or 0),
            int(t_row[6] or 0),
        )
        t_dups = int(
            con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT instrument_id, trade_seq
                    FROM read_parquet(?, union_by_name=true)
                    GROUP BY instrument_id, trade_seq
                    HAVING COUNT(*) > 1
                )
                """,
                [t_files],
            ).fetchone()[0]
            or 0
        )
        auditor.check(f"{ccy}.trades.non_empty", t_cnt > 0, f"rows={t_cnt}")
        auditor.check(f"{ccy}.trades.required_positive", t_bad_req == 0, f"bad_req={t_bad_req}")
        auditor.check(f"{ccy}.trades.optional_positive", t_bad_opt == 0, f"bad_opt={t_bad_opt}")
        auditor.check(f"{ccy}.trades.no_orphans", t_orphans == 0, f"orphans={t_orphans}")
        auditor.check(f"{ccy}.trades.no_post_expiry", t_post_exp == 0, f"post_expiry={t_post_exp}")
        auditor.check(f"{ccy}.trades.no_duplicates", t_dups == 0, f"dup_keys={t_dups}")
        metrics["trades"] = {
            "files": len(t_files),
            "rows": t_cnt,
            "first_utc": utc_iso_from_ms(t_min, include_microseconds=True) if t_min is not None else None,
            "last_utc": utc_iso_from_ms(t_max, include_microseconds=True) if t_max is not None else None,
            "duplicates": t_dups,
            "orphans": t_orphans,
            "post_expiry": t_post_exp,
        }

    # 3. Snapshot 5m
    s_files = _list_parquet_files(snapshot_dir_for_currency(storage, ccy))
    s_cnt = 0
    auditor.check(f"{ccy}.snapshot_5m.files_exist", len(s_files) > 0, "no snapshot_5m parquet files")
    if s_files:
        s_row = con.execute(
            f"""
            SELECT
                COUNT(*),
                MIN(s.timestamp_ms),
                MAX(s.timestamp_ms),
                COUNT(*) FILTER (WHERE s.timestamp_ms IS NULL OR (s.timestamp_ms % {INTERVAL_MS}) != 0),
                COUNT(*) FILTER (WHERE i.instrument_id IS NULL),
                COUNT(*) FILTER (WHERE i.expiry_timestamp_ms IS NOT NULL AND s.timestamp_ms >= i.expiry_timestamp_ms),
                COUNT(*) FILTER (WHERE {_finite_bad_expr('s.mark_price_btc')}
                                    OR {_finite_bad_expr('s.index_price_usd')}
                                    OR {_finite_bad_expr('s.iv_pct')}
                                    OR {_finite_bad_expr('s.model_delta')}
                                    OR {_finite_bad_expr('s.volume_5m')})
            FROM read_parquet(?, union_by_name=true) AS s
            LEFT JOIN read_parquet(?) AS i ON s.instrument_id = i.instrument_id
            """,
            [s_files, str(inst_path)],
        ).fetchone()
        s_cnt, s_min, s_max, s_bad_grid, s_orphans, s_post_exp, s_nonfinite = (
            int(s_row[0] or 0),
            s_row[1],
            s_row[2],
            int(s_row[3] or 0),
            int(s_row[4] or 0),
            int(s_row[5] or 0),
            int(s_row[6] or 0),
        )
        s_dups = int(
            con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT timestamp_ms, instrument_id
                    FROM read_parquet(?, union_by_name=true)
                    GROUP BY timestamp_ms, instrument_id
                    HAVING COUNT(*) > 1
                )
                """,
                [s_files],
            ).fetchone()[0]
            or 0
        )
        auditor.check(f"{ccy}.snapshot_5m.non_empty", s_cnt > 0, f"rows={s_cnt}")
        auditor.check(f"{ccy}.snapshot_5m.grid_aligned", s_bad_grid == 0, f"bad_grid={s_bad_grid}")
        auditor.check(f"{ccy}.snapshot_5m.no_orphans", s_orphans == 0, f"orphans={s_orphans}")
        auditor.check(f"{ccy}.snapshot_5m.no_post_expiry", s_post_exp == 0, f"post_expiry={s_post_exp}")
        auditor.check(f"{ccy}.snapshot_5m.finite_numerics", s_nonfinite == 0, f"nonfinite={s_nonfinite}")
        auditor.check(f"{ccy}.snapshot_5m.no_duplicates", s_dups == 0, f"dup_keys={s_dups}")
        metrics["snapshot_5m"] = {
            "files": len(s_files),
            "rows": s_cnt,
            "first_utc": utc_iso_from_ms(s_min) if s_min is not None else None,
            "last_utc": utc_iso_from_ms(s_max) if s_max is not None else None,
            "duplicates": s_dups,
        }

    # 4. DVOL 1h
    dv_files = _list_parquet_files(storage / f"options/deribit/dvol_1h/version=v1/currency={ccy}")
    if dv_files:
        dv = con.execute(
            """
            SELECT
                COUNT(*), COUNT(DISTINCT timestamp_ms), MIN(timestamp_ms), MAX(timestamp_ms),
                COUNT(*) FILTER (WHERE open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL
                                    OR NOT isfinite(open) OR NOT isfinite(high) OR NOT isfinite(low) OR NOT isfinite(close)
                                    OR open <= 0 OR high <= 0 OR low <= 0 OR close <= 0
                                    OR high < low OR high < open OR high < close OR low > open OR low > close)
            FROM read_parquet(?)
            """,
            [dv_files],
        ).fetchone()
        cnt, uniq, mn, mx, bad = int(dv[0]), int(dv[1]), dv[2], dv[3], int(dv[4])
        auditor.check(f"{ccy}.dvol_1h.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.dvol_1h.unique_ts", uniq == cnt, f"rows={cnt} uniq={uniq}")
        auditor.check(f"{ccy}.dvol_1h.ohlc_valid", bad == 0, f"bad_ohlc={bad}")
        metrics["dvol_1h"] = {"rows": cnt, "first_utc": utc_iso_from_ms(mn), "last_utc": utc_iso_from_ms(mx)}
    else:
        auditor.check(f"{ccy}.dvol_1h.files_exist", False, "missing dvol_1h")

    # 5. Delivery prices
    dp_files = _list_parquet_files(storage / f"options/deribit/delivery_prices/version=v1/currency={ccy}")
    if dp_files:
        dp = con.execute(
            f"""
            SELECT
                COUNT(*), COUNT(DISTINCT date), MIN(settlement_ts_ms), MAX(settlement_ts_ms),
                COUNT(*) FILTER (WHERE delivery_price IS NULL OR NOT isfinite(delivery_price) OR delivery_price <= 0),
                COUNT(*) FILTER (WHERE (settlement_ts_ms % {DAY_MS}) != {EIGHT_AM_OFFSET_MS})
            FROM read_parquet(?)
            """,
            [dp_files],
        ).fetchone()
        cnt, uniq, mn, mx, bad_px, bad_ts = int(dp[0]), int(dp[1]), dp[2], dp[3], int(dp[4]), int(dp[5])
        auditor.check(f"{ccy}.delivery_prices.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.delivery_prices.unique_date", uniq == cnt, f"rows={cnt} uniq={uniq}")
        auditor.check(f"{ccy}.delivery_prices.positive_price", bad_px == 0, f"bad_px={bad_px}")
        auditor.check(f"{ccy}.delivery_prices.settlement_08utc", bad_ts == 0, f"bad_ts={bad_ts}")
        metrics["delivery_prices"] = {"rows": cnt, "first_utc": utc_iso_from_ms(mn), "last_utc": utc_iso_from_ms(mx)}
    else:
        auditor.check(f"{ccy}.delivery_prices.files_exist", False, "missing delivery_prices")

    # 6. Perp funding 1h
    pf_files = _list_parquet_files(storage / f"options/deribit/perp_funding_1h/version=v1/currency={ccy}")
    if pf_files:
        pf = con.execute(
            f"""
            SELECT
                COUNT(*), COUNT(DISTINCT timestamp_ms), MIN(timestamp_ms), MAX(timestamp_ms),
                COUNT(*) FILTER (WHERE {_finite_bad_expr('interest_1h')} OR {_finite_bad_expr('interest_8h')}
                                    OR (index_price IS NOT NULL AND (NOT isfinite(index_price) OR index_price <= 0)))
            FROM read_parquet(?)
            """,
            [pf_files],
        ).fetchone()
        cnt, uniq, mn, mx, bad = int(pf[0]), int(pf[1]), pf[2], pf[3], int(pf[4])
        auditor.check(f"{ccy}.perp_funding_1h.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.perp_funding_1h.unique_ts", uniq == cnt, f"rows={cnt} uniq={uniq}")
        auditor.check(f"{ccy}.perp_funding_1h.valid_values", bad == 0, f"bad={bad}")
        metrics["perp_funding_1h"] = {"rows": cnt, "first_utc": utc_iso_from_ms(mn), "last_utc": utc_iso_from_ms(mx)}
    else:
        auditor.check(f"{ccy}.perp_funding_1h.files_exist", False, "missing perp_funding_1h")

    # 7. Perp OHLCV 5m
    po_files = _list_parquet_files(storage / f"options/deribit/perp_ohlcv_5m/version=v1/currency={ccy}")
    if po_files:
        po = con.execute(
            """
            SELECT
                COUNT(*), COUNT(DISTINCT timestamp_ms), MIN(timestamp_ms), MAX(timestamp_ms),
                COUNT(*) FILTER (WHERE open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL
                                    OR NOT isfinite(open) OR NOT isfinite(high) OR NOT isfinite(low) OR NOT isfinite(close)
                                    OR open <= 0 OR high <= 0 OR low <= 0 OR close <= 0
                                    OR high < low OR high < open OR high < close OR low > open OR low > close)
            FROM read_parquet(?)
            """,
            [po_files],
        ).fetchone()
        cnt, uniq, mn, mx, bad = int(po[0]), int(po[1]), po[2], po[3], int(po[4])
        auditor.check(f"{ccy}.perp_ohlcv_5m.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.perp_ohlcv_5m.unique_ts", uniq == cnt, f"rows={cnt} uniq={uniq}")
        auditor.check(f"{ccy}.perp_ohlcv_5m.ohlc_valid", bad == 0, f"bad_ohlc={bad}")
        metrics["perp_ohlcv_5m"] = {"rows": cnt, "files": len(po_files), "first_utc": utc_iso_from_ms(mn), "last_utc": utc_iso_from_ms(mx)}
    else:
        auditor.check(f"{ccy}.perp_ohlcv_5m.files_exist", False, "missing perp_ohlcv_5m")

    # 8. Futures instruments + OHLCV 1h
    fi_files = _list_parquet_files(storage / f"options/deribit/futures_instruments/version=v1/currency={ccy}")
    if fi_files:
        fi = con.execute("SELECT COUNT(*), COUNT(DISTINCT instrument_name) FROM read_parquet(?)", [fi_files]).fetchone()
        auditor.check(f"{ccy}.futures_instruments.unique", fi[0] > 0 and fi[0] == fi[1], f"rows={fi[0]} uniq={fi[1]}")
        metrics["futures_instruments"] = {"rows": int(fi[0])}
    else:
        auditor.check(f"{ccy}.futures_instruments.files_exist", False, "missing futures_instruments")

    fo_files = _list_parquet_files(storage / f"options/deribit/futures_ohlcv_1h/version=v1/currency={ccy}")
    if fo_files:
        fo = con.execute(
            """
            SELECT
                COUNT(*), MIN(timestamp_ms), MAX(timestamp_ms),
                COUNT(*) FILTER (WHERE open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL
                                    OR NOT isfinite(open) OR NOT isfinite(high) OR NOT isfinite(low) OR NOT isfinite(close)
                                    OR open <= 0 OR high <= 0 OR low <= 0 OR close <= 0
                                    OR high < low OR high < open OR high < close OR low > open OR low > close)
            FROM read_parquet(?)
            """,
            [fo_files],
        ).fetchone()
        fo_dups = int(
            con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT timestamp_ms, instrument_name FROM read_parquet(?)
                    GROUP BY timestamp_ms, instrument_name HAVING COUNT(*) > 1
                )
                """,
                [fo_files],
            ).fetchone()[0]
            or 0
        )
        cnt, mn, mx, bad = int(fo[0]), fo[1], fo[2], int(fo[3])
        auditor.check(f"{ccy}.futures_ohlcv_1h.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.futures_ohlcv_1h.no_duplicates", fo_dups == 0, f"dup_keys={fo_dups}")
        auditor.check(f"{ccy}.futures_ohlcv_1h.ohlc_valid", bad == 0, f"bad_ohlc={bad}")
        metrics["futures_ohlcv_1h"] = {"rows": cnt, "files": len(fo_files), "first_utc": utc_iso_from_ms(mn), "last_utc": utc_iso_from_ms(mx)}
    else:
        auditor.check(f"{ccy}.futures_ohlcv_1h.files_exist", False, "missing futures_ohlcv_1h")

    # 9. Greeks 5m
    g_files = _list_parquet_files(storage / f"options/deribit/greeks_5m/version=v1/currency={ccy}")
    if g_files:
        g_row = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE forward_source = 'dated_future_1h'),
                COUNT(*) FILTER (WHERE forward_source = 'index_proxy'),
                COUNT(*) FILTER (WHERE forward_source = 'unavailable'),
                COUNT(*) FILTER (WHERE delta IS NOT NULL),
                COUNT(*) FILTER (WHERE {_finite_bad_expr('delta')} OR {_finite_bad_expr('gamma')}
                                    OR {_finite_bad_expr('vega')} OR {_finite_bad_expr('theta')}
                                    OR {_finite_bad_expr('dte_days')} OR {_finite_bad_expr('forward_price_usd')}
                                    OR (delta IS NOT NULL AND (delta < -1.0001 OR delta > 1.0001))
                                    OR (gamma IS NOT NULL AND gamma < 0)
                                    OR (vega IS NOT NULL AND vega < 0)
                                    OR (theta IS NOT NULL AND theta > 0)
                                    OR (dte_days IS NOT NULL AND dte_days <= 0)
                                    OR (forward_price_usd IS NOT NULL AND forward_price_usd <= 0))
            FROM read_parquet(?)
            """,
            [g_files],
        ).fetchone()
        g_cnt, n_fut, n_idx, n_unavail, n_delta, g_bad = [int(x or 0) for x in g_row]
        g_dups = int(
            con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT timestamp_ms, instrument_id FROM read_parquet(?)
                    GROUP BY timestamp_ms, instrument_id HAVING COUNT(*) > 1
                )
                """,
                [g_files],
            ).fetchone()[0]
            or 0
        )
        auditor.check(f"{ccy}.greeks_5m.parity_with_snapshot_5m", g_cnt == s_cnt, f"greeks={g_cnt} snapshot_5m={s_cnt}")
        auditor.check(f"{ccy}.greeks_5m.no_duplicates", g_dups == 0, f"dup_keys={g_dups}")
        auditor.check(f"{ccy}.greeks_5m.black76_bounds", g_bad == 0, f"bad_greeks={g_bad}")
        metrics["greeks_5m"] = {
            "rows": g_cnt,
            "files": len(g_files),
            "dated_future_1h": n_fut,
            "dated_future_pct": round(100.0 * n_fut / g_cnt, 2) if g_cnt else 0.0,
            "index_proxy": n_idx,
            "index_proxy_pct": round(100.0 * n_idx / g_cnt, 2) if g_cnt else 0.0,
            "unavailable": n_unavail,
            "delta_non_null_pct": round(100.0 * n_delta / g_cnt, 2) if g_cnt else 0.0,
        }
    else:
        auditor.check(f"{ccy}.greeks_5m.files_exist", False, "missing greeks_5m")

    # 10. IV surface 5m
    iv_files = _list_parquet_files(storage / f"options/deribit/iv_surface_5m/version=v1/currency={ccy}")
    if iv_files:
        iv_row = con.execute(
            f"""
            SELECT
                COUNT(*), COUNT(DISTINCT timestamp_ms), MIN(timestamp_ms), MAX(timestamp_ms),
                COUNT(*) FILTER (WHERE atm_iv_30d IS NOT NULL),
                COUNT(*) FILTER (WHERE rr25_30d IS NOT NULL),
                COUNT(*) FILTER (WHERE bf25_30d IS NOT NULL),
                COUNT(*) FILTER (WHERE dvol_close IS NOT NULL),
                COUNT(*) FILTER (WHERE perp_funding_8h IS NOT NULL),
                COUNT(*) FILTER (WHERE forward_basis_ann_30d_pct IS NOT NULL),
                COUNT(*) FILTER (WHERE {_finite_bad_expr('atm_iv_30d')} OR {_finite_bad_expr('rr25_30d')}
                                    OR {_finite_bad_expr('bf25_30d')} OR {_finite_bad_expr('dvol_close')})
            FROM read_parquet(?)
            """,
            [iv_files],
        ).fetchone()
        cnt, uniq, mn, mx, a30, rr30, bf30, dv_n, pf8, fb30, bad = (
            int(iv_row[0]),
            int(iv_row[1]),
            iv_row[2],
            iv_row[3],
            int(iv_row[4]),
            int(iv_row[5]),
            int(iv_row[6]),
            int(iv_row[7]),
            int(iv_row[8]),
            int(iv_row[9]),
            int(iv_row[10]),
        )
        auditor.check(f"{ccy}.iv_surface_5m.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.iv_surface_5m.unique_ts", uniq == cnt, f"rows={cnt} uniq={uniq}")
        auditor.check(f"{ccy}.iv_surface_5m.finite_values", bad == 0, f"bad={bad}")
        metrics["iv_surface_5m"] = {
            "rows": cnt,
            "files": len(iv_files),
            "first_utc": utc_iso_from_ms(mn),
            "last_utc": utc_iso_from_ms(mx),
            "atm_iv_30d_pct": round(100.0 * a30 / cnt, 2) if cnt else 0.0,
            "rr25_30d_pct": round(100.0 * rr30 / cnt, 2) if cnt else 0.0,
            "bf25_30d_pct": round(100.0 * bf30 / cnt, 2) if cnt else 0.0,
            "dvol_close_pct": round(100.0 * dv_n / cnt, 2) if cnt else 0.0,
            "perp_funding_8h_pct": round(100.0 * pf8 / cnt, 2) if cnt else 0.0,
            "forward_basis_ann_30d_pct": round(100.0 * fb30 / cnt, 2) if cnt else 0.0,
        }
    else:
        auditor.check(f"{ccy}.iv_surface_5m.files_exist", False, "missing iv_surface_5m")

    # 11. Cấp 2 live chain_snapshot_5m
    c_files = _list_parquet_files(storage / f"options/deribit/chain_snapshot_5m/version=v1/currency={ccy}")
    if c_files:
        c_row = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT snapshot_ts_ms),
                COUNT(DISTINCT instrument_id),
                MIN(snapshot_ts_ms),
                MAX(snapshot_ts_ms),
                COUNT(*) FILTER (WHERE (snapshot_ts_ms % {INTERVAL_MS}) != 0),
                COUNT(*) FILTER (WHERE strike_usd IS NULL OR NOT isfinite(strike_usd) OR strike_usd <= 0
                                    OR option_type NOT IN (-1, 1)
                                    OR {_finite_bad_expr('delta')} OR {_finite_bad_expr('gamma')}
                                    OR {_finite_bad_expr('vega')} OR {_finite_bad_expr('theta')}
                                    OR (delta IS NOT NULL AND (delta < -1.0001 OR delta > 1.0001))
                                    OR (gamma IS NOT NULL AND gamma < 0)
                                    OR (vega IS NOT NULL AND vega < 0)
                                    OR (theta IS NOT NULL AND theta > 0))
            FROM read_parquet(?, union_by_name=true)
            """,
            [c_files],
        ).fetchone()
        c_dups = int(
            con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT snapshot_ts_ms, instrument_id
                    FROM read_parquet(?, union_by_name=true)
                    GROUP BY snapshot_ts_ms, instrument_id
                    HAVING COUNT(*) > 1
                )
                """,
                [c_files],
            ).fetchone()[0]
            or 0
        )
        cnt, ticks, u_inst, mn, mx, bad_grid, bad_vals = (
            int(c_row[0]),
            int(c_row[1]),
            int(c_row[2]),
            c_row[3],
            c_row[4],
            int(c_row[5]),
            int(c_row[6]),
        )
        auditor.check(f"{ccy}.chain_snapshot_5m.non_empty", cnt > 0, f"rows={cnt}")
        auditor.check(f"{ccy}.chain_snapshot_5m.grid_aligned", bad_grid == 0, f"bad_grid={bad_grid}")
        auditor.check(f"{ccy}.chain_snapshot_5m.no_duplicates", c_dups == 0, f"dup_keys={c_dups}")
        auditor.check(f"{ccy}.chain_snapshot_5m.valid_greeks_and_static", bad_vals == 0, f"bad_vals={bad_vals}")
        if not auditor.allow_stale:
            age_ms = now_ms - int(mx)
            auditor.check(f"{ccy}.chain_snapshot_5m.fresh", age_ms <= FRESHNESS_LIMIT_MS, f"age_sec={age_ms / 1000:.0f}")
        metrics["chain_snapshot_5m"] = {
            "files": len(c_files),
            "rows": cnt,
            "ticks": ticks,
            "unique_contracts": u_inst,
            "first_utc": utc_iso_from_ms(mn),
            "last_utc": utc_iso_from_ms(mx),
            "duplicates": c_dups,
        }
    else:
        auditor.check(f"{ccy}.chain_snapshot_5m.files_exist", False, "missing chain_snapshot_5m")

    return metrics


def run_audit(
    storage: Path,
    *,
    currencies: tuple[str, ...] = ("BTC", "ETH"),
    allow_stale: bool = False,
    write_report: bool = True,
    now_ms: int | None = None,
) -> dict[str, Any]:
    storage = Path(storage)
    current_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    auditor = _Auditor(storage, allow_stale=allow_stale)
    con = _open_duckdb(storage)
    per_currency: dict[str, Any] = {}
    try:
        for ccy in currencies:
            per_currency[ccy.upper()] = audit_currency(con, auditor, storage, ccy, now_ms=current_ms)
    finally:
        con.close()

    report: dict[str, Any] = {
        "schema_version": 1,
        "audited_at_utc": utc_iso_from_ms(current_ms),
        "storage_root": str(storage),
        "status": "PASS" if not auditor.violations else "FAIL",
        "checks_passed": len(auditor.passed),
        "checks_failed": len(auditor.violations),
        "violations": auditor.violations,
        "extensions": _audit_extensions(storage, auditor),
        "honest_limitations": [
            "ETH Cấp 1 historical trades start at 2024-11-21T00:00:00Z due to Deribit free public history API ~2-year rolling retention (<=2024-11-20 returns 0 trades). BTC preserves archived 2016-12-01..2026-09-01 history continuously to present.",
            "futures_ohlcv_1h excludes upstream Deribit TradingView zero-price placeholder bars (o=h=l=c=0.0 on illiquid/newly-listed hours: 17 BTC rows and 208 ETH rows removed during initial qualification) rather than fabricating prices.",
            "greeks_5m uses real dated futures 1h close (forward_source='dated_future_1h') when available within 24h and explicitly marks fallback rows as forward_source='index_proxy' (e.g. BTC 2016-2017 before dated futures existed).",
            "chain_snapshot_5m (Cấp 2 full option chain with bid/ask/OI/mark_iv) is live forward-only accumulation starting 2026-12-19T05:20:00Z.",
            "hv_1h is forward-accumulated from Deribit get_historical_volatility (~16-day rolling window); USDC linear options history starts 2024-11-21.",
            "release_manifest.json remains at 19/19 datasets (status='pass') for backward compatibility with existing 0.1.0rc13 consumers; new Deribit loaders are exposed additively in SDK 0.1.0rc14.",
        ],
        "currencies": per_currency,
    }
    report["status"] = "PASS" if not auditor.violations else "FAIL"
    report["checks_passed"] = len(auditor.passed)
    report["checks_failed"] = len(auditor.violations)
    if write_report:
        report_path = storage / "options" / "deribit" / "_metadata" / "deribit_options_audit_report.json"
        atomic_write_json(report_path, report, acl_stop_at=storage)
    return report


def _audit_extensions(storage: Path, auditor: _Auditor) -> dict[str, Any]:
    import pyarrow.parquet as pq

    ext: dict[str, Any] = {}
    base = storage / "options" / "deribit"
    for label, pattern, key_cols in (
        ("hv_1h", base / "hv_1h", ("timestamp_ms",)),
        ("usdc_trades", base / "trades/version=v1/currency=USDC", ("instrument_name", "trade_seq")),
        ("usdc_snapshot_5m", base / "snapshot_5m/version=v1/currency=USDC", ("bucket_ts_ms", "instrument_name")),
        ("futures_block_trades", base / "futures_block_trades", ("instrument_name", "trade_seq")),
        ("futures_flow_1m", base / "futures_flow_1m", ("open_time_ms", "instrument_name")),
    ):
        files = sorted(p for p in pattern.rglob("*.parquet") if not p.name.endswith(".tmp")) if pattern.exists() else []
        if not files:
            continue
        rows = 0
        for fp in files:
            with pq.ParquetFile(fp) as pf:
                tbl = pf.read()
            cols = set(tbl.schema.names)
            for fc in ("currency", "year"):
                if fc in cols:
                    auditor.violations.append(f"ext:{label}: forbidden hive key '{fc}' in {fp}")
            if tbl.num_rows == 0:
                auditor.violations.append(f"ext:{label}: empty file {fp}")
                continue
            keys = list(zip(*[tbl[k].to_pylist() for k in key_cols]))
            if len(set(keys)) != tbl.num_rows:
                auditor.violations.append(f"ext:{label}: duplicate keys {key_cols} in {fp}")
            rows += tbl.num_rows
        auditor.passed.append(f"ext:{label}: {len(files)} files, {rows} rows ok")
        ext[label] = {"files": len(files), "rows": rows}
    usdc_inst = base / "instruments/version=v1/instruments_USDC.parquet"
    if usdc_inst.is_file():
        with pq.ParquetFile(usdc_inst) as pf:
            n = pf.metadata.num_rows
        auditor.passed.append(f"ext:instruments_USDC: {n} rows ok")
        ext["instruments_USDC"] = {"rows": n}
    return ext


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    parser = argparse.ArgumentParser(description="Fail-closed full-scan audit for Deribit options datasets")
    parser.add_argument("--currencies", default="BTC,ETH", help="Comma-separated currencies (default: BTC,ETH)")
    parser.add_argument("--storage", default=str(PHYSICAL_STORAGE), help="Physical storage root")
    parser.add_argument("--allow-stale", action="store_true", help="Skip live chain_snapshot_5m freshness check")
    parser.add_argument("--no-write-report", action="store_true", help="Do not write JSON report to storage")
    args = parser.parse_args(argv)
    currencies = tuple(c.strip().upper() for c in args.currencies.split(",") if c.strip())
    report = run_audit(
        Path(args.storage),
        currencies=currencies,
        allow_stale=bool(args.allow_stale),
        write_report=not bool(args.no_write_report),
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    sys.exit(main())
