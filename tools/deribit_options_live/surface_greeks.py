"""Offline derived Black-76 Greeks (``greeks_5m``) and IV surface (``iv_surface_5m``).

Uses DuckDB ``ASOF LEFT JOIN`` to match each 5m option snapshot with:
* Real dated-future forward price ``F(t, T)`` from ``futures_ohlcv_1h`` (max staleness 24h),
  falling back cleanly to ``index_price_usd`` (``forward_source='index_proxy'``);
* ``perp_ohlcv_5m``, ``perp_funding_1h`` (max staleness 4h), and ``dvol_1h`` (max staleness 4h).

Greeks are computed with vectorized NumPy Abramowitz & Stegun 7.1.26 ``erf``
(max error < 1.5e-7 vs ``math.erf``), zero extra dependencies.

Parquet files omit Hive partition columns (``currency``, ``year``) so both DuckDB
``hive_partitioning=true`` and ``pyarrow.parquet.read_table(dir)`` succeed cleanly.
"""

from __future__ import annotations

import gc
import logging
import math
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from tools.deribit_options_live.common import atomic_write_parquet, black76_greeks, utc_iso_from_ms
from tools.deribit_options_live.trades_sync import instrument_path_for_currency, snapshot_dir_for_currency

LOGGER = logging.getLogger("deribit_options_live.surface_greeks")

DAY_MS = 86_400_000.0
MAX_FUTURE_STALENESS_MS = 24 * 3_600_000
MAX_CONTEXT_STALENESS_MS = 4 * 3_600_000
TENOR_TARGETS = (7, 14, 30, 60, 90)
INV_SQRT_2 = 1.0 / math.sqrt(2.0)
INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)


def greeks_5m_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("instrument_id", pa.uint32(), nullable=False),
            pa.field("forward_price_usd", pa.float64(), nullable=True),
            pa.field("forward_source", pa.string(), nullable=False),
            pa.field("dte_days", pa.float32(), nullable=True),
            pa.field("delta", pa.float32(), nullable=True),
            pa.field("gamma", pa.float32(), nullable=True),
            pa.field("vega", pa.float32(), nullable=True),
            pa.field("theta", pa.float32(), nullable=True),
        ]
    )


def iv_surface_5m_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("timestamp_ms", pa.int64(), nullable=False),
            pa.field("spot_index_usd", pa.float64(), nullable=True),
            pa.field("perp_close_usd", pa.float64(), nullable=True),
            pa.field("perp_basis_bps", pa.float32(), nullable=True),
            pa.field("perp_funding_1h", pa.float64(), nullable=True),
            pa.field("perp_funding_8h", pa.float64(), nullable=True),
            pa.field("dvol_close", pa.float32(), nullable=True),
            pa.field("atm_iv_7d", pa.float32(), nullable=True),
            pa.field("atm_iv_14d", pa.float32(), nullable=True),
            pa.field("atm_iv_30d", pa.float32(), nullable=True),
            pa.field("atm_iv_60d", pa.float32(), nullable=True),
            pa.field("atm_iv_90d", pa.float32(), nullable=True),
            pa.field("rr25_7d", pa.float32(), nullable=True),
            pa.field("rr25_30d", pa.float32(), nullable=True),
            pa.field("bf25_7d", pa.float32(), nullable=True),
            pa.field("bf25_30d", pa.float32(), nullable=True),
            pa.field("term_slope_30_7", pa.float32(), nullable=True),
            pa.field("term_slope_90_30", pa.float32(), nullable=True),
            pa.field("forward_basis_ann_30d_pct", pa.float32(), nullable=True),
            pa.field("atm_gamma_30d", pa.float32(), nullable=True),
            pa.field("atm_vega_30d", pa.float32(), nullable=True),
            pa.field("atm_theta_30d", pa.float32(), nullable=True),
            pa.field("active_contracts", pa.uint16(), nullable=False),
            pa.field("eligible_contracts", pa.uint16(), nullable=False),
            pa.field("total_volume_5m", pa.float32(), nullable=False),
            pa.field("call_volume_5m", pa.float32(), nullable=False),
            pa.field("put_volume_5m", pa.float32(), nullable=False),
            pa.field("put_call_vol_ratio", pa.float32(), nullable=True),
        ]
    )


def _erf_vec(x: np.ndarray) -> np.ndarray:
    """Abramowitz & Stegun 7.1.26 erf approximation (max abs err < 1.5e-7)."""
    ax = np.abs(x)
    t = 1.0 / (1.0 + 0.3275911 * ax)
    poly = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t
    return np.sign(x) * (1.0 - poly * np.exp(-ax * ax))


def compute_black76_vectorized(
    forward: np.ndarray,
    strike: np.ndarray,
    dte_days: np.ndarray,
    iv_pct: np.ndarray,
    option_type: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Return float32 arrays (delta, gamma, vega_per_1pct, theta_per_day) with NaN for invalid inputs."""
    n = len(forward)
    delta = np.full(n, np.nan, dtype=np.float64)
    gamma = np.full(n, np.nan, dtype=np.float64)
    vega = np.full(n, np.nan, dtype=np.float64)
    theta = np.full(n, np.nan, dtype=np.float64)

    valid = (
        np.isfinite(forward)
        & (forward > 0.0)
        & np.isfinite(strike)
        & (strike > 0.0)
        & np.isfinite(dte_days)
        & (dte_days > 0.0)
        & np.isfinite(iv_pct)
        & (iv_pct > 0.0)
        & ((option_type == 1) | (option_type == -1))
    )
    if not np.any(valid):
        return (
            delta.astype(np.float32),
            gamma.astype(np.float32),
            vega.astype(np.float32),
            theta.astype(np.float32),
        )

    f = forward[valid]
    k = strike[valid]
    t = dte_days[valid] / 365.0
    sigma = iv_pct[valid] / 100.0
    opt = option_type[valid]

    sqrt_t = np.sqrt(t)
    denom = sigma * sqrt_t
    ok = np.isfinite(denom) & (denom > 0.0)
    if np.any(ok):
        f = f[ok]
        k = k[ok]
        t = t[ok]
        sigma = sigma[ok]
        opt = opt[ok]
        sqrt_t = sqrt_t[ok]
        denom = denom[ok]

        d1 = (np.log(f / k) + 0.5 * sigma * sigma * t) / denom
        nd1 = 0.5 * (1.0 + _erf_vec(d1 * INV_SQRT_2))
        pdf_d1 = np.exp(-0.5 * d1 * d1) * INV_SQRT_2PI

        d_val = np.where(opt == 1, nd1, nd1 - 1.0)
        g_val = pdf_d1 / (f * denom)
        v_val = f * pdf_d1 * sqrt_t / 100.0
        th_val = -(f * pdf_d1 * sigma) / (2.0 * sqrt_t) / 365.0

        finite_ok = np.isfinite(d_val) & np.isfinite(g_val) & np.isfinite(v_val) & np.isfinite(th_val)
        idx_valid = np.flatnonzero(valid)[ok][finite_ok]
        delta[idx_valid] = d_val[finite_ok]
        gamma[idx_valid] = g_val[finite_ok]
        vega[idx_valid] = v_val[finite_ok]
        theta[idx_valid] = th_val[finite_ok]

    return (
        delta.astype(np.float32),
        gamma.astype(np.float32),
        vega.astype(np.float32),
        theta.astype(np.float32),
    )


def _interpolate_total_variance_py(
    dtes: list[float | None],
    ivs: list[float | None],
    start: int,
    end: int,
    target_dte: float,
) -> float | None:
    """Interpolate IV at target_dte in total variance w(T) = iv^2 * T; single-side tolerance +/-50%."""
    lo_d: float | None = None
    lo_v: float | None = None
    hi_d: float | None = None
    hi_v: float | None = None
    nearest_d: float | None = None
    nearest_v: float | None = None
    nearest_dist = float("inf")
    for idx in range(start, end):
        d = dtes[idx]
        v = ivs[idx]
        if d is None or v is None or d <= 0.0 or v <= 0.0:
            continue
        if not (math.isfinite(d) and math.isfinite(v)):
            continue
        diff = abs(d - target_dte)
        if diff <= 1e-6:
            return float(v)
        if diff < nearest_dist:
            nearest_dist = diff
            nearest_d = float(d)
            nearest_v = float(v)
        if d < target_dte:
            if lo_d is None or d > lo_d:
                lo_d = float(d)
                lo_v = float(v)
        elif hi_d is None or d < hi_d:
            hi_d = float(d)
            hi_v = float(v)
    if lo_d is not None and hi_d is not None and lo_v is not None and hi_v is not None:
        t_lo = lo_d / 365.0
        t_hi = hi_d / 365.0
        t_star = target_dte / 365.0
        w_lo = lo_v * lo_v * t_lo
        w_hi = hi_v * hi_v * t_hi
        w_star = w_lo + (w_hi - w_lo) * (t_star - t_lo) / (t_hi - t_lo)
        if w_star > 0.0 and math.isfinite(w_star):
            return float(math.sqrt(w_star / t_star))
        return None
    if nearest_d is not None and nearest_v is not None and 0.5 * target_dte <= nearest_d <= 1.5 * target_dte:
        return nearest_v
    return None


def _interpolate_linear_py(
    dtes: list[float | None],
    vals: list[float | None],
    start: int,
    end: int,
    target_dte: float,
) -> float | None:
    lo_d: float | None = None
    lo_v: float | None = None
    hi_d: float | None = None
    hi_v: float | None = None
    nearest_d: float | None = None
    nearest_v: float | None = None
    nearest_dist = float("inf")
    for idx in range(start, end):
        d = dtes[idx]
        v = vals[idx]
        if d is None or v is None or d <= 0.0:
            continue
        if not (math.isfinite(d) and math.isfinite(v)):
            continue
        diff = abs(d - target_dte)
        if diff <= 1e-6:
            return float(v)
        if diff < nearest_dist:
            nearest_dist = diff
            nearest_d = float(d)
            nearest_v = float(v)
        if d < target_dte:
            if lo_d is None or d > lo_d:
                lo_d = float(d)
                lo_v = float(v)
        elif hi_d is None or d < hi_d:
            hi_d = float(d)
            hi_v = float(v)
    if lo_d is not None and hi_d is not None and lo_v is not None and hi_v is not None:
        frac = (target_dte - lo_d) / (hi_d - lo_d)
        out = lo_v + frac * (hi_v - lo_v)
        return out if math.isfinite(out) else None
    if nearest_d is not None and nearest_v is not None and 0.5 * target_dte <= nearest_d <= 1.5 * target_dte:
        return nearest_v
    return None


def available_snapshot_years(storage: Path, currency: str) -> list[int]:
    snap_root = snapshot_dir_for_currency(storage, currency)
    if not snap_root.exists():
        return []
    years: list[int] = []
    for p in sorted(snap_root.glob("year=*")):
        if p.is_dir():
            try:
                years.append(int(p.name.split("=", 1)[1]))
            except ValueError:
                continue
    return sorted(years)


def _asof_lookup(
    target_ts: np.ndarray,
    ctx_ts: np.ndarray,
    ctx_vals: np.ndarray,
    max_staleness_ms: int,
) -> list[float | None]:
    """Return latest ctx value at or before each target_ts within max_staleness_ms."""
    n = len(target_ts)
    if n == 0 or len(ctx_ts) == 0:
        return [None] * n
    if not np.all(ctx_ts[:-1] <= ctx_ts[1:]):
        order = np.argsort(ctx_ts, kind="mergesort")
        ctx_ts = ctx_ts[order]
        ctx_vals = ctx_vals[order]
    idx = np.searchsorted(ctx_ts, target_ts, side="right") - 1
    valid = idx >= 0
    safe_idx = np.where(valid, idx, 0)
    age = target_ts - ctx_ts[safe_idx]
    vals = ctx_vals[safe_idx]
    ok = valid & (age >= 0) & (age <= max_staleness_ms) & np.isfinite(vals)
    return [float(v) if is_ok else None for v, is_ok in zip(vals.tolist(), ok.tolist())]


def _load_ctx_arrays(files: list[Path], value_cols: tuple[str, ...], *, positive_only: bool = False) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    if not files:
        return np.empty(0, dtype=np.int64), {c: np.empty(0, dtype=np.float64) for c in value_cols}
    ts_parts: list[np.ndarray] = []
    val_parts: dict[str, list[np.ndarray]] = {c: [] for c in value_cols}
    cols = ["timestamp_ms", *value_cols]
    for p in files:
        tbl = pq.ParquetFile(p).read(columns=cols)
        if tbl.num_rows == 0:
            continue
        t_arr = tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64)
        mask = np.ones(len(t_arr), dtype=bool)
        cur_vals: dict[str, np.ndarray] = {}
        for c in value_cols:
            arr = tbl[c].to_numpy(zero_copy_only=False).astype(np.float64)
            cur_vals[c] = arr
            if positive_only:
                mask &= np.isfinite(arr) & (arr > 0.0)
        if positive_only:
            t_arr = t_arr[mask]
            cur_vals = {c: arr[mask] for c, arr in cur_vals.items()}
        if len(t_arr) > 0:
            ts_parts.append(t_arr)
            for c in value_cols:
                val_parts[c].append(cur_vals[c])
    if not ts_parts:
        return np.empty(0, dtype=np.int64), {c: np.empty(0, dtype=np.float64) for c in value_cols}
    ts_all = np.concatenate(ts_parts)
    order = np.argsort(ts_all, kind="mergesort")
    ts_sorted = ts_all[order]
    vals_sorted = {c: np.concatenate(val_parts[c])[order] for c in value_cols}
    return ts_sorted, vals_sorted


def _register_context_table(
    con: duckdb.DuckDBPyConnection,
    name: str,
    files: list[Path],
    empty_ddl: str,
    select_sql: str,
) -> bool:
    if not files:
        con.execute(f"CREATE TEMP TABLE {name} ({empty_ddl})")
        return False
    con.execute(
        f"CREATE TEMP TABLE {name} AS {select_sql}",
        [[str(p) for p in files]],
    )
    return True


def build_greeks_and_surface_for_year(
    storage: Path,
    currency: str,
    year: int,
    *,
    temp_dir: Path | None = None,
) -> dict[str, Any]:
    """Build ``greeks_5m`` and ``iv_surface_5m`` Parquet for one UTC year."""
    ccy = str(currency).upper()
    storage = Path(storage)
    snap_year_dir = snapshot_dir_for_currency(storage, ccy) / f"year={year:04d}"
    snap_files = sorted(p for p in snap_year_dir.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    if not snap_files:
        return {"currency": ccy, "year": year, "greeks_rows": 0, "surface_rows": 0}

    inst_path = instrument_path_for_currency(storage, ccy)
    if not inst_path.is_file():
        raise FileNotFoundError(f"missing instrument dimension: {inst_path}")

    # Context files (include prior year for midnight as-of lookups).
    fut_root = storage / "options" / "deribit" / "futures_ohlcv_1h" / "version=v1" / f"currency={ccy}"
    fut_files = [
        p for yr in (year - 1, year) if (p := fut_root / f"year={yr:04d}" / "part-00000.parquet").is_file()
    ]
    perp_root = storage / "options" / "deribit" / "perp_ohlcv_5m" / "version=v1" / f"currency={ccy}"
    perp_files = [
        p for yr in (year - 1, year) if (p := perp_root / f"year={yr:04d}" / "part-00000.parquet").is_file()
    ]
    funding_path = storage / "options" / "deribit" / "perp_funding_1h" / "version=v1" / f"currency={ccy}" / "perp_funding_1h.parquet"
    dvol_path = storage / "options" / "deribit" / "dvol_1h" / "version=v1" / f"currency={ccy}" / "dvol_1h.parquet"

    spill = temp_dir if temp_dir is not None else (storage / "_tmp" / "duckdb" / "deribit_surface")
    spill.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '512MB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET temp_directory = ?", [str(spill)])

        _register_context_table(
            con,
            "fut_1h",
            fut_files,
            "timestamp_ms BIGINT, expiry_timestamp_ms BIGINT, close DOUBLE",
            "SELECT timestamp_ms, expiry_timestamp_ms, close FROM read_parquet(?) WHERE close IS NOT NULL AND close > 0",
        )

        # Load snapshot joined with instrument static cols and exact ASOF dated future forward.
        base_tbl = con.execute(
            f"""
            SELECT
                s.timestamp_ms,
                s.instrument_id,
                s.index_price_usd,
                s.iv_pct,
                s.volume_5m,
                s.entry_eligible,
                i.expiry_timestamp_ms,
                i.strike_usd,
                i.option_type,
                CASE
                    WHEN f.close IS NOT NULL AND (s.timestamp_ms - f.timestamp_ms) <= {MAX_FUTURE_STALENESS_MS}
                        THEN f.close
                    WHEN s.index_price_usd IS NOT NULL AND s.index_price_usd > 0
                        THEN s.index_price_usd
                    ELSE NULL
                END AS forward_price_usd,
                CASE
                    WHEN f.close IS NOT NULL AND (s.timestamp_ms - f.timestamp_ms) <= {MAX_FUTURE_STALENESS_MS}
                        THEN 'dated_future_1h'
                    WHEN s.index_price_usd IS NOT NULL AND s.index_price_usd > 0
                        THEN 'index_proxy'
                    ELSE 'unavailable'
                END AS forward_source
            FROM read_parquet(?, union_by_name=true) AS s
            INNER JOIN read_parquet(?) AS i
              ON s.instrument_id = i.instrument_id
            ASOF LEFT JOIN fut_1h AS f
              ON i.expiry_timestamp_ms = f.expiry_timestamp_ms
             AND s.timestamp_ms >= f.timestamp_ms
            ORDER BY s.timestamp_ms, s.instrument_id
            """,
            [[str(p) for p in snap_files], str(inst_path)],
        ).to_arrow_table()

        n_rows = base_tbl.num_rows
        if n_rows == 0:
            return {"currency": ccy, "year": year, "greeks_rows": 0, "surface_rows": 0}

        ts_arr = base_tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64)
        inst_id_arr = base_tbl["instrument_id"].to_numpy(zero_copy_only=False).astype(np.uint32)
        exp_arr = base_tbl["expiry_timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64)
        strike_arr = base_tbl["strike_usd"].to_numpy(zero_copy_only=False).astype(np.float64)
        opt_arr = base_tbl["option_type"].to_numpy(zero_copy_only=False).astype(np.int8)
        fwd_arr = base_tbl["forward_price_usd"].to_numpy(zero_copy_only=False).astype(np.float64)
        iv_arr = base_tbl["iv_pct"].to_numpy(zero_copy_only=False).astype(np.float64)
        fwd_src_col = base_tbl["forward_source"]

        dte_f64 = np.where(exp_arr > ts_arr, (exp_arr - ts_arr) / DAY_MS, np.nan)
        delta_arr, gamma_arr, vega_arr, theta_arr = compute_black76_vectorized(
            forward=fwd_arr,
            strike=strike_arr,
            dte_days=dte_f64,
            iv_pct=iv_arr,
            option_type=opt_arr,
        )

        # Write greeks_5m atomically (converting NaN -> null cleanly via PyArrow mask).
        def _f32_nullable(arr: np.ndarray) -> pa.Array:
            a32 = arr.astype(np.float32)
            return pa.array(a32, type=pa.float32(), mask=~np.isfinite(a32))

        def _f64_nullable(arr: np.ndarray) -> pa.Array:
            return pa.array(arr, type=pa.float64(), mask=~np.isfinite(arr))

        greeks_tbl = pa.table(
            {
                "timestamp_ms": pa.array(ts_arr, type=pa.int64()),
                "instrument_id": pa.array(inst_id_arr, type=pa.uint32()),
                "forward_price_usd": _f64_nullable(fwd_arr),
                "forward_source": fwd_src_col.cast(pa.string()),
                "dte_days": _f32_nullable(dte_f64),
                "delta": _f32_nullable(delta_arr),
                "gamma": _f32_nullable(gamma_arr),
                "vega": _f32_nullable(vega_arr),
                "theta": _f32_nullable(theta_arr),
            },
            schema=greeks_5m_schema(),
        )
        greeks_path = storage / "options" / "deribit" / "greeks_5m" / "version=v1" / f"currency={ccy}" / f"year={year:04d}" / "part-00000.parquet"
        greeks_bytes = atomic_write_parquet(greeks_tbl, greeks_path, compression="zstd", compression_level=6, acl_stop_at=storage)

        dated_future_matches = int(pc.sum(pc.equal(fwd_src_col.cast(pa.string()), "dated_future_1h")).as_py() or 0)
        greeks_non_null = int(np.sum(np.isfinite(delta_arr)))

        # Build compact enriched view in DuckDB for surface aggregation.
        enriched = pa.table(
            {
                "timestamp_ms": pa.array(ts_arr, type=pa.int64()),
                "expiry_timestamp_ms": pa.array(exp_arr, type=pa.int64()),
                "option_type": pa.array(opt_arr, type=pa.int8()),
                "index_price_usd": base_tbl["index_price_usd"],
                "iv_pct": base_tbl["iv_pct"],
                "volume_5m": base_tbl["volume_5m"],
                "entry_eligible": base_tbl["entry_eligible"],
                "forward_price_usd": _f64_nullable(fwd_arr),
                "forward_source": fwd_src_col.cast(pa.string()),
                "dte_days": _f32_nullable(dte_f64),
                "delta": _f32_nullable(delta_arr),
            }
        )
        del base_tbl, greeks_tbl
        con.register("enriched_yr", enriched)

        ts_summary_tbl = con.execute(
            """
            SELECT
                timestamp_ms,
                median(index_price_usd) FILTER (WHERE index_price_usd IS NOT NULL AND index_price_usd > 0) AS spot_index_usd,
                CAST(COUNT(*) AS INTEGER) AS active_contracts,
                CAST(COUNT(*) FILTER (WHERE entry_eligible) AS INTEGER) AS eligible_contracts,
                COALESCE(SUM(volume_5m), 0.0) AS total_volume_5m,
                COALESCE(SUM(CASE WHEN option_type = 1 THEN volume_5m ELSE 0.0 END), 0.0) AS call_volume_5m,
                COALESCE(SUM(CASE WHEN option_type = -1 THEN volume_5m ELSE 0.0 END), 0.0) AS put_volume_5m
            FROM enriched_yr
            GROUP BY timestamp_ms
            ORDER BY timestamp_ms
            """
        ).to_arrow_table()

        exp_summary_tbl = con.execute(
            """
            WITH elig AS (
                SELECT
                    timestamp_ms,
                    expiry_timestamp_ms,
                    option_type,
                    dte_days,
                    iv_pct,
                    delta,
                    index_price_usd,
                    forward_price_usd,
                    forward_source
                FROM enriched_yr
                WHERE entry_eligible
                  AND iv_pct IS NOT NULL AND iv_pct > 0
                  AND delta IS NOT NULL
                  AND dte_days IS NOT NULL AND dte_days > 0
            ),
            agg AS (
                SELECT
                    timestamp_ms,
                    expiry_timestamp_ms,
                    AVG(dte_days) AS dte_days,
                    arg_min(iv_pct, abs(abs(delta) - 0.50)) FILTER (WHERE option_type = 1 AND abs(delta) BETWEEN 0.35 AND 0.65) AS iv_atm_c,
                    arg_min(iv_pct, abs(abs(delta) - 0.50)) FILTER (WHERE option_type = -1 AND abs(delta) BETWEEN 0.35 AND 0.65) AS iv_atm_p,
                    arg_min(iv_pct, abs(delta - 0.25)) FILTER (WHERE option_type = 1 AND delta BETWEEN 0.15 AND 0.35) AS iv_25c,
                    arg_min(iv_pct, abs(delta + 0.25)) FILTER (WHERE option_type = -1 AND delta BETWEEN -0.35 AND -0.15) AS iv_25p,
                    median(index_price_usd) FILTER (WHERE index_price_usd IS NOT NULL AND index_price_usd > 0) AS spot_idx,
                    median(forward_price_usd) FILTER (WHERE forward_source = 'dated_future_1h' AND forward_price_usd > 0) AS dated_fwd
                FROM elig
                GROUP BY timestamp_ms, expiry_timestamp_ms
            )
            SELECT
                timestamp_ms,
                dte_days,
                CASE
                    WHEN iv_atm_c IS NOT NULL AND iv_atm_p IS NOT NULL THEN 0.5 * (iv_atm_c + iv_atm_p)
                    ELSE COALESCE(iv_atm_c, iv_atm_p)
                END AS atm_iv,
                CASE
                    WHEN iv_25c IS NOT NULL AND iv_25p IS NOT NULL THEN iv_25c - iv_25p
                    ELSE NULL
                END AS rr25,
                CASE
                    WHEN iv_25c IS NOT NULL AND iv_25p IS NOT NULL AND COALESCE(iv_atm_c, iv_atm_p) IS NOT NULL
                        THEN 0.5 * (iv_25c + iv_25p) - (
                            CASE WHEN iv_atm_c IS NOT NULL AND iv_atm_p IS NOT NULL THEN 0.5 * (iv_atm_c + iv_atm_p)
                                 ELSE COALESCE(iv_atm_c, iv_atm_p) END
                        )
                    ELSE NULL
                END AS bf25,
                CASE
                    WHEN dated_fwd IS NOT NULL AND spot_idx IS NOT NULL AND spot_idx > 0 AND dte_days >= 1.0
                        THEN ((dated_fwd / spot_idx) - 1.0) * (365.0 / dte_days) * 100.0
                    ELSE NULL
                END AS fwd_basis_ann_pct
            FROM agg
            ORDER BY timestamp_ms, dte_days
            """
        ).to_arrow_table()
        con.unregister("enriched_yr")
        del enriched
    finally:
        con.close()

    # Build expiry lookup map keyed by timestamp_ms using pure-Python slices (zero per-row NumPy overhead).
    es_ts = exp_summary_tbl["timestamp_ms"].to_numpy(zero_copy_only=False).astype(np.int64)
    es_dte = exp_summary_tbl["dte_days"].to_pylist()
    es_atm = exp_summary_tbl["atm_iv"].to_pylist()
    es_rr = exp_summary_tbl["rr25"].to_pylist()
    es_bf = exp_summary_tbl["bf25"].to_pylist()
    es_fb = exp_summary_tbl["fwd_basis_ann_pct"].to_pylist()

    ts_list = ts_summary_tbl["timestamp_ms"].to_pylist()
    spot_list = ts_summary_tbl["spot_index_usd"].to_pylist()
    act_list = ts_summary_tbl["active_contracts"].to_pylist()
    elig_list = ts_summary_tbl["eligible_contracts"].to_pylist()
    tvol_list = ts_summary_tbl["total_volume_5m"].to_pylist()
    cvol_list = ts_summary_tbl["call_volume_5m"].to_pylist()
    pvol_list = ts_summary_tbl["put_volume_5m"].to_pylist()

    ts_np = np.array(ts_list, dtype=np.int64)
    perp_ts, perp_vals = _load_ctx_arrays(perp_files, ("close",), positive_only=True)
    fund_ts, fund_vals = _load_ctx_arrays([funding_path] if funding_path.is_file() else [], ("interest_1h", "interest_8h"), positive_only=False)
    dvol_ts, dvol_vals = _load_ctx_arrays([dvol_path] if dvol_path.is_file() else [], ("close",), positive_only=True)
    perp_list = _asof_lookup(ts_np, perp_ts, perp_vals["close"], MAX_CONTEXT_STALENESS_MS)
    f1_list = _asof_lookup(ts_np, fund_ts, fund_vals["interest_1h"], MAX_CONTEXT_STALENESS_MS)
    f8_list = _asof_lookup(ts_np, fund_ts, fund_vals["interest_8h"], MAX_CONTEXT_STALENESS_MS)
    dvol_list = _asof_lookup(ts_np, dvol_ts, dvol_vals["close"], MAX_CONTEXT_STALENESS_MS)

    starts = np.searchsorted(es_ts, ts_np, side="left")
    ends = np.searchsorted(es_ts, ts_np, side="right")

    surface_rows: list[dict[str, Any]] = []
    for i, ts_val in enumerate(ts_list):
        s_idx, e_idx = int(starts[i]), int(ends[i])
        spot = float(spot_list[i]) if spot_list[i] is not None else None
        perp = float(perp_list[i]) if perp_list[i] is not None else None
        perp_basis_bps = ((perp / spot) - 1.0) * 10_000.0 if (spot and spot > 0 and perp and perp > 0) else None
        cvol = float(cvol_list[i] or 0.0)
        pvol = float(pvol_list[i] or 0.0)
        pcr = (pvol / cvol) if cvol > 0.0 else None

        atm_vals: dict[int, float | None] = {t: None for t in TENOR_TARGETS}
        rr7 = rr30 = bf7 = bf30 = fb30 = None
        if e_idx > s_idx:
            for tenor in TENOR_TARGETS:
                atm_vals[tenor] = _interpolate_total_variance_py(es_dte, es_atm, s_idx, e_idx, float(tenor))
            rr7 = _interpolate_linear_py(es_dte, es_rr, s_idx, e_idx, 7.0)
            rr30 = _interpolate_linear_py(es_dte, es_rr, s_idx, e_idx, 30.0)
            bf7 = _interpolate_linear_py(es_dte, es_bf, s_idx, e_idx, 7.0)
            bf30 = _interpolate_linear_py(es_dte, es_bf, s_idx, e_idx, 30.0)
            fb30 = _interpolate_linear_py(es_dte, es_fb, s_idx, e_idx, 30.0)

        a7, a14, a30, a60, a90 = atm_vals[7], atm_vals[14], atm_vals[30], atm_vals[60], atm_vals[90]
        slope_30_7 = (a30 - a7) if (a30 is not None and a7 is not None) else None
        slope_90_30 = (a90 - a30) if (a90 is not None and a30 is not None) else None
        _, g30, v30, th30 = black76_greeks(
            forward=spot,
            strike=spot,
            ttm_years=30.0 / 365.0,
            iv_pct=a30,
            option_type=1,
        )

        surface_rows.append(
            {
                "timestamp_ms": int(ts_val),
                "spot_index_usd": spot,
                "perp_close_usd": perp,
                "perp_basis_bps": perp_basis_bps,
                "perp_funding_1h": float(f1_list[i]) if f1_list[i] is not None else None,
                "perp_funding_8h": float(f8_list[i]) if f8_list[i] is not None else None,
                "dvol_close": float(dvol_list[i]) if dvol_list[i] is not None else None,
                "atm_iv_7d": a7,
                "atm_iv_14d": a14,
                "atm_iv_30d": a30,
                "atm_iv_60d": a60,
                "atm_iv_90d": a90,
                "rr25_7d": rr7,
                "rr25_30d": rr30,
                "bf25_7d": bf7,
                "bf25_30d": bf30,
                "term_slope_30_7": slope_30_7,
                "term_slope_90_30": slope_90_30,
                "forward_basis_ann_30d_pct": fb30,
                "atm_gamma_30d": g30,
                "atm_vega_30d": v30,
                "atm_theta_30d": th30,
                "active_contracts": min(65535, max(0, int(act_list[i] or 0))),
                "eligible_contracts": min(65535, max(0, int(elig_list[i] or 0))),
                "total_volume_5m": float(tvol_list[i] or 0.0),
                "call_volume_5m": cvol,
                "put_volume_5m": pvol,
                "put_call_vol_ratio": pcr,
            }
        )

    surface_tbl = pa.Table.from_pylist(surface_rows, schema=iv_surface_5m_schema())
    surface_path = storage / "options" / "deribit" / "iv_surface_5m" / "version=v1" / f"currency={ccy}" / f"year={year:04d}" / "part-00000.parquet"
    surface_bytes = atomic_write_parquet(surface_tbl, surface_path, compression="zstd", compression_level=6, acl_stop_at=storage)

    del ts_summary_tbl, exp_summary_tbl, surface_tbl
    gc.collect()
    try:
        pa.default_memory_pool().release_unused()
    except Exception:
        pass

    LOGGER.info(
        "deribit_surface_year_built currency=%s year=%d greeks_rows=%d dated_fwd=%d surface_rows=%d greeks_bytes=%d surface_bytes=%d",
        ccy,
        year,
        n_rows,
        dated_future_matches,
        len(surface_rows),
        greeks_bytes,
        surface_bytes,
    )
    return {
        "currency": ccy,
        "year": year,
        "greeks_rows": n_rows,
        "greeks_non_null": greeks_non_null,
        "dated_future_matches": dated_future_matches,
        "greeks_bytes": greeks_bytes,
        "surface_rows": len(surface_rows),
        "surface_bytes": surface_bytes,
        "first_utc": utc_iso_from_ms(ts_list[0]) if ts_list else None,
        "last_utc": utc_iso_from_ms(ts_list[-1]) if ts_list else None,
    }
