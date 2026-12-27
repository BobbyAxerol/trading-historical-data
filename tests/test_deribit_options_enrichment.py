"""Unit tests for Deribit Cấp 1 free public upgrades (1-4)."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from collectors.deribit.instruments import stable_instrument_id
from collectors.deribit.schema import instrument_schema, snapshot_5m_schema
from tools.deribit_options_live.common import black76_greeks
from tools.deribit_options_live.market_context import (
    _extract_tv_bars,
    sync_dated_futures_1h,
    sync_delivery_prices,
    sync_dvol_1h,
    sync_perp_funding_1h,
    sync_perp_ohlcv_5m,
)
from tools.deribit_options_live.surface_greeks import (
    build_greeks_and_surface_for_year,
    compute_black76_vectorized,
    greeks_5m_schema,
    iv_surface_5m_schema,
)


class _FakeSession:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.request_count = 0

    def get_json(self, url: str, params: dict[str, Any] | None = None, **_: Any) -> dict[str, Any]:
        self.request_count += 1
        p = dict(params or {})
        self.calls.append((url, p))
        return self._handler(url, p)


def _ms(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=timezone.utc).timestamp() * 1000)


def test_sync_dvol_1h_continuation_and_incremental_merge(tmp_path: Path) -> None:
    t1, t2, t3 = _ms(2025, 1, 1, 0), _ms(2025, 1, 1, 1), _ms(2025, 1, 1, 2)
    t4 = _ms(2025, 1, 1, 3)

    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        end_ts = int(params["end_timestamp"])
        if end_ts == t3:
            return {"result": {"data": [[t2, 60.0, 61.0, 59.0, 60.5], [t3, 60.5, 62.0, 60.0, 61.0]], "continuation": t2}}
        if end_ts == t2:
            # Return t1 and stuck continuation equal to cursor_end to test loop guard.
            return {"result": {"data": [[t1, 59.0, 60.0, 58.0, 60.0]], "continuation": t2}}
        return {"result": {"data": [[t4, 61.0, 63.0, 60.5, 62.0]], "continuation": None}}

    sess = _FakeSession(handler)
    r1 = sync_dvol_1h(tmp_path, "BTC", sess, start_ms=t1, end_ms=t3)
    assert r1["rows"] == 3
    r2 = sync_dvol_1h(tmp_path, "BTC", sess, start_ms=t3, end_ms=t4)
    assert r2["rows"] == 4

    root = tmp_path / "options/deribit/dvol_1h/version=v1"
    tbl = pq.read_table(root)
    assert sorted(tbl["timestamp_ms"].to_pylist()) == [t1, t2, t3, t4]


def test_sync_delivery_prices_pagination_and_incremental(tmp_path: Path) -> None:
    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        offset = int(params["offset"])
        if offset == 0:
            return {
                "result": {
                    "records_total": 3,
                    "data": [
                        {"date": "2025-12-26", "delivery_price": 90000.0},
                        {"date": "2025-12-25", "delivery_price": 89000.0},
                    ],
                }
            }
        return {"result": {"records_total": 3, "data": [{"date": "2025-12-24", "delivery_price": 88000.0}]}}

    sess = _FakeSession(handler)
    res = sync_delivery_prices(tmp_path, "BTC", sess, incremental=False)
    assert res["rows"] == 3
    assert res["first_date"] == "2025-12-24"
    assert res["last_date"] == "2025-12-26"
    tbl = pq.read_table(tmp_path / "options/deribit/delivery_prices/version=v1")
    # Confirm settlement_ts_ms is exactly 08:00:00 UTC.
    assert tbl["settlement_ts_ms"][0].as_py() == _ms(2025, 12, 24, 8, 0)


def test_sync_perp_funding_and_ohlcv_5m_no_hive_collision(tmp_path: Path) -> None:
    t1 = _ms(2025, 1, 1, 0)
    t2 = _ms(2025, 1, 1, 1)
    t_5m_1 = _ms(2025, 12, 31, 23, 55)
    t_5m_2 = _ms(2026, 1, 1, 0, 0)

    def handler(url: str, _params: dict[str, Any]) -> dict[str, Any]:
        if "funding" in url:
            return {
                "result": [
                    {"timestamp": t1, "index_price": 95000.0, "prev_index_price": 94900.0, "interest_1h": 1e-5, "interest_8h": 8e-5},
                    {"timestamp": t2, "index_price": 95100.0, "prev_index_price": 95000.0, "interest_1h": 2e-5, "interest_8h": 9e-5},
                ]
            }
        return {
            "result": {
                "status": "ok",
                "ticks": [t_5m_1, t_5m_2],
                "open": [95000.0, 95100.0],
                "high": [95200.0, 95300.0],
                "low": [94900.0, 95050.0],
                "close": [95100.0, 95250.0],
                "volume": [10.0, 12.0],
                "cost": [950000.0, 1140000.0],
            }
        }

    sess = _FakeSession(handler)
    rf = sync_perp_funding_1h(tmp_path, "BTC", sess, start_ms=t1, end_ms=t2 + 3_600_000)
    assert rf["rows"] == 2
    ro = sync_perp_ohlcv_5m(tmp_path, "BTC", sess, start_ms=t_5m_1, end_ms=t_5m_2 + 300_000)
    assert ro["years_written"] == 2
    assert ro["rows"] == 2
    # Must read cleanly via BOTH pq.read_table(dir) and DuckDB hive_partitioning=true!
    t_pq = pq.read_table(tmp_path / "options/deribit/perp_ohlcv_5m/version=v1")
    assert t_pq.num_rows == 2
    con = duckdb.connect()
    assert con.execute(f"SELECT count(*) FROM read_parquet('{tmp_path}/options/deribit/perp_ohlcv_5m/version=v1/**/*.parquet', hive_partitioning=true)").fetchone()[0] == 2


def test_sync_dated_futures_1h_filters_perp_and_non_usd(tmp_path: Path) -> None:
    exp_ok = _ms(2025, 12, 26, 8, 0)
    created_ok = _ms(2025, 12, 1, 0, 0)
    bar_ts = _ms(2025, 12, 10, 12, 0)

    def handler(url: str, params: dict[str, Any]) -> dict[str, Any]:
        if "get_instruments" in url:
            if params["expired"] == "true":
                return {
                    "result": [
                        {"instrument_name": "BTC-26DEC25", "base_currency": "BTC", "quote_currency": "USD", "expiration_timestamp": exp_ok, "creation_timestamp": created_ok, "settlement_period": "month", "contract_size": 10.0},
                        {"instrument_name": "BTC-PERPETUAL", "base_currency": "BTC", "quote_currency": "USD", "expiration_timestamp": exp_ok},
                        {"instrument_name": "BTC_USDC-26DEC25", "base_currency": "BTC", "quote_currency": "USDC", "expiration_timestamp": exp_ok},
                    ]
                }
            return {"result": []}
        assert params["instrument_name"] == "BTC-26DEC25"
        return {
            "result": {
                "status": "ok",
                "ticks": [bar_ts],
                "open": [96000.0],
                "high": [96100.0],
                "low": [95900.0],
                "close": [96050.0],
                "volume": [100.0],
                "cost": [9600000.0],
            }
        }

    sess = _FakeSession(handler)
    res = sync_dated_futures_1h(tmp_path, "BTC", sess, now_ms=_ms(2026, 1, 1))
    assert res["instruments_count"] == 1
    assert res["rows"] == 1
    tbl = pq.read_table(tmp_path / "options/deribit/futures_ohlcv_1h/version=v1")
    assert tbl.num_rows == 1
    assert tbl["instrument_name"][0].as_py() == "BTC-26DEC25"


def test_build_greeks_and_surface_for_year_exactness(tmp_path: Path) -> None:
    import numpy as np

    # Vectorized Greeks vs scalar common.black76_greeks parity check
    cd, cg, cv, ct = black76_greeks(forward=100000.0, strike=95000.0, ttm_years=30.0 / 365.0, iv_pct=58.0, option_type=1)
    pd_, pg, pv, pt = black76_greeks(forward=100000.0, strike=105000.0, ttm_years=30.0 / 365.0, iv_pct=62.0, option_type=-1)
    vd, vg, vv, vt = compute_black76_vectorized(
        np.array([100000.0, 100000.0]),
        np.array([95000.0, 105000.0]),
        np.array([30.0, 30.0]),
        np.array([58.0, 62.0]),
        np.array([1, -1]),
    )
    assert math.isclose(float(vd[0]), cd or 0.0, abs_tol=1e-5)
    assert math.isclose(float(vd[1]), pd_ or 0.0, abs_tol=1e-5)
    assert math.isclose(float(vg[0]), cg or 0.0, abs_tol=1e-7)
    assert math.isclose(float(vv[0]), cv or 0.0, abs_tol=1e-3)
    assert math.isclose(float(vt[0]), ct or 0.0, abs_tol=1e-3)

    # Full end-to-end year build with real dated future (exp1) + fallback index_proxy (exp2)
    ts = _ms(2025, 11, 26, 8, 0)  # Exactly 7d before exp1, 30d before exp2!
    exp1 = _ms(2025, 12, 3, 8, 0)
    exp2 = _ms(2025, 12, 26, 8, 0)

    insts = [
        ("BTC-3DEC25-100000-C", exp1, 100000.0, 1),
        ("BTC-3DEC25-100000-P", exp1, 100000.0, -1),
        ("BTC-3DEC25-105000-C", exp1, 105000.0, 1),
        ("BTC-3DEC25-95000-P", exp1, 95000.0, -1),
        ("BTC-26DEC25-100000-C", exp2, 100000.0, 1),
        ("BTC-26DEC25-100000-P", exp2, 100000.0, -1),
        ("BTC-26DEC25-113000-C", exp2, 113000.0, 1),
        ("BTC-26DEC25-88000-P", exp2, 88000.0, -1),
    ]
    inst_rows = [
        {
            "instrument_id": stable_instrument_id(name),
            "instrument_name": name,
            "currency": "BTC",
            "expiry_timestamp_ms": exp,
            "strike_usd": strike,
            "option_type": opt,
            "creation_timestamp_ms": _ms(2025, 1, 1),
            "contract_size": 1.0,
            "tick_size": 0.0001,
            "min_trade_amount": 0.1,
            "settlement_currency": "BTC",
            "is_expired": True,
            "activated_at_ms": None,
            "activation_seq": None,
            "metadata_source": 1,
            "parse_status": 1,
            "quality_flags": 0,
            "dataset_version_id": 1,
        }
        for name, exp, strike, opt in insts
    ]
    ip = tmp_path / "options/deribit/instruments/version=v1/instruments.parquet"
    ip.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(inst_rows, schema=instrument_schema()), ip)

    snap_ivs = {
        "BTC-3DEC25-100000-C": 50.0,
        "BTC-3DEC25-100000-P": 52.0,
        "BTC-3DEC25-105000-C": 55.0,
        "BTC-3DEC25-95000-P": 60.0,
        "BTC-26DEC25-100000-C": 60.0,
        "BTC-26DEC25-100000-P": 60.0,
        "BTC-26DEC25-113000-C": 64.0,
        "BTC-26DEC25-88000-P": 69.0,
    }
    snap_rows = [
        {
            "timestamp_ms": ts,
            "instrument_id": stable_instrument_id(name),
            "mark_price_btc": 0.05,
            "last_trade_price_btc": 0.05,
            "index_price_usd": 100000.0,
            "iv_pct": snap_ivs[name],
            "model_delta": 0.5 if opt == 1 else -0.5,
            "volume_5m": 2.0,
            "trade_count_5m": 2,
            "buy_volume_5m": 1.0,
            "sell_volume_5m": 1.0,
            "anchor_age_seconds": 60,
            "quality_flags": 65,
            "entry_eligible": True,
        }
        for name, _exp, _strike, opt in insts
    ]
    sp = tmp_path / "options/deribit/snapshot_5m/version=v1/currency=BTC/year=2025/month=11/day=26/part-00000.parquet"
    sp.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(snap_rows, schema=snapshot_5m_schema()), sp)

    # Dated future ONLY for exp2 (so exp1 must fall back to index_proxy).
    fp = tmp_path / "options/deribit/futures_ohlcv_1h/version=v1/currency=BTC/year=2025/part-00000.parquet"
    fp.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "timestamp_ms": pa.array([ts - 3_600_000], type=pa.int64()),
                "instrument_name": pa.array(["BTC-26DEC25"]),
                "expiry_timestamp_ms": pa.array([exp2], type=pa.int64()),
                "open": pa.array([101000.0]),
                "high": pa.array([101000.0]),
                "low": pa.array([101000.0]),
                "close": pa.array([101000.0]),
                "volume": pa.array([50.0]),
                "cost": pa.array([5_050_000.0]),
            }
        ),
        fp,
    )
    pp = tmp_path / "options/deribit/perp_ohlcv_5m/version=v1/currency=BTC/year=2025/part-00000.parquet"
    pp.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "timestamp_ms": pa.array([ts], type=pa.int64()),
                "open": pa.array([100050.0]),
                "high": pa.array([100050.0]),
                "low": pa.array([100050.0]),
                "close": pa.array([100050.0]),
                "volume": pa.array([10.0]),
                "cost": pa.array([1_000_500.0]),
            }
        ),
        pp,
    )
    fdp = tmp_path / "options/deribit/perp_funding_1h/version=v1/currency=BTC/perp_funding_1h.parquet"
    fdp.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "timestamp_ms": pa.array([ts], type=pa.int64()),
                "index_price": pa.array([100000.0]),
                "prev_index_price": pa.array([99900.0]),
                "interest_1h": pa.array([0.00001]),
                "interest_8h": pa.array([0.00008]),
            }
        ),
        fdp,
    )
    dvp = tmp_path / "options/deribit/dvol_1h/version=v1/currency=BTC/dvol_1h.parquet"
    dvp.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "timestamp_ms": pa.array([ts], type=pa.int64()),
                "open": pa.array([58.0], type=pa.float32()),
                "high": pa.array([59.0], type=pa.float32()),
                "low": pa.array([57.0], type=pa.float32()),
                "close": pa.array([58.5], type=pa.float32()),
            }
        ),
        dvp,
    )

    res = build_greeks_and_surface_for_year(tmp_path, "BTC", 2025)
    assert res["greeks_rows"] == 8
    assert res["dated_future_matches"] == 4  # 4 contracts on exp2 matched real future!
    assert res["surface_rows"] == 1

    g_tbl = pq.read_table(tmp_path / "options/deribit/greeks_5m/version=v1")
    assert g_tbl.schema.remove_metadata().names == greeks_5m_schema().names + ["currency", "year"]
    srcs = set(g_tbl["forward_source"].to_pylist())
    assert srcs == {"dated_future_1h", "index_proxy"}

    s_tbl = pq.read_table(tmp_path / "options/deribit/iv_surface_5m/version=v1")
    assert s_tbl.schema.remove_metadata().names == iv_surface_5m_schema().names + ["currency", "year"]
    row = s_tbl.to_pylist()[0]
    assert math.isclose(row["atm_iv_7d"], 51.0, abs_tol=1e-3)
    assert math.isclose(row["atm_iv_30d"], 60.0, abs_tol=1e-3)
    assert math.isclose(row["term_slope_30_7"], 9.0, abs_tol=1e-3)
    assert math.isclose(row["rr25_30d"], -5.0, abs_tol=1e-3)
    assert math.isclose(row["bf25_30d"], 6.5, abs_tol=1e-3)
    assert math.isclose(row["perp_basis_bps"], 5.0, abs_tol=1e-3)
    assert math.isclose(row["dvol_close"], 58.5, abs_tol=1e-3)
    assert math.isclose(row["perp_funding_8h"], 0.00008, abs_tol=1e-9)
    assert row["forward_basis_ann_30d_pct"] > 10.0  # ~12.17% annualized!
    assert row["atm_gamma_30d"] > 0 and row["atm_vega_30d"] > 0 and row["atm_theta_30d"] < 0
    # Confirm DuckDB hive_partitioning=true reads cleanly too.
    con = duckdb.connect()
    assert con.execute(f"SELECT count(*) FROM read_parquet('{tmp_path}/options/deribit/iv_surface_5m/version=v1/**/*.parquet', hive_partitioning=true)").fetchone()[0] == 1


def test_extract_tv_bars_rejects_zero_and_inverted_placeholders() -> None:
    payload = {
        "result": {
            "status": "ok",
            "ticks": [1000, 2000, 3000, 4000],
            "open": [0.0, 100.0, 100.0, 100.0],
            "high": [0.0, 105.0, 95.0, 102.0],
            "low": [0.0, 98.0, 99.0, 99.0],
            "close": [0.0, 102.0, 100.0, None],
            "volume": [1.0, 2.0, 3.0, 4.0],
            "cost": [0.0, 200.0, 300.0, 0.0],
        }
    }
    bars = _extract_tv_bars(payload)
    assert [b["timestamp_ms"] for b in bars] == [2000]
