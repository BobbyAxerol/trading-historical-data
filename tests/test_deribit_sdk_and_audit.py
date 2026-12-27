"""Unit tests for fail-closed Deribit audit gate and SDK 0.1.0rc14 additive loaders."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from collectors.deribit.instruments import stable_instrument_id
from collectors.deribit.schema import canonical_trade_schema, instrument_schema, snapshot_5m_schema
from data_loader import (
    DeribitAuditStatus,
    DeribitDeliveryPrices,
    DeribitDvol1h,
    DeribitEthOptionSnapshots5m,
    DeribitEthOptionTrades,
    DeribitFuturesOhlcv1h,
    DeribitIvSurface5m,
    DeribitOptionChain5m,
    DeribitOptionGreeks5m,
    DeribitPerpFunding1h,
    DeribitPerpOhlcv5m,
    load_data,
)
from primus import historical_market_data as hmd
from tools.deribit_options_live.audit import main as audit_main, run_audit
from tools.deribit_options_live.chain_5m import chain_snapshot_5m_schema
from tools.deribit_options_live.market_context import (
    delivery_prices_schema,
    dvol_1h_schema,
    futures_instruments_schema,
    futures_ohlcv_1h_schema,
    ohlcv_schema,
    perp_funding_1h_schema,
)
from tools.deribit_options_live.surface_greeks import greeks_5m_schema, iv_surface_5m_schema


def _ms(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=timezone.utc).timestamp() * 1000)


def _seed_store(root: Path, currencies: tuple[str, ...] = ("BTC", "ETH")) -> int:
    ts = _ms(2026, 12, 19, 5, 0)
    exp = _ms(2026, 12, 25, 8, 0)
    for ccy in currencies:
        name = f"{ccy}-25DEC26-100000-C" if ccy == "BTC" else f"{ccy}-25DEC26-3500-C"
        strike = 100000.0 if ccy == "BTC" else 3500.0
        inst_id = stable_instrument_id(name)

        inst_p = root / "options/deribit/instruments/version=v1" / ("instruments.parquet" if ccy == "BTC" else f"instruments_{ccy}.parquet")
        inst_p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "instrument_id": inst_id,
                        "instrument_name": name,
                        "currency": ccy,
                        "expiry_timestamp_ms": exp,
                        "strike_usd": strike,
                        "option_type": 1,
                        "creation_timestamp_ms": _ms(2026, 1, 1),
                        "contract_size": 1.0,
                        "tick_size": 0.0001,
                        "min_trade_amount": 0.1,
                        "settlement_currency": ccy,
                        "is_expired": False,
                        "activated_at_ms": None,
                        "activation_seq": None,
                        "metadata_source": 1,
                        "parse_status": 1,
                        "quality_flags": 0,
                        "dataset_version_id": 1,
                    }
                ],
                schema=instrument_schema(),
            ),
            inst_p,
        )

        tp = root / f"options/deribit/trades/version=v1/currency={ccy}/year=2026/month=12/day=19/part-00000.parquet"
        tp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": ts,
                        "instrument_id": inst_id,
                        "trade_seq": 1,
                        "trade_id_hash": 123,
                        "price_btc": 0.05,
                        "mark_price_btc": 0.05,
                        "iv_pct": 60.0,
                        "index_price_usd": strike,
                        "amount_base": 1.0,
                        "contracts": 1.0,
                        "direction": 1,
                        "tick_direction": 1,
                        "flags": 1,
                        "dataset_version_id": 1,
                    }
                ],
                schema=canonical_trade_schema(),
            ),
            tp,
        )

        sp = root / f"options/deribit/snapshot_5m/version=v1/currency={ccy}/year=2026/month=12/day=19/part-00000.parquet"
        sp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": ts,
                        "instrument_id": inst_id,
                        "mark_price_btc": 0.05,
                        "last_trade_price_btc": 0.05,
                        "index_price_usd": strike,
                        "iv_pct": 60.0,
                        "model_delta": 0.5,
                        "volume_5m": 1.0,
                        "trade_count_5m": 1,
                        "buy_volume_5m": 1.0,
                        "sell_volume_5m": 0.0,
                        "anchor_age_seconds": 0,
                        "quality_flags": 65,
                        "entry_eligible": True,
                    }
                ],
                schema=snapshot_5m_schema(),
            ),
            sp,
        )

        dvp = root / f"options/deribit/dvol_1h/version=v1/currency={ccy}/dvol_1h.parquet"
        dvp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "open": 55.0, "high": 56.0, "low": 54.0, "close": 55.5}], schema=dvol_1h_schema()), dvp)

        dpp = root / f"options/deribit/delivery_prices/version=v1/currency={ccy}/delivery_prices.parquet"
        dpp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"date": "2026-12-18", "settlement_ts_ms": _ms(2026, 12, 18, 8, 0), "delivery_price": strike}], schema=delivery_prices_schema()), dpp)

        pfp = root / f"options/deribit/perp_funding_1h/version=v1/currency={ccy}/perp_funding_1h.parquet"
        pfp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "index_price": strike, "prev_index_price": strike, "interest_1h": 1e-5, "interest_8h": 8e-5}], schema=perp_funding_1h_schema()), pfp)

        pop = root / f"options/deribit/perp_ohlcv_5m/version=v1/currency={ccy}/year=2026/part-00000.parquet"
        pop.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "open": strike, "high": strike + 10.0, "low": strike - 10.0, "close": strike + 5.0, "volume": 10.0, "cost": strike * 10.0}], schema=ohlcv_schema()), pop)

        fip = root / f"options/deribit/futures_instruments/version=v1/currency={ccy}/instruments.parquet"
        fip.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"instrument_name": f"{ccy}-25DEC26", "expiry_timestamp_ms": exp, "creation_timestamp_ms": _ms(2026, 1, 1), "settlement_period": "month", "contract_size": 10.0, "is_expired": False}], schema=futures_instruments_schema()), fip)

        fop = root / f"options/deribit/futures_ohlcv_1h/version=v1/currency={ccy}/year=2026/part-00000.parquet"
        fop.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "instrument_name": f"{ccy}-25DEC26", "expiry_timestamp_ms": exp, "open": strike, "high": strike + 5.0, "low": strike - 5.0, "close": strike + 2.0, "volume": 5.0, "cost": strike * 5.0}], schema=futures_ohlcv_1h_schema()), fop)

        gp = root / f"options/deribit/greeks_5m/version=v1/currency={ccy}/year=2026/part-00000.parquet"
        gp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "instrument_id": inst_id, "forward_price_usd": strike + 2.0, "forward_source": "dated_future_1h", "dte_days": 6.125, "delta": 0.52, "gamma": 0.0001, "vega": 10.0, "theta": -5.0}], schema=greeks_5m_schema()), gp)

        ivp = root / f"options/deribit/iv_surface_5m/version=v1/currency={ccy}/year=2026/part-00000.parquet"
        ivp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": ts,
                        "spot_index_usd": strike,
                        "perp_close_usd": strike + 5.0,
                        "perp_basis_bps": 1.0,
                        "perp_funding_1h": 1e-5,
                        "perp_funding_8h": 8e-5,
                        "dvol_close": 55.5,
                        "atm_iv_7d": 60.0,
                        "atm_iv_14d": None,
                        "atm_iv_30d": 61.0,
                        "atm_iv_60d": None,
                        "atm_iv_90d": None,
                        "rr25_7d": -2.0,
                        "rr25_30d": -3.0,
                        "bf25_7d": 1.5,
                        "bf25_30d": 2.0,
                        "term_slope_30_7": 1.0,
                        "term_slope_90_30": None,
                        "forward_basis_ann_30d_pct": 8.0,
                        "atm_gamma_30d": 0.0001,
                        "atm_vega_30d": 50.0,
                        "atm_theta_30d": -10.0,
                        "active_contracts": 1,
                        "eligible_contracts": 1,
                        "total_volume_5m": 1.0,
                        "call_volume_5m": 1.0,
                        "put_volume_5m": 0.0,
                        "put_call_vol_ratio": 0.0,
                    }
                ],
                schema=iv_surface_5m_schema(),
            ),
            ivp,
        )

        cp = root / f"options/deribit/chain_snapshot_5m/version=v1/currency={ccy}/year=2026/month=12/day=19/part-00000.parquet"
        cp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "snapshot_ts_ms": ts,
                        "captured_at_ms": ts + 1000,
                        "creation_timestamp_ms": ts,
                        "currency": ccy,
                        "instrument_id": inst_id,
                        "instrument_name": name,
                        "expiry_timestamp_ms": exp,
                        "strike_usd": strike,
                        "option_type": 1,
                        "dte_days": 6.125,
                        "bid_price": 0.04,
                        "ask_price": 0.042,
                        "mid_price": 0.041,
                        "mark_price": 0.041,
                        "last_price": 0.041,
                        "mark_iv": 60.0,
                        "underlying_price": strike,
                        "underlying_index": f"{ccy}-25DEC26",
                        "estimated_delivery_price": strike,
                        "interest_rate": 0.0,
                        "open_interest": 100.0,
                        "volume_24h": 5.0,
                        "volume_usd_24h": 5.0 * strike,
                        "high_24h": 0.05,
                        "low_24h": 0.03,
                        "price_change_24h": 0.01,
                        "delta": 0.52,
                        "gamma": 0.0001,
                        "vega": 10.0,
                        "theta": -5.0,
                    }
                ],
                schema=chain_snapshot_5m_schema(),
            ),
            cp,
        )
    return ts


def test_audit_pass_and_fail_closed_violations(tmp_path: Path) -> None:
    ts = _seed_store(tmp_path)
    report = run_audit(tmp_path, currencies=("BTC", "ETH"), now_ms=ts + 60_000)
    assert report["status"] == "PASS"
    assert report["checks_failed"] == 0
    assert (tmp_path / "options/deribit/_metadata/deribit_options_audit_report.json").is_file()

    # Inject duplicate key + bad delta + high < low + parity mismatch -> must FAIL with exit code 2!
    gp = tmp_path / "options/deribit/greeks_5m/version=v1/currency=BTC/year=2026/part-00000.parquet"
    gt = pq.ParquetFile(gp).read().to_pylist()
    gt.append({**gt[0], "delta": 1.8})
    pq.write_table(pa.Table.from_pylist(gt, schema=greeks_5m_schema()), gp)

    dvp = tmp_path / "options/deribit/dvol_1h/version=v1/currency=ETH/dvol_1h.parquet"
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": ts, "open": 55.0, "high": 50.0, "low": 54.0, "close": 52.0}], schema=dvol_1h_schema()), dvp)

    rc = audit_main(["--storage", str(tmp_path), "--allow-stale"])
    assert rc == 2
    bad = json.loads((tmp_path / "options/deribit/_metadata/deribit_options_audit_report.json").read_text())
    assert bad["status"] == "FAIL"
    checks = {v["check"] for v in bad["violations"]}
    assert "BTC.greeks_5m.parity_with_snapshot_5m" in checks
    assert "BTC.greeks_5m.no_duplicates" in checks
    assert "BTC.greeks_5m.black76_bounds" in checks
    assert "ETH.dvol_1h.ohlc_valid" in checks


def test_sdk_010rc14_all_11_classes_and_load_data_routing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ts = _seed_store(tmp_path)
    run_audit(tmp_path, currencies=("BTC", "ETH"), now_ms=ts + 60_000)

    # Confirm exports in primus.historical_market_data namespace too.
    for cls_name in (
        "DeribitAuditStatus", "DeribitDeliveryPrices", "DeribitDvol1h",
        "DeribitEthOptionSnapshots5m", "DeribitEthOptionTrades",
        "DeribitFuturesOhlcv1h", "DeribitIvSurface5m", "DeribitOptionChain5m",
        "DeribitOptionGreeks5m", "DeribitPerpFunding1h", "DeribitPerpOhlcv5m",
    ):
        assert hasattr(hmd, cls_name)

    monkeypatch.delenv("HISTORICAL_MARKET_DATA_ROOT", raising=False)
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))

    assert len(DeribitEthOptionTrades(tmp_path).instruments()) == 1
    assert len(DeribitEthOptionTrades(tmp_path).load(start_date="2026-12-19", end_date="2026-12-19")) == 1
    assert DeribitEthOptionTrades(tmp_path).coverage()["rows"] == 1
    assert len(DeribitEthOptionSnapshots5m(tmp_path).load(start_date="2026-12-19", end_date="2026-12-19", option_type="C", entry_eligible_only=True)) == 1
    assert len(DeribitOptionChain5m(tmp_path).load(currency="BTC", start_date="2026-12-19", end_date="2026-12-19")) == 1
    assert len(DeribitDvol1h(tmp_path).load(currency="ETH")) == 1
    assert len(DeribitDeliveryPrices(tmp_path).load(currency="BTC")) == 1
    assert len(DeribitPerpFunding1h(tmp_path).load(currency="ETH")) == 1
    assert len(DeribitPerpOhlcv5m(tmp_path).load(currency="BTC")) == 1
    assert len(DeribitFuturesOhlcv1h(tmp_path).instruments("BTC")) == 1
    assert len(DeribitFuturesOhlcv1h(tmp_path).load(currency="ETH")) == 1
    assert len(DeribitOptionGreeks5m(tmp_path).load(currency="BTC", start_date="2026-12-19", end_date="2026-12-19", forward_source="dated_future_1h")) == 1
    assert len(DeribitIvSurface5m(tmp_path).load(currency="ETH")) == 1
    assert DeribitAuditStatus(tmp_path).audit_report()["status"] == "PASS"

    # Verify load_data(...) routing (using explicit DATA_ROOT).
    import data_loader
    monkeypatch.setattr(data_loader, "STORAGE_DIR", tmp_path)
    assert len(load_data("deribit_dvol_1h", currency="BTC", start_date="2026-12-19", end_date="2026-12-19")) == 1
    assert len(load_data("deribit_iv_surface_5m", currency="ETH", start_date="2026-12-19", end_date="2026-12-19")) == 1
