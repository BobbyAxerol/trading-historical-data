"""Unit tests for tools.deribit_options_live (Cấp 1 + Cấp 2)."""

from __future__ import annotations

import math
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from collectors.deribit.instruments import stable_instrument_id
from collectors.deribit.schema import TradeFlags, canonical_trade_schema, instrument_schema, snapshot_5m_schema
from loaders.deribit_options import _validate_trade_frame
from tools.deribit_options_live.chain_5m import capture_chain_snapshot, chain_snapshot_5m_schema
from tools.deribit_options_live.common import black76_greeks
from tools.deribit_options_live.trades_sync import (
    fetch_trades_for_utc_day,
    instrument_path_for_currency,
    merge_and_write_trade_day,
    normalize_raw_trade,
    partition_file,
    rebuild_snapshot_5m_days,
    snapshot_dir_for_currency,
    sync_instruments,
    trades_dir_for_currency,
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


def _ms(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0, ms: int = 0) -> int:
    dt = datetime(year, month, day, hour, minute, second, ms * 1000, tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def test_fetch_trades_pagination_preserves_same_ms_without_duplicates() -> None:
    day = date(2026, 12, 10)
    ts_same = _ms(2026, 12, 10, 1, 0, 0, 500)
    ts_later = _ms(2026, 12, 10, 1, 0, 1, 0)
    t1 = {"instrument_name": "BTC-25DEC26-100000-C", "trade_seq": 1, "timestamp": ts_same, "price": 0.05, "amount": 1.0}
    t2 = {"instrument_name": "BTC-25DEC26-100000-C", "trade_seq": 2, "timestamp": ts_same, "price": 0.051, "amount": 2.0}
    t3 = {"instrument_name": "BTC-25DEC26-100000-C", "trade_seq": 3, "timestamp": ts_later, "price": 0.052, "amount": 1.0}

    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        cursor = int(params["start_timestamp"])
        if cursor < ts_same:
            # First page cuts mid-millisecond at ts_same.
            return {"result": {"trades": [t1], "has_more": True}}
        if cursor == ts_same:
            # Overlapping query returns t1 (dup), t2 (same ms!), and t3.
            return {"result": {"trades": [t1, t2, t3], "has_more": False}}
        return {"result": {"trades": [], "has_more": False}}

    sess = _FakeSession(handler)
    rows = fetch_trades_for_utc_day(sess, "BTC", day)
    seqs = sorted(int(r["trade_seq"]) for r in rows)
    assert seqs == [1, 2, 3]
    assert len(sess.calls) == 2


def test_fetch_trades_pagination_breaks_same_ms_loop() -> None:
    day = date(2026, 12, 10)
    ts_stuck = _ms(2026, 12, 10, 0, 0, 0, 0)
    t1 = {"instrument_name": "ETH-25DEC26-3000-C", "trade_seq": 10, "timestamp": ts_stuck, "price": 0.05, "amount": 1.0}
    t2 = {"instrument_name": "ETH-25DEC26-3000-C", "trade_seq": 11, "timestamp": ts_stuck + 1, "price": 0.06, "amount": 1.0}

    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        cursor = int(params["start_timestamp"])
        if cursor == ts_stuck:
            return {"result": {"trades": [t1], "has_more": True}}
        if cursor == ts_stuck + 1:
            return {"result": {"trades": [t2], "has_more": False}}
        return {"result": {"trades": [], "has_more": False}}

    sess = _FakeSession(handler)
    rows = fetch_trades_for_utc_day(sess, "ETH", day)
    assert sorted(int(r["trade_seq"]) for r in rows) == [10, 11]


def test_normalize_raw_trade_schema_and_reader_validation() -> None:
    inst = {
        "instrument_id": stable_instrument_id("BTC-25DEC26-100000-C"),
        "expiry_timestamp_ms": _ms(2026, 12, 25, 8, 0, 0),
        "contract_size": 1.0,
    }
    good = normalize_raw_trade(
        {
            "timestamp": _ms(2026, 12, 10, 12, 0, 0),
            "trade_seq": 42,
            "trade_id": "abc-42",
            "price": 0.045,
            "mark_price": 0.046,
            "iv": 55.2,
            "index_price": 98500.0,
            "amount": 2.0,
            "contracts": 2.0,
            "direction": "buy",
            "tick_direction": 1,
        },
        inst,
    )
    assert good is not None
    # Non-positive iv/index/contracts sanitized to None with flags
    sanitized = normalize_raw_trade(
        {
            "timestamp": _ms(2026, 12, 10, 12, 1, 0),
            "trade_seq": 43,
            "trade_id": "abc-43",
            "price": 0.045,
            "mark_price": -0.01,
            "iv": 0.0,
            "index_price": -5.0,
            "amount": 1.0,
            "contracts": 0.0,
            "direction": "sell",
            "block_trade_id": "BLK-1",
        },
        inst,
    )
    assert sanitized is not None
    assert sanitized["iv_pct"] is None
    assert sanitized["index_price_usd"] is None
    assert sanitized["mark_price_btc"] is None
    assert sanitized["contracts"] is None
    assert sanitized["flags"] & int(TradeFlags.INVALID_IV)
    assert sanitized["flags"] & int(TradeFlags.INVALID_INDEX)
    assert sanitized["flags"] & int(TradeFlags.MISSING_CONTRACTS)
    assert sanitized["flags"] & int(TradeFlags.IS_BLOCK)

    # Zero price / zero amount / post-expiry dropped
    assert normalize_raw_trade({"timestamp": _ms(2026, 12, 10), "trade_seq": 1, "price": 0.0, "amount": 1.0}, inst) is None
    assert normalize_raw_trade({"timestamp": _ms(2026, 12, 10), "trade_seq": 2, "price": 0.1, "amount": 0.0}, inst) is None
    assert normalize_raw_trade({"timestamp": _ms(2026, 12, 25, 8, 0, 0), "trade_seq": 3, "price": 0.1, "amount": 1.0}, inst) is None

    table = pa.Table.from_pylist([good, sanitized], schema=canonical_trade_schema())
    assert table.schema.equals(canonical_trade_schema(), check_metadata=False)
    frame = table.to_pandas()
    _validate_trade_frame(frame)


def test_sync_instruments_preserves_btc_and_isolates_eth(tmp_path: Path) -> None:
    btc_path = instrument_path_for_currency(tmp_path, "BTC")
    btc_path.parent.mkdir(parents=True, exist_ok=True)
    old_btc_name = "BTC-25DEC26-100000-C"
    old_btc_id = stable_instrument_id(old_btc_name)
    old_row = {
        "instrument_id": old_btc_id,
        "instrument_name": old_btc_name,
        "currency": "BTC",
        "expiry_timestamp_ms": _ms(2026, 12, 25, 8, 0, 0),
        "strike_usd": 100000.0,
        "option_type": 1,
        "creation_timestamp_ms": _ms(2026, 1, 1),
        "contract_size": 1.0,
        "tick_size": 0.0001,
        "min_trade_amount": 0.1,
        "settlement_currency": "BTC",
        "is_expired": False,
        "activated_at_ms": _ms(2026, 2, 1),
        "activation_seq": 77,
        "metadata_source": 1,
        "parse_status": 1,
        "quality_flags": 0,
        "dataset_version_id": 1,
    }
    pq.write_table(pa.Table.from_pylist([old_row], schema=instrument_schema()), btc_path)

    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        ccy = params["currency"]
        expired = params["expired"] == "true"
        if ccy == "BTC" and not expired:
            return {
                "result": [
                    {
                        "instrument_name": "BTC-26MAR27-120000-P",
                        "base_currency": "BTC",
                        "expiration_timestamp": _ms(2027, 3, 26, 8, 0, 0),
                        "strike": 120000.0,
                        "option_type": "put",
                        "contract_size": 1.0,
                        "tick_size": 0.0001,
                        "min_trade_amount": 0.1,
                        "settlement_currency": "BTC",
                    }
                ]
            }
        if ccy == "BTC" and expired:
            return {
                "result": [
                    {
                        "instrument_name": old_btc_name,
                        "base_currency": "BTC",
                        "expiration_timestamp": _ms(2026, 12, 25, 8, 0, 0),
                        "strike": 100000.0,
                        "option_type": "call",
                        "contract_size": 1.0,
                        "settlement_currency": "BTC",
                    }
                ]
            }
        if ccy == "ETH" and not expired:
            return {
                "result": [
                    {
                        "instrument_name": "ETH-26MAR27-4000-C",
                        "base_currency": "ETH",
                        "expiration_timestamp": _ms(2027, 3, 26, 8, 0, 0),
                        "strike": 4000.0,
                        "option_type": "call",
                        "contract_size": 1.0,
                        "settlement_currency": "ETH",
                    }
                ]
            }
        return {"result": []}

    sess = _FakeSession(handler)
    btc_map = sync_instruments(tmp_path, "BTC", sess)
    eth_map = sync_instruments(tmp_path, "ETH", sess)

    assert len(btc_map) == 2
    assert btc_map[old_btc_name]["instrument_id"] == old_btc_id
    assert btc_map[old_btc_name]["activated_at_ms"] == _ms(2026, 2, 1)
    assert btc_map[old_btc_name]["activation_seq"] == 77
    assert "BTC-26MAR27-120000-P" in btc_map
    assert "ETH-26MAR27-4000-C" not in btc_map

    eth_path = instrument_path_for_currency(tmp_path, "ETH")
    assert eth_path.name == "instruments_ETH.parquet"
    assert list(eth_map.keys()) == ["ETH-26MAR27-4000-C"]
    # Confirm BTC parquet stays 100% pure BTC.
    btc_currencies = set(pq.read_table(btc_path, columns=["currency"])["currency"].to_pylist())
    assert btc_currencies == {"BTC"}


def test_rebuild_snapshot_5m_days_btc_and_eth(tmp_path: Path) -> None:
    for ccy, strike, index_px, expiry in (
        ("BTC", 100000.0, 100000.0, _ms(2026, 12, 25, 8, 0, 0)),
        ("ETH", 3500.0, 3500.0, _ms(2026, 12, 25, 8, 0, 0)),
    ):
        name = f"{ccy}-25DEC26-{int(strike)}-C"
        inst_id = stable_instrument_id(name)
        inst_row = {
            "instrument_id": inst_id,
            "instrument_name": name,
            "currency": ccy,
            "expiry_timestamp_ms": expiry,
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
        ip = instrument_path_for_currency(tmp_path, ccy)
        ip.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([inst_row], schema=instrument_schema()), ip)

        # Warmup day + target day trades so activity passes min_regular_trades=2.
        d1 = date(2026, 12, 9)
        d2 = date(2026, 12, 10)
        t_rows_1 = [
            normalize_raw_trade(
                {"timestamp": _ms(2026, 12, 9, 23, 55, 0), "trade_seq": 1, "price": 0.05, "mark_price": 0.05, "iv": 60.0, "index_price": index_px, "amount": 2.0, "direction": "buy"},
                inst_row,
            ),
            normalize_raw_trade(
                {"timestamp": _ms(2026, 12, 9, 23, 56, 0), "trade_seq": 2, "price": 0.051, "mark_price": 0.05, "iv": 60.0, "index_price": index_px, "amount": 2.0, "direction": "sell"},
                inst_row,
            ),
        ]
        t_rows_2 = [
            normalize_raw_trade(
                {"timestamp": _ms(2026, 12, 10, 0, 1, 0), "trade_seq": 3, "price": 0.052, "mark_price": 0.051, "iv": 61.0, "index_price": index_px * 1.001, "amount": 3.0, "direction": "buy"},
                inst_row,
            ),
        ]
        merge_and_write_trade_day(tmp_path, ccy, d1, [r for r in t_rows_1 if r], merge_existing=False)
        merge_and_write_trade_day(tmp_path, ccy, d2, [r for r in t_rows_2 if r], merge_existing=False)

        # Merge partial day test: adding seq=4 preserves seq=3.
        t_rows_2_extra = [
            normalize_raw_trade(
                {"timestamp": _ms(2026, 12, 10, 0, 2, 0), "trade_seq": 4, "price": 0.053, "mark_price": 0.052, "iv": 61.5, "index_price": index_px * 1.002, "amount": 1.0, "direction": "sell"},
                inst_row,
            ),
        ]
        res = merge_and_write_trade_day(tmp_path, ccy, d2, [r for r in t_rows_2_extra if r], merge_existing=True)
        assert res["rows"] == 2
        assert res["existing_rows"] == 1

        snap_res = rebuild_snapshot_5m_days(tmp_path, ccy, d2, d2, overwrite_days={d2})
        assert snap_res["days_written"] == 1
        assert snap_res["rows_written"] > 0

        out_p = partition_file(snapshot_dir_for_currency(tmp_path, ccy), d2)
        assert out_p.is_file()
        pf = pq.ParquetFile(out_p)
        assert pf.schema_arrow.equals(snapshot_5m_schema(), check_metadata=False)
        meta = {k.decode(): v.decode() for k, v in pf.schema_arrow.metadata.items()}
        assert meta["premium_currency"] == ccy


def test_black76_greeks_and_cap2_idempotent_append(tmp_path: Path) -> None:
    cd, cg, cv, ct = black76_greeks(forward=100000.0, strike=100000.0, ttm_years=30.0 / 365.0, iv_pct=60.0, option_type=1)
    pd_, pg, pv, pt = black76_greeks(forward=100000.0, strike=100000.0, ttm_years=30.0 / 365.0, iv_pct=60.0, option_type=-1)
    assert cd is not None and pd_ is not None
    assert math.isclose(cd - pd_, 1.0, abs_tol=1e-9)
    assert cg is not None and cg > 0 and math.isclose(cg, pg or 0.0, abs_tol=1e-12)
    assert cv is not None and cv > 0 and math.isclose(cv, pv or 0.0, abs_tol=1e-9)
    assert ct is not None and ct < 0 and math.isclose(ct, pt or 0.0, abs_tol=1e-9)
    assert black76_greeks(forward=0.0, strike=100000.0, ttm_years=0.1, iv_pct=60.0, option_type=1) == (None, None, None, None)

    def handler(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        ccy = params["currency"]
        if ccy == "BTC":
            return {
                "result": [
                    {
                        "instrument_name": "BTC-25DEC26-100000-C",
                        "creation_timestamp": _ms(2026, 12, 19, 5, 0, 0),
                        "bid_price": 0.04,
                        "ask_price": 0.042,
                        "mid_price": 0.041,
                        "mark_price": 0.041,
                        "mark_iv": 55.0,
                        "last": 0.041,
                        "underlying_price": 98000.0,
                        "underlying_index": "BTC-25DEC26",
                        "estimated_delivery_price": 97950.0,
                        "interest_rate": 0.0,
                        "open_interest": 1234.5,
                        "volume": 50.0,
                        "volume_usd": 4900000.0,
                    },
                    {"instrument_name": "BTC-PERPETUAL"},
                ]
            }
        return {
            "result": [
                {
                    "instrument_name": "ETH-25DEC26-3500-P",
                    "creation_timestamp": _ms(2026, 12, 19, 5, 0, 0),
                    "bid_price": 0.03,
                    "ask_price": 0.032,
                    "mid_price": 0.031,
                    "mark_price": 0.031,
                    "mark_iv": 65.0,
                    "last": 0.031,
                    "underlying_price": 3450.0,
                    "underlying_index": "ETH-25DEC26",
                    "estimated_delivery_price": 3449.0,
                    "interest_rate": 0.0,
                    "open_interest": 567.0,
                    "volume": 20.0,
                    "volume_usd": 69000.0,
                }
            ]
        }

    sess = _FakeSession(handler)
    lock_p = tmp_path / "chain_5m.lock"
    tick1 = _ms(2026, 12, 19, 5, 0, 12)
    tick1_dup = _ms(2026, 12, 19, 5, 2, 45)
    tick2 = _ms(2026, 12, 19, 5, 5, 8)

    r1 = capture_chain_snapshot(tmp_path, ("BTC", "ETH"), session=sess, now_ms=tick1, lock_path=lock_p)
    assert r1["currencies"]["BTC"]["active_contracts"] == 1
    assert r1["currencies"]["BTC"]["skipped_non_option"] == 1
    assert r1["currencies"]["ETH"]["active_contracts"] == 1

    # Duplicate inside same 5m bucket stays idempotent (1 row).
    r_dup = capture_chain_snapshot(tmp_path, ("BTC", "ETH"), session=sess, now_ms=tick1_dup, lock_path=lock_p)
    assert r_dup["currencies"]["BTC"]["daily_total_rows"] == 1

    # Next 5m bucket appends cleanly (2 rows).
    r2 = capture_chain_snapshot(tmp_path, ("BTC", "ETH"), session=sess, now_ms=tick2, lock_path=lock_p)
    assert r2["currencies"]["BTC"]["daily_total_rows"] == 2
    assert r2["currencies"]["ETH"]["daily_total_rows"] == 2

    btc_file = Path(r2["currencies"]["BTC"]["path"])
    tbl = pq.ParquetFile(btc_file).read()
    assert tbl.schema.equals(chain_snapshot_5m_schema(), check_metadata=False)
    assert tbl.num_rows == 2
    assert tbl["delta"][0].as_py() is not None
