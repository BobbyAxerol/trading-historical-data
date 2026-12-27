"""Unit tests for OKX Arbops Extended (tools/okx_arbops)."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import pyarrow as pa
import pytest

from tools.okx_arbops.audit import audit_okx_arbops
from tools.okx_arbops.common import overlap_merge_parquet
from tools.okx_arbops.funding_full import (
    FUNDING_SCHEMA,
    MANDATORY_ALTSCALP,
    MANDATORY_COINM,
    compute_funding_intervals,
    parse_funding_zip,
)
from tools.okx_arbops.ohlcv_1m import OHLCV_SCHEMA, parse_candle_zip, parse_rest_candle_rows
from tools.okx_arbops.option_trades import parse_option_id, parse_option_trades_zip
from tools.okx_arbops.pit_metadata import (
    DISCOUNT_TIERS_SCHEMA,
    INSTRUMENTS_SCHEMA,
    LOAN_QUOTA_SCHEMA,
    POSITION_TIERS_SCHEMA,
)
from tools.okx_arbops.mark_index_1m import MARK_INDEX_SCHEMA
from tools.okx_arbops.spread_book import (
    SPREAD_BOOK_L5_SCHEMA,
    SPREAD_CANDLE_SCHEMA,
    parse_spread_book_l5,
    parse_spread_candles,
)
from tools.okx_arbops.staking_apy import STAKING_APY_SCHEMA


def _make_zip(filename: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, text)
    return buf.getvalue()


def test_parse_candle_zip_filters_unconfirmed_and_bad_ohlc() -> None:
    csv_text = "\n".join(
        [
            "instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm",
            "USDC-USDT,1.0008,1.0010,1.0007,1.0009,10,10,10,1717171200000,1",
            "USDC-USDT,1.0008,1.0010,1.0007,1.0009,10,10,10,1717171260000,0",  # unconfirmed
            "USDC-USDT,1.0008,1.0005,1.0007,1.0009,10,10,10,1717171320000,1",  # high < open
            "USDC-USDT,-1.0,1.0,1.0,1.0,10,10,10,1717171380000,1",  # negative
        ]
    )
    rows = parse_candle_zip(_make_zip("USDC-USDT-candlesticks-2024-06.csv", csv_text), bar="1m")
    assert len(rows) == 1
    assert rows[0]["open_time_ms"] == 1717171200000
    assert rows[0]["known_from_ms"] == 1717171260000


def test_parse_rest_candle_rows() -> None:
    raw = [
        ["1717171200000", "10.0", "11.0", "9.5", "10.5", "100", "100", "1050", "1"],
        ["1717171260000", "10.5", "11.0", "10.0", "10.8", "50", "50", "540", "0"],
    ]
    rows = parse_rest_candle_rows(raw, bar="1H")
    assert len(rows) == 1
    assert rows[0]["known_from_ms"] == 1717171200000 + 3_600_000


def test_parse_funding_zip_and_intervals() -> None:
    csv_text = "\n".join(
        [
            "instrument_name,funding_rate,funding_time",
            "ETH-USD-SWAP,0.0001,1700000000000",
            "ETH-USD-SWAP,0.0002,1700028800000",  # +8h
            "ETH-USD-SWAP,0.0003,1700043200000",  # +4h
            "ETH-USD-SWAP,0.0004,1700046800000",  # +1h
            "ETH-USD-SWAP,0.0005,1700100800000",  # +15h gap -> None
        ]
    )
    rows = parse_funding_zip(_make_zip("ETH-USD-SWAP-fundingrates-2023-11.csv", csv_text))
    assert len(rows) == 5
    ivs = compute_funding_intervals([r["funding_time_ms"] for r in rows])
    assert ivs == [None, 8.0, 4.0, 1.0, None]


def test_parse_option_trades_zip() -> None:
    assert parse_option_id("BTC-USD-261217-39000-P") == ("2026-12-17", 39000.0, "P")
    assert parse_option_id("BAD-ID") is None
    csv_text = "\n".join(
        [
            "instrument_name,trade_id,side,price,size,created_time,source",
            "BTC-USD-261217-39000-P,171,sell,0.0013,30.0,1797436996986,0",
            "BTC-USD-261217-39000-P,172,buy,0,10.0,1797436996987,0",  # rejected zero px
            "INVALID,173,buy,0.1,1.0,1797436996988,0",  # rejected bad id
        ]
    )
    rows, rej = parse_option_trades_zip(_make_zip("BTC-USD-optionchain-trades-2026-12.csv", csv_text))
    assert len(rows) == 1
    assert rej == 2
    assert rows[0]["expiry_date"] == "2026-12-17"
    assert rows[0]["strike"] == 39000.0
    assert rows[0]["option_type"] == "P"


def test_spread_negative_prices_and_empty_book_sides() -> None:
    candles = parse_spread_candles(
        [
            ["1798279200000", "-12.5", "0.0", "-15.0", "-5.0", "25", "1"],
            ["1798282800000", "0.0", "0.0", "0.0", "0.0", "0", "1"],
            ["1798286400000", "-1.0", "-2.0", "-3.0", "-1.5", "1", "1"],  # high < open
            ["1798290000000", "-1.0", "1.0", "-2.0", "0.0", "1", "0"],  # unconfirmed
        ],
        bar="1H",
    )
    assert len(candles) == 2
    assert candles[0]["open"] == -12.5
    assert candles[1]["close"] == 0.0

    book = parse_spread_book_l5(
        "ETH-USD-270129_ETH-USD-270924",
        {"bids": [["35.85", "466570", "1"], ["35.8", "100", "1"]], "asks": [], "ts": "1798284809187"},
        1798284809200,
    )
    assert book["bid_px_1"] == 35.85
    assert book["ask_px_1"] is None
    assert book["mid_px"] is None
    assert book["spread_abs"] is None
    assert book["bid_depth_5"] == pytest.approx(466670.0)
    assert book["ask_depth_5"] == 0.0
    assert book["known_from_ms"] == 1798284809200


def test_overlap_merge_idempotency(tmp_path: Path) -> None:
    dst = tmp_path / "part-000.parquet"
    r1 = [
        {"timestamp_ms": 1000, "apy_annual": 0.02, "known_from_ms": 1000, "source": "s"},
        {"timestamp_ms": 2000, "apy_annual": 0.03, "known_from_ms": 2000, "source": "s"},
    ]
    assert overlap_merge_parquet(
        dst, r1, STAKING_APY_SCHEMA, ts_col="timestamp_ms", key_fn=lambda r: r["timestamp_ms"], sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=tmp_path
    ) == 2
    # Merge overlapping ts=2000 + new ts=3000
    r2 = [
        {"timestamp_ms": 2000, "apy_annual": 0.035, "known_from_ms": 2000, "source": "s"},
        {"timestamp_ms": 3000, "apy_annual": 0.04, "known_from_ms": 3000, "source": "s"},
    ]
    assert overlap_merge_parquet(
        dst, r2, STAKING_APY_SCHEMA, ts_col="timestamp_ms", key_fn=lambda r: r["timestamp_ms"], sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=tmp_path
    ) == 3


def test_audit_okx_arbops_pass_and_fail(tmp_path: Path) -> None:
    oh = tmp_path / "ohlcv"
    fu = tmp_path / "funding"
    st = tmp_path / "staking"
    mi = tmp_path / "mark_index"
    pi = tmp_path / "pit"
    op = tmp_path / "options"
    sp = tmp_path / "spread"
    me = tmp_path / "_meta"

    overlap_merge_parquet(
        oh / "market=SPOT/bar=1m/inst=USDC-USDT/year=2024/month=06/part-000.parquet",
        [{"open_time_ms": 1000, "open": 1.0, "high": 1.1, "low": 0.9, "close": 1.0, "vol": 1.0, "vol_ccy": 1.0, "vol_quote": 1.0, "confirm": 1, "known_from_ms": 61000}],
        OHLCV_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    for sym in list(MANDATORY_COINM) + list(MANDATORY_ALTSCALP):
        overlap_merge_parquet(
            fu / f"inst={sym}/year=2024/part-000.parquet",
            [{"funding_time_ms": 1000, "funding_rate": 0.0001, "realized_rate": 0.0001, "funding_interval_hours": 8.0, "known_from_ms": 1000, "source": "rest"}],
            FUNDING_SCHEMA, ts_col="funding_time_ms", key_fn=lambda r: r["funding_time_ms"], sort_cols=[("funding_time_ms", "ascending")], acl_stop_at=tmp_path,
        )
    for asset in ("BETH", "BNSOL"):
        overlap_merge_parquet(
            st / f"asset={asset}/year=2026/part-000.parquet",
            [{"timestamp_ms": 1000, "apy_annual": 0.03, "known_from_ms": 1000, "source": "okx_staking_defi_public"}],
            STAKING_APY_SCHEMA, ts_col="timestamp_ms", key_fn=lambda r: r["timestamp_ms"], sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=tmp_path,
        )
    overlap_merge_parquet(
        mi / "kind=mark/bar=1H/inst=BTC-USDT-SWAP/year=2024/month=01/part-000.parquet",
        [{"open_time_ms": 1000, "open": 40000.0, "high": 40100.0, "low": 39900.0, "close": 40050.0, "confirm": 1, "known_from_ms": 3601000}],
        MARK_INDEX_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        pi / "kind=instruments/year=2026/part-000.parquet",
        [{"snapshot_ts_ms": 0, "snapshot_date": "2026-12-26", "inst_type": "SPOT", "inst_id": "BTC-USDT", "inst_family": "", "uly": "", "base_ccy": "BTC", "quote_ccy": "USDT", "settle_ccy": "", "ct_type": "", "ct_val": None, "ct_mult": None, "ct_val_ccy": "", "lot_sz": 0.0001, "min_sz": 0.0001, "tick_sz": 0.1, "max_mkt_sz": 100.0, "list_time_ms": 0, "exp_time_ms": None, "strike": None, "opt_type": "", "state": "live", "known_from_ms": 1000}],
        INSTRUMENTS_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["snapshot_date"], r["inst_id"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        pi / "kind=discount_tiers/year=2026/part-000.parquet",
        [{"snapshot_ts_ms": 0, "snapshot_date": "2026-12-26", "ccy": "BETH", "tier": 1, "min_amt": 0.0, "max_amt": 500.0, "discount_rate": 0.98, "liq_penalty_rate": 0.02, "dis_ccy_eq": 490.0, "min_discount_rate": 0.8, "collateral_restrict": False, "known_from_ms": 1000}],
        DISCOUNT_TIERS_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["snapshot_date"], r["ccy"], r["tier"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        pi / "kind=position_tiers/year=2026/part-000.parquet",
        [{"snapshot_ts_ms": 0, "snapshot_date": "2026-12-26", "inst_type": "SWAP", "inst_family": "BTC-USDT", "tier": 1, "min_sz": 0.0, "max_sz": 100.0, "mmr": 0.004, "imr": 0.01, "max_lever": 100.0, "opt_mgn_factor": None, "quote_max_loan": None, "base_max_loan": None, "known_from_ms": 1000}],
        POSITION_TIERS_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["snapshot_date"], r["inst_family"], r["tier"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        pi / "kind=loan_quota/year=2026/part-000.parquet",
        [{"snapshot_ts_ms": 0, "snapshot_date": "2026-12-26", "ccy": "ETH", "basic_rate": 0.0001, "quota": 100.0, "vip_level": "BASIC", "loan_quota_coef": 1.0, "known_from_ms": 1000}],
        LOAN_QUOTA_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["snapshot_date"], r["ccy"], r["vip_level"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )
    for fam in ("BTC-USD", "ETH-USD"):
        overlap_merge_parquet(
            op / f"inst_family={fam}/year=2026/month=12/part-000.parquet",
            [{"created_time_ms": 1000, "trade_id": 1, "instrument_name": f"{fam}-261225-3000-C", "expiry_date": "2026-12-25", "strike": 3000.0, "option_type": "C", "side": "buy", "price": 0.05, "size": 1.0, "trade_source": "0", "known_from_ms": 1000}],
            pa.schema([
                ("created_time_ms", pa.int64()), ("trade_id", pa.int64()), ("instrument_name", pa.string()),
                ("expiry_date", pa.string()), ("strike", pa.float64()), ("option_type", pa.string()),
                ("side", pa.string()), ("price", pa.float64()), ("size", pa.float64()),
                ("trade_source", pa.string()), ("known_from_ms", pa.int64()),
            ]),
            ts_col="created_time_ms", key_fn=lambda r: (r["instrument_name"], r["trade_id"], r["created_time_ms"]),
            sort_cols=[("created_time_ms", "ascending")], acl_stop_at=tmp_path,
        )
    overlap_merge_parquet(
        sp / "kind=candles/bar=1H/sprd=ETH-USD-270129_ETH-USD-270924/year=2026/month=12/part-000.parquet",
        [{"open_time_ms": 1000, "open": -5.0, "high": 0.0, "low": -6.0, "close": -2.0, "vol": 1.0, "confirm": 1, "known_from_ms": 3601000}],
        SPREAD_CANDLE_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        sp / "kind=book_l5/year=2026/month=12/day=26/part-000.parquet",
        [parse_spread_book_l5("ETH-USD-270129_ETH-USD-270924", {"bids": [["1.0", "10"]], "asks": [], "ts": "1000"}, 1000)],
        SPREAD_BOOK_L5_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["sprd_id"], r["snapshot_ts_ms"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )

    rep_ok = audit_okx_arbops(
        ohlcv_root=oh, funding_root=fu, staking_root=st, mark_index_root=mi,
        pit_root=pi, option_trades_root=op, spread_root=sp, meta_root=me, write_report=False,
    )
    assert rep_ok["status"] == "PASS", rep_ok["violations"]

    # Introduce forbidden Hive key 'year' or invalid negative apy -> FAIL
    overlap_merge_parquet(
        st / "asset=BETH/year=2026/part-000.parquet",
        [{"timestamp_ms": 2000, "apy_annual": -0.1, "known_from_ms": 2000, "source": "bad"}],
        STAKING_APY_SCHEMA, ts_col="timestamp_ms", key_fn=lambda r: r["timestamp_ms"], sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=tmp_path,
    )
    rep_bad = audit_okx_arbops(
        ohlcv_root=oh, funding_root=fu, staking_root=st, mark_index_root=mi,
        pit_root=pi, option_trades_root=op, spread_root=sp, meta_root=me, write_report=False,
    )
    assert rep_bad["status"] == "FAIL"
    assert rep_bad["violations_count"] >= 1


def test_rc17_loaders_end_to_end(tmp_path: Path) -> None:
    import data_loader as dl
    import primus.historical_market_data as hmd

    for cls_name in (
        "OkxArbopsOhlcv1m",
        "OkxFundingRatesFull",
        "OkxStakingApyDaily",
        "OkxMarkIndex1m",
        "OkxPitMetadataRisk",
        "OkxOptionTradesHistory",
        "OkxSpreadBookHistory",
    ):
        assert getattr(dl, cls_name) is getattr(hmd, cls_name)

    base = tmp_path / "crypto/okx_arbops_v1"
    overlap_merge_parquet(
        base / "ohlcv/market=SPOT/bar=1m/inst=USDC-USDT/year=2024/month=06/part-000.parquet",
        [{"open_time_ms": 1717200000000, "open": 1.0, "high": 1.001, "low": 0.999, "close": 1.0, "vol": 1.0, "vol_ccy": 1.0, "vol_quote": 1.0, "confirm": 1, "known_from_ms": 1717200060000}],
        OHLCV_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "funding_full/inst=ETH-USD-SWAP/year=2024/part-000.parquet",
        [{"funding_time_ms": 1717200000000, "funding_rate": 0.0001, "realized_rate": 0.0001, "funding_interval_hours": 8.0, "known_from_ms": 1717200000000, "source": "rest"}],
        FUNDING_SCHEMA, ts_col="funding_time_ms", key_fn=lambda r: r["funding_time_ms"], sort_cols=[("funding_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "staking_apy/asset=BETH/year=2026/part-000.parquet",
        [{"timestamp_ms": 1767225600000, "apy_annual": 0.025, "known_from_ms": 1767225600000, "source": "okx_staking_defi_public"}],
        STAKING_APY_SCHEMA, ts_col="timestamp_ms", key_fn=lambda r: r["timestamp_ms"], sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "mark_index/kind=mark/bar=1H/inst=BTC-USDT-SWAP/year=2024/month=06/part-000.parquet",
        [{"open_time_ms": 1717200000000, "open": 67000.0, "high": 67100.0, "low": 66900.0, "close": 67050.0, "confirm": 1, "known_from_ms": 1717203600000}],
        MARK_INDEX_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "pit_metadata/kind=discount_tiers/year=2026/part-000.parquet",
        [{"snapshot_ts_ms": 1767225600000, "snapshot_date": "2026-01-01", "ccy": "BETH", "tier": 1, "min_amt": 0.0, "max_amt": 500.0, "discount_rate": 0.98, "liq_penalty_rate": 0.02, "dis_ccy_eq": 490.0, "min_discount_rate": 0.8, "collateral_restrict": False, "known_from_ms": 1767225601000}],
        DISCOUNT_TIERS_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["snapshot_date"], r["ccy"], r["tier"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "option_trades/inst_family=BTC-USD/year=2024/month=06/part-000.parquet",
        [{"created_time_ms": 1717200000000, "trade_id": 1, "instrument_name": "BTC-USD-240628-70000-C", "expiry_date": "2024-06-28", "strike": 70000.0, "option_type": "C", "side": "buy", "price": 0.02, "size": 5.0, "trade_source": "0", "known_from_ms": 1717200000000}],
        pa.schema([
            ("created_time_ms", pa.int64()), ("trade_id", pa.int64()), ("instrument_name", pa.string()),
            ("expiry_date", pa.string()), ("strike", pa.float64()), ("option_type", pa.string()),
            ("side", pa.string()), ("price", pa.float64()), ("size", pa.float64()),
            ("trade_source", pa.string()), ("known_from_ms", pa.int64()),
        ]),
        ts_col="created_time_ms", key_fn=lambda r: (r["instrument_name"], r["trade_id"], r["created_time_ms"]), sort_cols=[("created_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "spread_book/kind=candles/bar=1H/sprd=ETH-USD-270129_ETH-USD-270924/year=2026/month=12/part-000.parquet",
        [{"open_time_ms": 1767225600000, "open": -10.0, "high": 0.0, "low": -12.0, "close": -3.0, "vol": 2.0, "confirm": 1, "known_from_ms": 1767229200000}],
        SPREAD_CANDLE_SCHEMA, ts_col="open_time_ms", key_fn=lambda r: r["open_time_ms"], sort_cols=[("open_time_ms", "ascending")], acl_stop_at=tmp_path,
    )
    overlap_merge_parquet(
        base / "spread_book/kind=book_l5/year=2026/month=12/day=26/part-000.parquet",
        [parse_spread_book_l5("ETH-USD-270129_ETH-USD-270924", {"bids": [["1.0", "10"]], "asks": [], "ts": "1767225600000"}, 1767225600000)],
        SPREAD_BOOK_L5_SCHEMA, ts_col="snapshot_ts_ms", key_fn=lambda r: (r["sprd_id"], r["snapshot_ts_ms"]), sort_cols=[("snapshot_ts_ms", "ascending")], acl_stop_at=tmp_path,
    )

    assert len(dl.OkxArbopsOhlcv1m(storage_root=tmp_path).load("USDC-USDT", "SPOT", bar="1m")) == 1
    assert len(dl.OkxFundingRatesFull(storage_root=tmp_path).load("ETH-USD-SWAP")) == 1
    assert len(dl.OkxStakingApyDaily(storage_root=tmp_path).load("BETH")) == 1
    assert len(dl.OkxMarkIndex1m(storage_root=tmp_path).load("BTC-USDT-SWAP", "mark", bar="1H")) == 1
    assert dl.OkxPitMetadataRisk(storage_root=tmp_path).latest_date("discount_tiers") == "2026-01-01"
    assert len(dl.OkxOptionTradesHistory(storage_root=tmp_path).load("BTC-USD")) == 1
    sp_loader = dl.OkxSpreadBookHistory(storage_root=tmp_path)
    assert len(sp_loader.load_candles("ETH-USD-270129_ETH-USD-270924", bar="1H")) == 1
    assert len(sp_loader.load_book_l5("ETH-USD-270129_ETH-USD-270924")) == 1
