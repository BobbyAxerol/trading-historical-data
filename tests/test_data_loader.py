import os
import sys
import tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent.resolve()))

import unittest
import pandas as pd
import data_loader
from data_loader import (
    load_data,
    validate_data,
    VnStock1m,
    VnStockDaily,
    VNDailyMatrix,
    VnFutures1m,
    CryptoBinance1m,
    CryptoBinanceQuarterly1m,
    BinanceOrderBookSnapshot1h,
    BinanceFuturesMetrics5m,
    CryptoDailyMatrix,
)


class TestDataLoaderClasses(unittest.TestCase):
    """Exercise reader routing with self-contained Parquet fixtures.

    These are source-tree tests. They must not silently depend on the
    production runtime lake, which is deliberately outside the Git checkout
    on a clean VPS.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.storage = Path(self.tmp.name) / "storage"
        self.old_storage_dir = data_loader.STORAGE_DIR
        self.old_reader_root = os.environ.get("HISTORICAL_MARKET_DATA_ROOT")
        self.old_manifest_flag = os.environ.get("HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST")
        os.environ.pop("HISTORICAL_MARKET_DATA_ROOT", None)
        os.environ.pop("HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST", None)
        data_loader.STORAGE_DIR = self.storage
        self._write_fixtures()

    def tearDown(self):
        data_loader.STORAGE_DIR = self.old_storage_dir
        self._restore_env("HISTORICAL_MARKET_DATA_ROOT", self.old_reader_root)
        self._restore_env("HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST", self.old_manifest_flag)
        self.tmp.cleanup()

    @staticmethod
    def _restore_env(name: str, value: str | None) -> None:
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value

    def _write_parquet(self, relative: str, frame: pd.DataFrame) -> None:
        path = self.storage / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)

    @staticmethod
    def _ohlcv(symbol: str, times: pd.DatetimeIndex) -> pd.DataFrame:
        base = pd.Series(range(len(times)), dtype="float64") + 100.0
        return pd.DataFrame(
            {
                "time": times,
                "symbol": symbol,
                "open": base,
                "high": base + 2.0,
                "low": base - 1.0,
                "close": base + 1.0,
                "volume": 10.0,
            }
        )

    def _write_matrix(self, relative: str, symbols: list[str]) -> None:
        index = pd.date_range("2026-06-01", periods=5, freq="D", name="time")
        frame = pd.DataFrame({symbol: range(100, 105) for symbol in symbols}, index=index)
        path = self.storage / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path)

    def _write_fixtures(self) -> None:
        minute_times = pd.date_range("2026-06-01 09:00", periods=5, freq="min")
        daily_times = pd.date_range("2026-06-01", periods=5, freq="D")
        self._write_parquet("vn/equity/1d/symbol=AAA/year=2026/part.parquet", self._ohlcv("AAA", daily_times))
        self._write_parquet("vn/equity/1m/symbol=ACB/year=2026/month=06/part.parquet", self._ohlcv("ACB", minute_times))
        self._write_parquet("vn/futures/1m/symbol=VN30F1M/year=2026/month=06/part.parquet", self._ohlcv("VN30F1M", minute_times))
        self._write_parquet("crypto/binance_futures/1m/symbol=BTCUSDT/year=2026/month=06/part.parquet", self._ohlcv("BTCUSDT", minute_times))
        self._write_parquet("crypto/binance_futures/1m/symbol=BTCUSDT_240329/year=2026/month=06/part.parquet", self._ohlcv("BTCUSDT_240329", minute_times))

        metrics = self._ohlcv("BTCUSDT", minute_times).drop(columns=["open", "high", "low", "close", "volume"])
        metrics = metrics.assign(
            market="um",
            contract_type="PERPETUAL",
            sum_open_interest=1.0,
            sum_open_interest_value=100.0,
            count_toptrader_long_short_ratio=1.1,
            sum_toptrader_long_short_ratio=1.2,
            count_long_short_ratio=1.3,
            sum_taker_long_short_vol_ratio=1.4,
            source="fixture",
            ingested_at="2026-06-01T00:00:00+00:00",
        )
        self._write_parquet("crypto/binance_futures_metrics/5m/symbol=BTCUSDT/year=2026/month=06/part.parquet", metrics)

        orderbook = metrics[["time", "market", "symbol", "contract_type", "source", "ingested_at"]].assign(
            sample_time=minute_times,
            mid_price=100.0,
            best_bid=99.0,
            best_ask=101.0,
            spread=2.0,
            spread_bps=200.0,
            bid_depth_1pct=10.0,
            ask_depth_1pct=11.0,
            q_bid_depth_1pct=1000.0,
            q_ask_depth_1pct=1100.0,
            imbalance_1pct=0.0,
            depth_limit=1000.0,
        )
        self._write_parquet("crypto/binance_orderbook_snapshot/1h/symbol=BTCUSDT/year=2026/month=06/part.parquet", orderbook)

        for feature in ("open", "high", "low", "close", "volume"):
            self._write_matrix(f"crypto/binance_daily_matrix/{feature}.parquet", ["BTCUSDT", "ETHUSDT"])
            self._write_matrix(f"vn/equity/daily_matrix/{feature}.parquet", ["FPT", "VCB"])

    def test_vn_stock_daily_class(self):
        # AAA exists in partitioned storage
        df = VnStockDaily().load(symbols="AAA")
        self.assertFalse(df.empty, "Stock 1D should not be empty")
        self.assertEqual(df["symbol"].iloc[0], "AAA")
        self.assertIn("time", df.columns)
        
        # Verify timezone naive output (Asia/Ho_Chi_Minh)
        self.assertIsNone(df["time"].dt.tz)
        self.assertTrue(pd.api.types.is_numeric_dtype(df["close"]))

    def test_vn_stock_1m_class(self):
        # ACB exists in partitioned storage
        df = VnStock1m().load(symbols="ACB")
        self.assertFalse(df.empty, "Stock 1M should not be empty")
        self.assertEqual(df["symbol"].iloc[0], "ACB")
        self.assertIsNone(df["time"].dt.tz)

    def test_vn_futures_1m_class(self):
        # VN30F1M exists in partitioned storage
        df = VnFutures1m().load(symbols="VN30F1M")
        if not df.empty:
            self.assertEqual(df["symbol"].iloc[0], "VN30F1M")
            self.assertIsNone(df["time"].dt.tz)

    def test_crypto_binance_1m_class(self):
        # BTCUSDT exists in partitioned storage
        df = CryptoBinance1m().load(symbols="BTCUSDT")
        if not df.empty:
            self.assertEqual(df["symbol"].iloc[0], "BTCUSDT")
            self.assertIsNone(df["time"].dt.tz)

    def test_crypto_binance_quarterly_1m_alias(self):
        df = CryptoBinanceQuarterly1m().load(symbols="BTCUSDT_240329", limit=5, check_val=False)
        if not df.empty:
            self.assertEqual(df["symbol"].iloc[0], "BTCUSDT_240329")
            self.assertIsNone(df["time"].dt.tz)

    def test_binance_orderbook_snapshot_class_exists(self):
        df = BinanceOrderBookSnapshot1h().load(symbols="BTCUSDT", limit=5, check_val=False)
        if not df.empty:
            self.assertEqual(df["symbol"].iloc[0], "BTCUSDT")
            self.assertIn("bid_depth_1pct", df.columns)
            self.assertIn("q_bid_depth_1pct", df.columns)

    def test_binance_futures_metrics_class_exists(self):
        df = BinanceFuturesMetrics5m().load(symbols="BTCUSDT", limit=5, check_val=False)
        if not df.empty:
            self.assertEqual(df["symbol"].iloc[0], "BTCUSDT")
            self.assertIn("sum_open_interest", df.columns)
            self.assertIn("count_long_short_ratio", df.columns)

    def test_crypto_daily_matrix_class(self):
        # Close feature daily matrix
        df = CryptoDailyMatrix().load(feature="close")
        self.assertFalse(df.empty, "Close matrix should not be empty")
        self.assertIn("BTCUSDT", df.columns)
        self.assertIsNone(df.index.tz)

        # Columns symbol filtering
        df_filtered = CryptoDailyMatrix().load(feature="close", symbols=["BTCUSDT", "ETHUSDT"])
        self.assertEqual(list(df_filtered.columns), ["BTCUSDT", "ETHUSDT"])

        # Strategy-friendly OHLCV dict format
        data_dict = CryptoDailyMatrix().load_ohlcv(symbols=["BTCUSDT", "ETHUSDT"], limit=5)
        self.assertIn("BTCUSDT", data_dict)
        self.assertEqual(list(data_dict["BTCUSDT"].columns), ["open", "high", "low", "close", "volume"])
        self.assertIsNone(data_dict["BTCUSDT"].index.tz)
        self.assertTrue(data_dict["BTCUSDT"].index.is_monotonic_increasing)

        long_df = CryptoDailyMatrix().load_ohlcv_frame(symbols="BTCUSDT", limit=3)
        self.assertEqual(list(long_df.columns), ["time", "symbol", "open", "high", "low", "close", "volume"])
        self.assertEqual(len(long_df), 3)

    def test_vn_daily_matrix_class(self):
        df = VNDailyMatrix().load(feature="close", symbols=["FPT", "VCB"])
        self.assertFalse(df.empty, "VN close matrix should not be empty")
        self.assertEqual(list(df.columns), ["FPT", "VCB"])
        self.assertIsNone(df.index.tz)

        data_dict = VNDailyMatrix().load_ohlcv(symbols=["FPT", "VCB"], start_date="2016-01-04", limit=5)
        self.assertIn("FPT", data_dict)
        self.assertEqual(list(data_dict["FPT"].columns), ["open", "high", "low", "close", "volume"])
        self.assertTrue(data_dict["FPT"].index.is_monotonic_increasing)

        for df_symbol in data_dict.values():
            self.assertTrue((df_symbol["high"] >= df_symbol[["open", "close", "low"]].max(axis=1)).all())
            self.assertTrue((df_symbol["low"] <= df_symbol[["open", "close", "high"]].min(axis=1)).all())

        malformed = pd.DataFrame({
            "open": [10.0], "high": [9.0], "low": [11.0], "close": [12.0], "volume": [100],
        })
        repaired = VNDailyMatrix()._normalize_ohlcv(malformed)
        self.assertEqual(repaired.loc[0, "high"], 12.0)
        self.assertEqual(repaired.loc[0, "low"], 9.0)

    def test_date_range_and_limit(self):
        # Check limit logic on daily matrix
        df = CryptoDailyMatrix().load(feature="close", limit=3)
        self.assertEqual(len(df), 3)

        # Date slicing
        df_dates = CryptoDailyMatrix().load(
            feature="close",
            start_date="2026-06-02",
            end_date="2026-06-05",
        )
        self.assertTrue((df_dates.index >= pd.to_datetime("2026-06-02")).all())
        self.assertTrue((df_dates.index <= pd.to_datetime("2026-06-05")).all())

    def test_master_router(self):
        # Routing to stock daily
        df1 = load_data("vn_stock_daily", symbols="AAA")
        self.assertFalse(df1.empty)

        # Routing to daily matrix
        df2 = load_data("binance_daily_matrix", feature="close", limit=2)
        self.assertEqual(len(df2), 2)

        df3 = load_data("vn_daily_matrix", feature="close", symbols="FPT", limit=2)
        self.assertEqual(len(df3), 2)


if __name__ == "__main__":
    unittest.main()
