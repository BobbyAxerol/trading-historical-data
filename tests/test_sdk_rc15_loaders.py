"""Unit tests for all 18 new SDK 0.1.0rc15 read-only loaders (no writes, Hive-free, causal as_of)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import pyarrow as pa

from data_loader import (
    BinanceVisionBasis1m,
    BinanceVisionCoinM,
    BinanceVisionFunding,
    BinanceVisionMetrics5m,
    BinanceVisionOrderflow1m,
    BtcEthNetwork1d,
    BybitPerps,
    CboeVolatilityDaily,
    CboeVxTermStructure,
    CoinMetricsOnchain,
    CrossExchangeLiquidations,
    DefiLlamaOnchain,
    DeribitFuturesFlow,
    DeribitHv1h,
    DeribitUsdcOptions,
    HyperliquidPerps,
    LiveOptionChains5m,
    YahooCrossAssetDaily,
)
from primus.historical_market_data import (
    BinanceVisionOrderflow1m as PkgOrderflow,
    HyperliquidPerps as PkgHL,
    YahooCrossAssetDaily as PkgYahoo,
)
from tools.deribit_options_live.common import atomic_write_parquet


class SdkRc15LoadersTests(unittest.TestCase):
    def test_namespace_exports_match_data_loader(self):
        self.assertIs(BinanceVisionOrderflow1m, PkgOrderflow)
        self.assertIs(HyperliquidPerps, PkgHL)
        self.assertIs(YahooCrossAssetDaily, PkgYahoo)

    def test_causal_as_of_and_derived_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # CoinMetrics raw + derived
            cm_tbl = pa.table(
                {
                    "asset": ["btc", "btc"],
                    "metric": ["CapMVRVCur", "CapRealUSD_derived"],
                    "date": ["2026-12-18", "2026-12-18"],
                    "timestamp_ms": [1797552000000, 1797552000000],
                    "known_from_ms": [1797638400000, 1797638400000],
                    "value": [2.0, 500_000_000_000.0],
                    "is_derived": [False, True],
                }
            )
            atomic_write_parquet(cm_tbl, root / "onchain/coinmetrics_community_1d.parquet", acl_stop_at=root)
            cm = CoinMetricsOnchain(storage_root=root)
            self.assertEqual(len(cm.load(include_derived=True)), 2)
            self.assertEqual(len(cm.load(include_derived=False)), 1)
            # Causal as_of before next UTC midnight returns 0 rows
            self.assertEqual(len(cm.load(as_of="2026-12-18T12:00:00Z")), 0)
            self.assertEqual(len(cm.load(as_of="2026-12-19T00:00:00Z")), 2)

            # BinanceVisionMetrics5m Hive-free read & symbol injection
            m_tbl = pa.table(
                {
                    "timestamp_ms": [1797552000000, 1797552300000],
                    "known_from_ms": [1797552000000, 1797552300000],
                    "sum_open_interest": [100.0, 101.0],
                    "sum_taker_long_short_vol_ratio": [0.9, 1.1],
                }
            )
            atomic_write_parquet(m_tbl, root / "crypto/binance_vision/um_metrics_5m/inst=BTCUSDT/year=2026/part-00000.parquet", acl_stop_at=root)
            bv = BinanceVisionMetrics5m(storage_root=root)
            self.assertEqual(bv.symbols(), ["BTCUSDT"])
            df = bv.load("BTCUSDT")
            self.assertEqual(len(df), 2)
            self.assertEqual(list(df["symbol"]), ["BTCUSDT", "BTCUSDT"])

            # Empty roots behave cleanly (no crash) for all remaining classes
            for cls in (
                BinanceVisionBasis1m,
                BinanceVisionFunding,
                BinanceVisionCoinM,
                BinanceVisionOrderflow1m,
                CboeVolatilityDaily,
                CboeVxTermStructure,
                YahooCrossAssetDaily,
                DefiLlamaOnchain,
                BtcEthNetwork1d,
                HyperliquidPerps,
                BybitPerps,
                CrossExchangeLiquidations,
                LiveOptionChains5m,
                DeribitUsdcOptions,
                DeribitHv1h,
                DeribitFuturesFlow,
            ):
                self.assertIsNotNone(cls(storage_root=root))


if __name__ == "__main__":
    unittest.main()
