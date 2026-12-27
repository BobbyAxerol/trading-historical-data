"""Unit tests for Phase 2 & 3 (Binance Vision metrics/basis/funding/COIN-M/orderflow + Deribit expansion)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tools.binance_vision_hmd import audit as bv_audit
from tools.binance_vision_hmd.basis_1m import BASIS_KLINE_SCHEMA, parse_kline_csv
from tools.binance_vision_hmd.coinm import CM_KLINE_SCHEMA, parse_cm_kline_csv
from tools.binance_vision_hmd.funding import FUNDING_SCHEMA, parse_funding_csv
from tools.binance_vision_hmd.metrics_5m import METRICS_SCHEMA, parse_metrics_csv
from tools.binance_vision_hmd.orderflow_1m import (
    ORDERFLOW_SCHEMA,
    _extract_period_from_key,
    _validate_orderflow_table,
    aggregate_aggtrades_csv,
)
from tools.deribit_options_live.futures_trades_sync import _aggregate_day_trades
from tools.deribit_options_live.usdc_sync import _build_snap5m_from_trades, parse_usdc_option_name


class BinanceVisionAndDeribitTests(unittest.TestCase):
    def test_metrics_dedups_2020_576_row_quirk(self):
        csv_text = (
            "create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,"
            "sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
            "2020-09-01 00:00:00,BTCUSDT,100.0,1000000.0,1.1,1.2,1.3,0.8\n"
            "2020-09-01 00:00:00,BTCUSDT,101.0,1010000.0,1.1,1.2,1.3,0.85\n"
            "2020-09-01 00:05:00,BTCUSDT,102.0,1020000.0,1.2,1.3,1.4,0.9\n"
        )
        rows = parse_metrics_csv(csv_text)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["sum_open_interest"], 101.0)
        self.assertEqual(rows[0]["sum_taker_long_short_vol_ratio"], 0.85)
        self.assertNotIn("inst", METRICS_SCHEMA.names)
        self.assertNotIn("year", METRICS_SCHEMA.names)

    def test_basis_funding_and_cm_kline_parsers(self):
        k_csv = (
            "open_time,open,high,low,close,volume,close_time,qvol,trades,tb,tq,ign\n"
            "1700000040000,100,105,99,102,10,1700000099999,1000,5,6,600,0\n"
        )
        k = parse_kline_csv(k_csv)
        self.assertEqual(len(k), 1)
        self.assertEqual(k[0]["known_from_ms"], 1700000100000)
        self.assertNotIn("inst", BASIS_KLINE_SCHEMA.names)

        f_csv = "calc_time,funding_interval_hours,last_funding_rate\n1700006400000,8,0.0001\n"
        f = parse_funding_csv(f_csv, "BTCUSDT")
        self.assertEqual(f[0]["last_funding_rate"], 0.0001)
        self.assertNotIn("market", FUNDING_SCHEMA.names)

        cm = parse_cm_kline_csv(k_csv)
        self.assertEqual(cm[0]["volume_contracts"], 10.0)
        self.assertEqual(cm[0]["trade_count"], 5)
        self.assertNotIn("inst", CM_KLINE_SCHEMA.names)

    def test_orderflow_1m_polarity_cvd_large_trade_and_spark_detection(self):
        self.assertEqual(_extract_period_from_key("data/futures/um/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-11.zip"), "2026-11")
        self.assertIsNone(_extract_period_from_key("data/futures/um/monthly/aggTrades/BTCUSDT/part-00000-abc.zip"))
        self.assertEqual(_extract_period_from_key("data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-12-18.zip", is_daily=True), "2026-12-18")
        self.assertNotIn("inst", ORDERFLOW_SCHEMA.names)
        self.assertNotIn("year", ORDERFLOW_SCHEMA.names)
        self.assertNotIn("month", ORDERFLOW_SCHEMA.names)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sample.csv"
            # Row 1: is_buyer_maker=false -> BUY (1.0 * 60000 = 60k, large!)
            # Row 2: is_buyer_maker=true  -> SELL (0.5 * 60000 = 30k, not large!)
            p.write_text(
                "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n"
                "1,60000,1.0,1,1,1700000040100,false\n"
                "2,60000,0.5,2,2,1700000050000,true\n",
                encoding="utf-8",
            )
            tbl = aggregate_aggtrades_csv(p, large_threshold_usd=50_000.0)
            _validate_orderflow_table(tbl)
            r = tbl.to_pylist()[0]
            self.assertEqual(r["trade_count"], 2)
            self.assertEqual(r["buy_trade_count"], 1)
            self.assertEqual(r["sell_trade_count"], 1)
            self.assertAlmostEqual(r["buy_qty"], 1.0)
            self.assertAlmostEqual(r["sell_qty"], 0.5)
            self.assertAlmostEqual(r["cvd_qty"], 0.5)
            self.assertAlmostEqual(r["buy_quote"], 60_000.0)
            self.assertAlmostEqual(r["sell_quote"], 30_000.0)
            self.assertAlmostEqual(r["cvd_quote"], 30_000.0)
            self.assertAlmostEqual(r["vwap"], 60_000.0)
            self.assertEqual(r["large_trade_count"], 1)
            self.assertAlmostEqual(r["large_buy_quote"], 60_000.0)
            self.assertAlmostEqual(r["large_sell_quote"], 0.0)

    def test_deribit_usdc_and_futures_trades_helpers(self):
        self.assertEqual(parse_usdc_option_name("SOL_USDC-21NOV24-243-C"), ("SOL", "2024-11-21", 243.0, 1))
        self.assertEqual(parse_usdc_option_name("XRP_USDC-26DEC25-1d5-P"), ("XRP", "2025-12-26", 1.5, -1))
        snaps = _build_snap5m_from_trades(
            [
                {
                    "timestamp_ms": 1700000100000,
                    "instrument_name": "SOL_USDC-21NOV24-243-C",
                    "base_currency": "SOL",
                    "trade_seq": 1,
                    "price": 10.0,
                    "amount": 2.0,
                    "iv": 65.0,
                    "index_price": 240.0,
                    "mark_price": 10.5,
                    "block_trade_id": "BLK1",
                }
            ]
        )
        self.assertEqual(len(snaps), 1)
        self.assertEqual(snaps[0]["block_trade_count"], 1)
        self.assertAlmostEqual(snaps[0]["volume_usdc"], 20.0)

        blocks, flows = _aggregate_day_trades(
            [
                {"timestamp": 1700000040100, "instrument_name": "BTC-PERPETUAL", "trade_seq": 1, "trade_id": "t1", "direction": "buy", "price": 40000.0, "amount": 5000.0, "block_trade_id": "b1"},
                {"timestamp": 1700000040500, "instrument_name": "BTC-PERPETUAL", "trade_seq": 2, "trade_id": "t2", "direction": "sell", "price": 40100.0, "amount": 2000.0},
            ]
        )
        self.assertEqual(len(blocks), 1)
        self.assertEqual(len(flows), 1)
        self.assertAlmostEqual(flows[0]["cvd_usd"], 3000.0)
        self.assertAlmostEqual(flows[0]["block_usd"], 5000.0)

        # Streaming multi-page overlap dedup must match single-batch aggregation exactly (incl. OHLC order).
        from tools.deribit_options_live.futures_trades_sync import DayTradeAccumulator
        p1 = [
            {"timestamp": 1700000040100, "instrument_name": "BTC-PERPETUAL", "trade_seq": 1, "trade_id": "t1", "direction": "buy", "price": 40000.0, "amount": 5000.0, "block_trade_id": "b1"},
            {"timestamp": 1700000040500, "instrument_name": "BTC-PERPETUAL", "trade_seq": 2, "trade_id": "t2", "direction": "sell", "price": 40100.0, "amount": 2000.0},
        ]
        p2 = [
            # Exact overlap on cursor ms + 1 newer trade + 1 older-seq same-ms trade test
            {"timestamp": 1700000040500, "instrument_name": "BTC-PERPETUAL", "trade_seq": 2, "trade_id": "t2", "direction": "sell", "price": 40100.0, "amount": 2000.0},
            {"timestamp": 1700000040500, "instrument_name": "BTC-PERPETUAL", "trade_seq": 3, "trade_id": "t3", "direction": "buy", "price": 40200.0, "amount": 1000.0},
        ]
        acc = DayTradeAccumulator()
        acc.add_page(p1, prune_before_ms=1700000035000)
        acc.add_page(p2, prune_before_ms=1700000040000)
        self.assertEqual(acc.raw_count, 3)
        sb, sf = acc.finalize()
        self.assertEqual(len(sb), 1)
        self.assertEqual(sf[0]["trade_count"], 3)
        self.assertAlmostEqual(sf[0]["open_px"], 40000.0)
        self.assertAlmostEqual(sf[0]["close_px"], 40200.0)
        self.assertAlmostEqual(sf[0]["cvd_usd"], 4000.0)

    def test_bv_audit_fails_on_empty_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            rep = bv_audit.audit_binance_vision(root=Path(tmp))
            self.assertEqual(rep["status"], "FAIL")
            self.assertGreater(rep["violations_count"], 0)


if __name__ == "__main__":
    unittest.main()
