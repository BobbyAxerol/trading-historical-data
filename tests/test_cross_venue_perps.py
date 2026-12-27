"""Unit tests for Hyperliquid, Bybit Perps, and Cross-Exchange Liquidations pipelines."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tools.cross_venue_perps import audit as cv_audit
from tools.cross_venue_perps.bybit_perps import KLINE_1H_SCHEMA, OI_5M_SCHEMA, TICKERS_5M_SCHEMA
from tools.cross_venue_perps.hyperliquid import CANDLE_SCHEMA, FUNDING_SCHEMA, _parse_hl_candles
from tools.cross_venue_perps.liquidations import (
    LIQ_SCHEMA,
    _flush_venue_events,
    parse_binance_force_order,
    parse_bybit_liquidation_msg,
)


class CrossVenuePerpsTests(unittest.TestCase):
    def test_schemas_omit_hive_keys(self):
        for sc, forb in (
            (FUNDING_SCHEMA, ("coin", "year")),
            (CANDLE_SCHEMA, ("coin", "year")),
            (OI_5M_SCHEMA, ("inst", "year")),
            (KLINE_1H_SCHEMA, ("inst", "year")),
            (TICKERS_5M_SCHEMA, ("date",)),
            (LIQ_SCHEMA, ("date",)),
        ):
            for k in forb:
                self.assertNotIn(k, sc.names)

    def test_hl_candle_parser_and_causality(self):
        rows = _parse_hl_candles(
            [
                {"t": 1797724800000, "T": 1797728399999, "o": "46000", "h": "46500", "l": "45900", "c": "46200", "v": "123.4", "n": 99},
                {"t": 1797728400000, "T": 1797731999999, "o": "0", "h": "0", "l": "0", "c": "0", "v": "0", "n": 0},
            ]
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["known_from_ms"], 1797728400000)
        self.assertEqual(rows[0]["trade_count"], 99)

    def test_binance_and_bybit_liquidation_parsers_and_dedup_flush(self):
        ev_b = parse_binance_force_order(
            {"E": 1797750000100, "o": {"s": "BTCUSDT", "S": "SELL", "ap": "46000.5", "l": "0.5", "T": 1797750000050}},
            captured_ts_ms=1797750000200,
        )
        self.assertIsNotNone(ev_b)
        self.assertEqual(ev_b["pos_side"], "long")
        self.assertAlmostEqual(ev_b["notional_usd"], 23000.25)

        ev_y = parse_bybit_liquidation_msg(
            {"topic": "allLiquidation.ETHUSDT", "ts": 1797750001000, "data": [{"T": 1797750000900, "s": "ETHUSDT", "S": "Buy", "v": "2.0", "p": "1550.0"}]},
            captured_ts_ms=1797750001100,
        )
        self.assertEqual(len(ev_y), 1)
        self.assertEqual(ev_y[0]["pos_side"], "short")
        self.assertAlmostEqual(ev_y[0]["notional_usd"], 3100.0)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(_flush_venue_events("binance", [ev_b, ev_b], out_root=root), 1)
            self.assertEqual(_flush_venue_events("bybit", ev_y, out_root=root), 1)
            rep = cv_audit.audit_cross_venue(
                hl_root=root / "hl", bybit_root=root / "by", liq_root=root, meta_root=root / "meta"
            )
            self.assertEqual(rep["status"], "FAIL")  # hl/bybit/okx missing


if __name__ == "__main__":
    unittest.main()
