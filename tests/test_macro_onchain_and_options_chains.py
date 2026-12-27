"""Unit tests for Phase 1 macro/cross-asset, on-chain, and OKX/Bybit live option chains."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from tools.macro_onchain_live import audit as macro_audit
from tools.macro_onchain_live.cross_asset import (
    build_vx_term_structure,
    cfe_vx_expiry,
    parse_cboe_index_csv,
    parse_vx_futures_csv,
    parse_yahoo_chart,
)
from tools.macro_onchain_live.onchain import derive_cap_real_usd, select_coinmetrics_free_1d
from tools.options_live_chains import audit as chain_audit
from tools.options_live_chains.chain_5m import (
    BYBIT_CHAIN_SCHEMA,
    OKX_CHAIN_SCHEMA,
    _append_dedup,
    parse_bybit_option_id,
    parse_okx_option_id,
)


class MacroOnchainAndChainsTests(unittest.TestCase):
    def test_cboe_vol_and_vx_term_structure(self):
        vix_csv = "DATE,OPEN,HIGH,LOW,CLOSE\n12/15/2026,15.0,16.0,14.5,15.5\n12/16/2026,16.0,17.0,15.5,16.0\n"
        vvix_csv = "DATE,VVIX\n12/15/2026,90.5\n12/16/2026,0\n"
        vix = parse_cboe_index_csv(vix_csv, "VIX")
        vvix = parse_cboe_index_csv(vvix_csv, "VVIX")
        self.assertEqual(len(vix), 2)
        self.assertEqual(len(vvix), 1)  # zero close dropped
        self.assertIsNone(vvix[0]["open"])
        self.assertGreater(vix[0]["known_from_ms"], vix[0]["timestamp_ms"])

        self.assertEqual(cfe_vx_expiry(2026, 12), date(2026, 12, 16))
        vx1_csv = (
            "Trade Date,Futures,Open,High,Low,Close,Settle,Change,Total Volume,EFP,Open Interest\n"
            "2026-12-01,Z (Dec 2026),16.0,16.5,15.8,16.2,16.0,0.1,100,0,500\n"
        )
        vx2_csv = (
            "Trade Date,Futures,Open,High,Low,Close,Settle,Change,Total Volume,EFP,Open Interest\n"
            "2026-12-01,F (Jan 2027),18.0,18.5,17.8,18.2,19.0,0.2,80,0,400\n"
        )
        raw = parse_vx_futures_csv(vx1_csv, date(2026, 12, 16)) + parse_vx_futures_csv(vx2_csv, date(2027, 1, 20))
        term = build_vx_term_structure(raw, {"2026-12-01": 15.0})
        self.assertEqual(len(term), 1)
        row = term[0]
        self.assertEqual(row["vx1_dte"], 15)
        self.assertEqual(row["vx2_dte"], 50)
        self.assertAlmostEqual(row["vx1_vx2_spread"], 3.0)
        self.assertAlmostEqual(row["contango_pct"], (19.0 / 16.0 - 1.0) * 100.0)
        # 30d lies between 15 and 50: w = (30-15)/(50-15) = 15/35
        self.assertAlmostEqual(row["constant_30d_vx"], 16.0 + (3.0 * 15.0 / 35.0))
        self.assertAlmostEqual(row["vx1_vix_basis"], 1.0)

    def test_yahoo_chart_parser_filters_invalid_and_dedups(self):
        payload = {
            "chart": {
                "result": [
                    {
                        "timestamp": [1797292800, 1797379200, 1797465600],
                        "indicators": {
                            "quote": [
                                {
                                    "open": [100.0, 101.0, None],
                                    "high": [102.0, 103.0, None],
                                    "low": [99.0, 100.0, None],
                                    "close": [101.0, 0.0, 105.0],
                                    "volume": [10, 20, -5],
                                }
                            ],
                            "adjclose": [{"adjclose": [100.5, 0.0, 105.0]}],
                        },
                    }
                ]
            }
        }
        rows = parse_yahoo_chart(payload, ticker="^GSPC", symbol="SPX")
        self.assertEqual(len(rows), 2)
        self.assertIsNone(rows[1]["volume"])
        self.assertGreater(rows[0]["known_from_ms"], rows[0]["timestamp_ms"])

    def test_coinmetrics_free_filter_and_derived_capreal(self):
        catalog = [
            {
                "asset": "btc",
                "metrics": [
                    {"metric": "CapMVRVCur", "frequencies": [{"frequency": "1d", "community": True}]},
                    {"metric": "TxTfrValAdjUSD", "frequencies": [{"frequency": "1d", "community": False}]},
                    {"metric": "PriceUSD", "frequencies": [{"frequency": "1h", "community": True}, {"frequency": "1d", "community": True}]},
                ],
            }
        ]
        free = select_coinmetrics_free_1d(catalog)
        self.assertEqual(free, {"btc": ["CapMVRVCur", "PriceUSD"]})

        ts = 1797292800000
        derived = derive_cap_real_usd(
            [
                {"asset": "btc", "metric": "CapMrktCurUSD", "timestamp_ms": ts, "value": 2_000_000.0},
                {"asset": "btc", "metric": "CapMVRVCur", "timestamp_ms": ts, "value": 2.0},
            ]
        )
        self.assertEqual(len(derived), 1)
        self.assertEqual(derived[0]["metric"], "CapRealUSD_derived")
        self.assertAlmostEqual(derived[0]["value"], 1_000_000.0)
        self.assertTrue(derived[0]["is_derived"])

    def test_okx_bybit_option_parsers_and_hive_free_append(self):
        self.assertEqual(parse_okx_option_id("BTC-USD-270924-200000-C"), ("USD", "2027-09-24", 200000.0, 1))
        self.assertEqual(parse_okx_option_id("ETH-USD-261225-2000-P"), ("USD", "2026-12-25", 2000.0, -1))
        self.assertIsNone(parse_okx_option_id("BAD-ID"))
        self.assertEqual(parse_bybit_option_id("BTC-25DEC26-46000-P-USDT"), ("USDT", "2026-12-25", 46000.0, -1))
        self.assertEqual(parse_bybit_option_id("SOL-21DEC26-70-C-USDC"), ("USDC", "2026-12-21", 70.0, 1))

        self.assertNotIn("underlying", OKX_CHAIN_SCHEMA.names)
        self.assertNotIn("date", OKX_CHAIN_SCHEMA.names)
        self.assertNotIn("base", BYBIT_CHAIN_SCHEMA.names)
        self.assertNotIn("date", BYBIT_CHAIN_SCHEMA.names)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            p_okx = root / "okx_option_chain_5m/underlying=BTC-USD/date=2026-12-19/part-00000.parquet"
            row = {k: None for k in OKX_CHAIN_SCHEMA.names}
            row.update(
                snapshot_ts_ms=1797674400000,
                captured_ts_ms=1797674405000,
                instrument_name="BTC-USD-261225-50000-C",
                expiry_date="2026-12-25",
                strike=50000.0,
                option_type=1,
                quote_currency="USD",
            )
            self.assertEqual(_append_dedup(p_okx, [row], OKX_CHAIN_SCHEMA), 1)
            self.assertEqual(_append_dedup(p_okx, [row], OKX_CHAIN_SCHEMA), 1)  # dedup works

            p_by = root / "bybit_option_chain_5m/base=BTC/date=2026-12-19/part-00000.parquet"
            row2 = {k: None for k in BYBIT_CHAIN_SCHEMA.names}
            row2.update(
                snapshot_ts_ms=1797674400000,
                captured_ts_ms=1797674405000,
                instrument_name="BTC-25DEC26-46000-P-USDT",
                quote_currency="USDT",
                expiry_date="2026-12-25",
                strike=46000.0,
                option_type=-1,
            )
            _append_dedup(p_by, [row2], BYBIT_CHAIN_SCHEMA)
            rep = chain_audit.audit_chains(root=root)
            self.assertEqual(rep["status"], "PASS", rep)

            # Audit fails if missing files in macro_onchain
            mrep = macro_audit.audit_macro_onchain(macro_root=root / "m", onchain_root=root / "o", meta_root=root / "meta")
            self.assertEqual(mrep["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
