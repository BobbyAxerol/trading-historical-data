"""Unit tests for OKX Extended History pipelines & 0.1.0rc16 read-only loaders."""

from __future__ import annotations

import io
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from data_loader import (
    OkxBorrowRatesFull1h,
    OkxDeliveryFutures1m,
    OkxRubikMetricsHistory,
)
from primus.historical_market_data import (
    OkxBorrowRatesFull1h as PkgBorrow,
    OkxDeliveryFutures1m as PkgDeliv,
    OkxRubikMetricsHistory as PkgRubik,
)
from tools.okx_extended_history.audit import audit_okx_extended
from tools.okx_extended_history.borrow_rates import BORROW_1H_SCHEMA, parse_lending_rows
from tools.okx_extended_history.common import DAY_MS, MIN_MS, overlap_merge_parquet
from tools.okx_extended_history.delivery_1m import (
    DELIVERY_1M_SCHEMA,
    parse_delivery_expiry_ms,
    parse_futureschain_zip,
    validate_delivery_row,
)
from tools.okx_extended_history.rubik_metrics import RUBIK_SCHEMA, merge_rubik_records


def _ms(y: int, m: int, d: int, hh: int = 0, mm: int = 0) -> int:
    return int(datetime(y, m, d, hh, mm, tzinfo=timezone.utc).timestamp() * 1000)


class OkxExtendedHistoryTests(unittest.TestCase):
    def test_namespace_exports(self):
        self.assertIs(OkxDeliveryFutures1m, PkgDeliv)
        self.assertIs(OkxRubikMetricsHistory, PkgRubik)
        self.assertIs(OkxBorrowRatesFull1h, PkgBorrow)

    def test_schemas_omit_hive_keys(self):
        for k in ("margin_regime", "inst_family", "year"):
            self.assertNotIn(k, DELIVERY_1M_SCHEMA.names)
        for k in ("period", "inst", "year"):
            self.assertNotIn(k, RUBIK_SCHEMA.names)
        for k in ("ccy", "year"):
            self.assertNotIn(k, BORROW_1H_SCHEMA.names)

    def test_delivery_rejects_recycled_slot_and_post_expiry(self):
        # 2021-10 bar bearing 2025-11-14 slot ID => DTE > 460d => recycled_slot
        row, err = validate_delivery_row(
            inst_name="BTC-USDT-251114",
            open_time_ms=_ms(2021, 10, 1, 0, 0),
            o=44800.0, h=44850.0, lo=44780.0, c=44801.0,
            vol_contracts=100.0, vol_ccy=None, vol_quote=None, confirm=1,
            expected_family="BTC-USDT", ct_type="linear", settle_ccy="USDT",
        )
        self.assertIsNone(row)
        self.assertEqual(err, "recycled_slot")

        # Post-expiry bar at 08:00Z on expiry day => rejected
        _, _, exp_ms = parse_delivery_expiry_ms("BTC-USDT-250328")
        row2, err2 = validate_delivery_row(
            inst_name="BTC-USDT-250328",
            open_time_ms=exp_ms,
            o=85000.0, h=85010.0, lo=84990.0, c=85005.0,
            vol_contracts=10.0, vol_ccy=0.1, vol_quote=8500.0, confirm=1,
            expected_family="BTC-USDT", ct_type="linear", settle_ccy="USDT",
        )
        self.assertIsNone(row2)
        self.assertEqual(err2, "post_expiry")

        # Valid USD_UM bar for SOL-USD_UM-260925
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(
                "SOL-USD_UM.csv",
                "instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm\n"
                f"SOL-USD_UM-260925,180.0,181.0,179.5,180.5,12,1.2,216.6,{_ms(2026, 8, 1, 0, 0)},1\n"
                f"BTC-USDT-251114,44800,44850,44780,44801,10,None,None,{_ms(2021, 10, 1, 0, 0)},1\n",
            )
        rows, stats = parse_futureschain_zip(buf.getvalue(), expected_family="SOL-USD_UM", ct_type="linear", settle_ccy="USD")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["known_from_ms"], _ms(2026, 8, 1, 0, 0) + MIN_MS)
        self.assertEqual(stats.get("wrong_family"), 1)

    def test_rubik_taker_vol_order_and_outer_join(self):
        t1 = _ms(2023, 2, 1, 0, 0)
        t2 = _ms(2024, 3, 1, 0, 0)
        merged = merge_rubik_records(
            {
                "taker_vol": [[t1, "200.0", "300.0"], [t2, "100.0", "50.0"]],  # [ts, sellVol, buyVol]
                "oi_hist": [[t2, "1000", "10", "850000"]],
                "top_acc": [[t2, "1.25"]],
            },
            period="1D",
        )
        self.assertEqual(len(merged), 2)
        self.assertAlmostEqual(merged[0]["taker_sell_vol"], 200.0)
        self.assertAlmostEqual(merged[0]["taker_buy_vol"], 300.0)
        self.assertAlmostEqual(merged[0]["taker_buy_sell_ratio"], 1.5)
        self.assertIsNone(merged[0]["oi_usd"])
        self.assertEqual(merged[0]["known_from_ms"], t1 + DAY_MS)
        self.assertAlmostEqual(merged[1]["taker_buy_sell_ratio"], 0.5)
        self.assertAlmostEqual(merged[1]["oi_usd"], 850000.0)

    def test_end_to_end_loaders_and_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ext = root / "crypto/okx_extended"
            # Delivery 1m (USDT + COIN separation)
            d_row, err = validate_delivery_row(
                inst_name="BTC-USDT-250328", open_time_ms=_ms(2025, 3, 1, 0, 0),
                o=85000.0, h=85100.0, lo=84900.0, c=85050.0,
                vol_contracts=5.0, vol_ccy=0.05, vol_quote=4252.5, confirm=1,
                expected_family="BTC-USDT", ct_type="linear", settle_ccy="USDT",
            )
            self.assertIsNone(err)
            d_fp = ext / "delivery_1m/margin_regime=USDT/inst_family=BTC-USDT/year=2025/part-00000.parquet"
            overlap_merge_parquet(
                d_fp, [d_row, d_row], DELIVERY_1M_SCHEMA,
                ts_col="open_time_ms", key_fn=lambda r: (r["instrument_name"], r["open_time_ms"]),
                sort_cols=[("open_time_ms", "ascending"), ("instrument_name", "ascending")],
                acl_stop_at=root,
            )
            # Rubik
            r_rows = merge_rubik_records({"taker_vol": [[_ms(2025, 3, 1), "10", "20"]]}, period="1D")
            r_fp = ext / "rubik_metrics/period=1D/inst=BTC-USDT-SWAP/year=2025/part-00000.parquet"
            overlap_merge_parquet(
                r_fp, r_rows, RUBIK_SCHEMA,
                ts_col="timestamp_ms", key_fn=lambda r: int(r["timestamp_ms"]),
                sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=root,
            )
            # Borrow
            b_rows = parse_lending_rows([{"ts": str(_ms(2025, 3, 1, 0, 0)), "rate": "0.032", "lendingRate": "0.021", "amt": ""}])
            b_fp = ext / "borrow_rates_1h/ccy=USDT/year=2025/part-00000.parquet"
            overlap_merge_parquet(
                b_fp, b_rows, BORROW_1H_SCHEMA,
                ts_col="timestamp_ms", key_fn=lambda r: int(r["timestamp_ms"]),
                sort_cols=[("timestamp_ms", "ascending")], acl_stop_at=root,
            )

            dlv = OkxDeliveryFutures1m(storage_root=root)
            self.assertEqual(dlv.families(), [("USDT", "BTC-USDT")])
            self.assertEqual(len(dlv.load("BTC-USDT", as_of="2025-03-01T00:00:30Z")), 0)
            self.assertEqual(len(dlv.load("BTC-USDT", as_of="2025-03-01T00:01:00Z")), 1)

            rb = OkxRubikMetricsHistory(storage_root=root)
            self.assertEqual(rb.symbols("1D"), ["BTC-USDT-SWAP"])
            self.assertEqual(len(rb.load("BTC-USDT-SWAP", period="1D", as_of="2025-03-01T12:00:00Z")), 0)
            self.assertEqual(len(rb.load("BTC-USDT-SWAP", period="1D", as_of="2025-03-02T00:00:00Z")), 1)

            br = OkxBorrowRatesFull1h(storage_root=root)
            self.assertEqual(br.currencies(), ["USDT"])
            self.assertEqual(len(br.load("USDT")), 1)

            rep = audit_okx_extended(
                delivery_root=ext / "delivery_1m",
                rubik_root=ext / "rubik_metrics",
                borrow_root=ext / "borrow_rates_1h",
                meta_root=ext / "_metadata",
                check_economic_basis=False,
            )
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["violations_count"], 0)


if __name__ == "__main__":
    unittest.main()
