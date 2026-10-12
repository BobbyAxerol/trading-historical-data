import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock

import pandas as pd
import data_loader
from collectors.data_health_maintenance import merge_vn_month, validate_ohlcv, audit_matrix, repair_btc_oi, stitch_vn30
from collectors.vn_daily import _effective_end_date


def bars(times, value):
    return pd.DataFrame(dict(time=pd.to_datetime(times), symbol="VN30F1M", open=value, high=value+1, low=value-1, close=value, volume=10, source="fixture", quality_flags="", ingested_at="2026-10-12"))


class MaintenanceTests(unittest.TestCase):
    def test_stitch_raw_wins_and_does_not_fill_historical_gaps(self):
        raw = bars(["2018-01-02 09:00", "2026-08-18 14:45"], 100)
        tail = bars(["2026-08-18 14:44", "2026-08-18 14:45", "2026-08-19 09:00"], 200)
        df = merge_vn_month(raw, tail, pd.Timestamp("2026-08-18 14:45"))
        self.assertEqual(len(df), 3)
        self.assertEqual(df.close.tolist(), [100, 100, 200])
        self.assertFalse(df.duplicated(["symbol", "time"]).any())

    def test_invalid_stitched_numeric_and_ohlc_fail_closed(self):
        f = bars(["2026-08-18 14:45"], 100)
        f.loc[0, "high"] = 90
        with self.assertRaises(ValueError): validate_ohlcv(f)
        f["high"] = f["high"].astype(float)
        f.loc[0, "high"] = float("inf")
        with self.assertRaises(ValueError): validate_ohlcv(f)

    def test_materialized_reader_does_not_double_count_provider_input(self):
        with tempfile.TemporaryDirectory() as td, patch.object(data_loader, "STORAGE_DIR", Path(td)), patch.dict(os.environ, {"HISTORICAL_MARKET_DATA_ROOT": "", "HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST": ""}):
            root = Path(td) / "vn/futures/continuous/1m/symbol=VN30F1M"
            for prefix, value in [("source=vndirect_dchart/version=v1", 200), ("version=v1", 100)]:
                p = root/prefix/"year=2026/month=08/part.parquet"
                p.parent.mkdir(parents=True)
                bars(["2026-08-18 14:45"], value).to_parquet(p, index=False)
            loader = data_loader.VnDerivativesContinuous1m()
            df = loader.load("VN30F1M")
            self.assertEqual(df.close.tolist(), [100])
            for engine in ("duckdb", "pandas"):
                df = loader.load_resampled("VN30F1M", timeframe="5m", engine=engine)
                self.assertEqual(df.volume.tolist(), [10])

    def test_matrix_negative_values_are_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for feature in ("open", "high", "low", "close", "volume"):
                pd.DataFrame({"FPT": [-1]}, index=pd.DatetimeIndex(["2026-10-09"], name="time")).to_parquet(root/f"{feature}.parquet")
            with self.assertRaises(RuntimeError): audit_matrix(root)

    def test_vn_daily_includes_today_only_after_close(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        with patch("collectors.vn_daily.datetime") as clock:
            clock.now.return_value = datetime(2026,10,12,15,30,tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            self.assertEqual(_effective_end_date(), "2026-10-11")
            clock.now.return_value = datetime(2026,10,12,16,30,tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
            self.assertEqual(_effective_end_date(), "2026-10-12")

    def test_stitch_resume_does_not_rewrite_unchanged_partition(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"DATA_ROOT": td+"/storage", "STATE_ROOT": td+"/state"}):
            p = Path(td)/"storage/vn/futures/1m/symbol=VN30F1M/year=2018/month=01/part.parquet"
            p.parent.mkdir(parents=True)
            bars(["2018-01-02 09:00"], 100).to_parquet(p, index=False)
            first = stitch_vn30(Mock(), Mock())
            output = Path(first["output"])/"year=2018/month=01/part.parquet"
            identity = output.stat().st_mtime_ns
            second = stitch_vn30(Mock(), Mock())
            self.assertEqual(first["changed_partitions"], 1)
            self.assertEqual(second["changed_partitions"], 0)
            self.assertEqual(output.stat().st_mtime_ns, identity)

    def test_vn_audit_releases_memory_per_symbol_not_per_tiny_page(self):
        import collectors.vn_daily as daily
        frames = [bars([f"{year}-01-02"], 100).assign(symbol="FPT", source="vnstock_vci") for year in (2018,2019,2020)]
        store = Mock()
        store.files.return_value = [Path(f"{year}.parquet") for year in (2018,2019,2020)]
        with patch.object(daily, "Manifest"), patch.object(daily, "read_partition_file", side_effect=frames), patch.object(daily, "release_unused_memory") as cleanup:
            result = daily._audit_symbol_files(store, "FPT")
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["rows"], 3)
        cleanup.assert_called_once()

    def test_oi_repair_uses_exact_native_rows_and_preserves_unavailable(self):
        import collectors.binance_futures_metrics_5m as metrics
        from collectors.common.storage import PartitionedParquetStore
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"DATA_ROOT": td+"/storage", "STATE_ROOT": td+"/state"}):
            store = PartitionedParquetStore(metrics.STORE_PARTS)
            frame = pd.DataFrame({"time": pd.to_datetime(["2020-10-01 00:00", "2020-10-01 00:05"]), "symbol": "BTCUSDT", "market": "usdm_futures", "contract_type": "PERPETUAL", "source": "binance_futures_data_rest", "ingested_at": "2026-10-12"})
            for column in metrics.NUMERIC_METRIC_COLUMNS:
                frame[column] = 1.0
            frame["sum_open_interest"] = float("nan")
            # A legacy-null fixture must bypass the new writer's OI guard.
            store.append(frame[metrics.METRIC_COLUMNS],time_col="time",dedupe_cols=["symbol","time"],attrs={"symbol":"BTCUSDT"},lock_name="fixture")
            archive = frame.iloc[:1].copy()
            archive["sum_open_interest"] = 42.0
            archive["source"] = "binance_vision_usdm_metrics"
            with patch.object(metrics, "_download_vision_key", return_value=("fixture", archive)), patch.object(metrics, "audit_symbol", return_value={"status": "pass_with_documented_source_gaps"}), patch.object(metrics, "fetch_rest_metrics_tail") as rest:
                result = repair_btc_oi(Mock(), Mock())
            self.assertEqual(result["status"], "requires_repair")
            self.assertEqual(result["rows_repaired"], 1)
            persisted = pd.read_parquet(store.files({"symbol": "BTCUSDT"})[0])
            self.assertEqual(len(persisted), 2)
            self.assertEqual(persisted.iloc[0].sum_open_interest, 42.0)
            self.assertTrue(pd.isna(persisted.iloc[1].sum_open_interest))
            rest.assert_not_called()
