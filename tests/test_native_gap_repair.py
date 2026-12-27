import os
import tempfile
import unittest
from unittest.mock import Mock, patch

import pandas as pd
from collectors.native_gap_repair import patch_metrics, apply_native, request_archive, scan, gap_days, vn_overlap_proof, vn30_proof_reusable
from collectors.binance_futures_metrics_5m import NUMERIC_METRIC_COLUMNS, METRIC_COLUMNS, STORE_PARTS
from collectors.binance_orderbook_snapshot_1h import _date_has_complete_hours
from collectors.common.storage import PartitionedParquetStore


def metrics(times, value=1.0):
    frame = pd.DataFrame({"time": pd.to_datetime(times), "symbol": "BTCUSDT", "market": "usdm_futures", "contract_type": "PERPETUAL", "source": "binance_vision_usdm_metrics", "ingested_at": "2026-10-12"})
    for col in NUMERIC_METRIC_COLUMNS:
        frame[col] = value
    return frame[METRIC_COLUMNS]


class NativeGapTests(unittest.TestCase):
    def test_same_timestamp_coalesce_preserves_existing_valid_values(self):
        old = metrics(["2024-01-01 00:00"], 42)
        old.loc[0, "count_long_short_ratio"] = float("nan")
        new = metrics(["2024-01-01 00:00"], 7)
        out, changed, values = patch_metrics(old, new, NUMERIC_METRIC_COLUMNS)
        self.assertEqual((changed, values), (1, 1))
        self.assertEqual(out.sum_open_interest.iloc[0], 42)
        self.assertEqual(out.count_long_short_ratio.iloc[0], 7)

    def test_no_forward_fill_and_partial_native_oi_is_not_written(self):
        old = metrics(["2024-01-01 00:00"], 42)
        new = metrics(["2024-01-01 00:05"], 7)
        new.loc[0, "sum_open_interest"] = float("nan")
        out, changed, values = patch_metrics(old, new, NUMERIC_METRIC_COLUMNS)
        self.assertEqual(len(out), 1)
        self.assertEqual((changed, values), (0, 0))

    def test_invalid_native_values_fail_closed(self):
        with self.assertRaises(ValueError):
            patch_metrics(metrics(["2024-01-01"]), metrics(["2024-01-01"], -1), NUMERIC_METRIC_COLUMNS)

    def test_locked_atomic_patch_is_idempotent_and_scan_finds_exact_holes(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"DATA_ROOT": td+"/storage", "STATE_ROOT": td+"/state"}):
            store=PartitionedParquetStore(STORE_PARTS)
            store.append(metrics(["2024-01-01 00:00", "2024-01-01 00:10"]), time_col="time", dedupe_cols=["symbol","time"], attrs={"symbol":"BTCUSDT"}, lock_name="fixture")
            before=scan(store, "BTCUSDT",5)
            self.assertEqual(before["missing_buckets"],1)
            self.assertEqual(gap_days(before),{"2024-01-01"})
            native=metrics(["2024-01-01 00:05"])
            self.assertEqual(apply_native(store,"BTCUSDT",native,metrics=True)[0],1)
            self.assertEqual(apply_native(store,"BTCUSDT",native,metrics=True)[0],0)
            self.assertEqual(scan(store,"BTCUSDT",5)["gap_count"],0)

    def test_partial_orderbook_day_must_not_skip_native_archive(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"DATA_ROOT": td+"/storage", "STATE_ROOT": td+"/state"}):
            store=PartitionedParquetStore(["fixture"])
            f=pd.DataFrame({"time":pd.date_range("2024-01-01",periods=23,freq="h"),"symbol":"BTCUSDT"})
            store.append(f,time_col="time",dedupe_cols=["symbol","time"],attrs={"symbol":"BTCUSDT"},lock_name="fixture")
            self.assertFalse(_date_has_complete_hours(store,"BTCUSDT","2024-01-01"))
            store.append(pd.DataFrame({"time":[pd.Timestamp("2024-01-01 23:00")],"symbol":"BTCUSDT"}),time_col="time",dedupe_cols=["symbol","time"],attrs={"symbol":"BTCUSDT"},lock_name="fixture")
            self.assertTrue(_date_has_complete_hours(store,"BTCUSDT","2024-01-01"))

    def test_http_failure_is_not_confirmed_no_data(self):
        session=Mock()
        session.get.return_value.status_code=404
        content, proof=request_archive(session,"fixture.zip")
        self.assertIsNone(content)
        self.assertEqual(proof["http_status"],404)
        session.get.return_value.status_code=403
        session.get.return_value.raise_for_status.side_effect=RuntimeError("denied")
        with self.assertRaises(RuntimeError):request_archive(session,"fixture.zip")

    def test_vn_overlap_rejects_price_scale_change_and_short_overlap(self):
        old=pd.DataFrame({"time":pd.date_range("2024-01-01",periods=5),"open":10.,"high":11.,"low":9.,"close":10.})
        native=old.copy()
        self.assertEqual(vn_overlap_proof(old,native)["status"],"pass")
        native.loc[:,["open","high","low","close"]]*=1000
        self.assertEqual(vn_overlap_proof(old,native)["status"],"blocked")
        self.assertEqual(vn_overlap_proof(old,old.iloc[:2])["status"],"blocked")

    def test_vn_materializer_preserves_native_fills_but_raw_values_win(self):
        from collectors.data_health_maintenance import merge_vn_month
        from tests.test_data_health_maintenance import bars
        raw=bars(["2024-01-02 09:00"],100).assign(source_symbol="VN30F1M")
        repair=bars(["2024-01-02 09:00","2024-01-02 09:01"],200).assign(source_symbol="VN30F1M")
        result=merge_vn_month(raw,pd.DataFrame(),pd.Timestamp("2024-01-02 09:00"),repair)
        self.assertEqual(result.close.tolist(),[100,200])

    def test_dnse_absent_volume_is_not_synthetic_zero(self):
        from collectors.vn_intraday_dnse import _parse_ohlc
        t=int(pd.Timestamp("2026-10-12 09:00",tz="Asia/Ho_Chi_Minh").timestamp())
        frame=_parse_ohlc({"t":[t],"o":[100],"h":[101],"l":[99],"c":[100],"v":[None]},"VN30F1M",asset_type="derivative")
        self.assertTrue(frame.empty)

    def test_vn30_resume_retries_newly_available_dnse_and_unconfirmed_empty(self):
        old={"complete":True,"dnse_status":"credentials_not_in_approved_runtime"}
        self.assertTrue(vn30_proof_reusable(old,dnse_enabled=False))
        self.assertFalse(vn30_proof_reusable(old,dnse_enabled=True))
        self.assertFalse(vn30_proof_reusable({"complete":True,"dnse_status":"empty_response_not_confirmed_absence"},dnse_enabled=True))
        self.assertTrue(vn30_proof_reusable({"complete":True,"dnse_status":"native_rows"},dnse_enabled=True))
        self.assertFalse(vn30_proof_reusable({"complete":False,"dnse_status":"native_rows"},dnse_enabled=True))
