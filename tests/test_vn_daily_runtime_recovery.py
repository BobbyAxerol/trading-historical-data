import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from collectors import vn_daily, vn_daily_schedule as cycle


class RuntimeRecoveryTests(unittest.TestCase):
    def run_main(self, errors):
        schedule = MagicMock()
        schedule.read.return_value = {}
        heartbeat = MagicMock()
        heartbeat.state.read.return_value = {}
        with patch.object(vn_daily, "load_environment"), \
             patch.object(vn_daily, "setup_logging"), \
             patch.object(vn_daily, "load_yaml", return_value={"symbols": ["FPT", "VCB"]}), \
             patch.object(vn_daily, "JsonState", return_value=schedule), \
             patch.object(vn_daily, "Heartbeat", return_value=heartbeat), \
             patch.object(vn_daily, "Manifest"), \
             patch.object(vn_daily, "run_symbol", side_effect=errors), \
             patch("sys.argv", ["vn_daily.py", "--mode", "once", "--skip-derived"]):
            vn_daily.main()
        return schedule, heartbeat

    def test_later_symbol_success_cannot_hide_earlier_error(self):
        schedule, heartbeat = self.run_main([ConnectionError("bad JSON"), None])
        final = schedule.write.call_args.args[0]
        self.assertEqual(final["cycle_status"], "error")
        self.assertNotIn("last_run_date", final)
        self.assertEqual(heartbeat.beat.call_args.kwargs["status"], "error")
        self.assertEqual(heartbeat.beat.call_args_list[-2].kwargs["status"], "error")

    def test_success_is_committed_after_all_symbols(self):
        schedule, heartbeat = self.run_main([None, None])
        self.assertEqual(schedule.write.call_args_list[0].args[0]["cycle_status"], "running")
        self.assertEqual(schedule.write.call_args.args[0]["cycle_status"], "ok")
        self.assertTrue(heartbeat.beat.call_args.kwargs["cycle_complete"])

    def frame(self):
        return pd.DataFrame({"time": pd.to_datetime(["2026-11-20"]), "symbol": ["FPT"],
            "open": [90.], "high": [92.], "low": [89.], "close": [91.], "volume": [100.],
            "source": ["vnstock_vci"], "ingested_at": ["2026-11-21T10:00:00+00:00"]})

    def test_valid_native_frame_is_unchanged(self):
        frame = self.frame()
        original = frame.copy(deep=True)
        cycle.validate_frame(frame, "FPT", "2026-11-13", "2026-11-20")
        pd.testing.assert_frame_equal(frame, original)

    def test_bad_frames_rejected(self):
        for column, value in (("close", float("nan")), ("volume", -1.), ("high", 1.),
                              ("low", 100.), ("symbol", "VCB"), ("source", "invented"),
                              ("time", pd.Timestamp("2026-11-22"))):
            frame = self.frame()
            frame.loc[0, column] = value
            with self.subTest(column=column), self.assertRaises(ValueError):
                cycle.validate_frame(frame, "FPT", "2026-11-13", "2026-11-20")
        for frame in (self.frame().iloc[:0], pd.concat([self.frame(), self.frame()])):
            with self.assertRaises(ValueError):
                cycle.validate_frame(frame, "FPT", "2026-11-13", "2026-11-20")


if __name__ == "__main__":
    unittest.main()
