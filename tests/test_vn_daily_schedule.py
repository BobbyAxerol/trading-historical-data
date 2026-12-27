import unittest
from datetime import datetime, timedelta, timezone

from collectors.vn_daily_schedule import begin, due, finish, recover_legacy_failure

NOW = datetime(2026, 11, 21, 10, 0, tzinfo=timezone.utc)  # 17:00 VN


class DailyScheduleTests(unittest.TestCase):
    def test_legacy_error_preserves_attempt_and_old_date(self):
        old = {"last_run_date": "2026-11-21", "symbols_count": 1}
        state = recover_legacy_failure(old, {"status": "error", "updated_at": "2026-11-21T09:34:29+00:00"}, now=NOW)
        self.assertEqual(old, {"last_run_date": "2026-11-21", "symbols_count": 1})
        self.assertEqual(state["cycle_attempts"], 1)
        self.assertTrue(state["legacy_failed_cycle_retained"])
        self.assertTrue(due("16:30", state, now=NOW))
        self.assertEqual(recover_legacy_failure(state, {"status": "error"}, now=NOW), state)

    def test_no_legacy_rewrite_without_same_day_error(self):
        old = {"last_run_date": "2026-11-21"}
        for heartbeat in ({}, {"status": "ok"}, {"status": "error", "updated_at": "2026-11-20T09:00:00+00:00"},
                          {"status": "error", "updated_at": "2026-11-21T09:00:00"}):
            self.assertEqual(recover_legacy_failure(old, heartbeat, now=NOW), old)

    def test_failure_not_a_successful_day_and_backoff(self):
        reserved = begin({"last_run_date": "2026-11-20"}, now=NOW)
        state = finish(reserved, ["FPT"], symbols_count=1, now=NOW)
        self.assertEqual(state["last_run_date"], "2026-11-20")
        self.assertEqual(state["cycle_status"], "error")
        self.assertFalse(due("16:30", state, now=NOW + timedelta(seconds=299)))
        self.assertTrue(due("16:30", state, now=NOW + timedelta(seconds=300)))

    def test_success_prevents_same_day_repeat(self):
        state = finish(begin({}, now=NOW), [], symbols_count=1, now=NOW)
        self.assertEqual(state["cycle_status"], "ok")
        self.assertFalse(due("16:30", state, now=NOW + timedelta(hours=1)))

    def test_at_most_three_cycles_across_restart(self):
        state = {}
        for number in (1, 2, 3):
            state = begin(state, now=NOW)
            self.assertEqual(state["cycle_attempts"], number)
            state = finish(state, ["FPT"], symbols_count=1, now=NOW)
        self.assertFalse(due("16:30", state, now=NOW + timedelta(hours=6)))
        with self.assertRaises(ValueError):
            begin(state, now=NOW)

    def test_crash_consumes_reserved_attempt(self):
        state = begin({}, now=NOW)
        self.assertFalse(due("16:30", state, now=NOW))
        self.assertTrue(due("16:30", state, now=NOW + timedelta(seconds=300)))
        self.assertEqual(begin(state, now=NOW + timedelta(seconds=300))["cycle_attempts"], 2)

    def test_next_day_new_schedule_does_not_reuse_old_retry(self):
        state = begin({}, now=NOW)
        state = finish(state, ["FPT"], symbols_count=1, now=NOW)
        tomorrow = NOW + timedelta(days=1)
        self.assertFalse(due("18:00", state, now=tomorrow))
        self.assertTrue(due("16:30", state, now=tomorrow))
        self.assertEqual(begin(state, now=tomorrow)["cycle_attempts"], 1)

    def test_bad_persisted_counts_fail_closed(self):
        for count in (True, -1, 0, 4, "1"):
            with self.assertRaises(ValueError):
                due("16:30", {"attempt_date": "2026-11-21", "cycle_attempts": count}, now=NOW)

    def test_bad_retry_clock_fails_closed(self):
        for value in (None, float("nan"), float("inf"), True):
            with self.assertRaises(ValueError):
                due("16:30", {"attempt_date": "2026-11-21", "cycle_attempts": 1,
                              "cycle_status": "error", "next_retry_epoch": value}, now=NOW)

    def test_naive_clock_and_unreserved_finish_rejected(self):
        with self.assertRaises(ValueError):
            due("16:30", {}, now=NOW.replace(tzinfo=None))
        with self.assertRaises(ValueError):
            finish({}, [], symbols_count=1, now=NOW)

    def test_unknown_cycle_status_fails_closed(self):
        with self.assertRaises(ValueError):
            due("16:30", {"attempt_date": "2026-11-21", "cycle_attempts": 1,
                          "cycle_status": "unknown"}, now=NOW)


if __name__ == "__main__":
    unittest.main()
