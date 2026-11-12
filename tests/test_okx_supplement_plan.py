import datetime as dt
import unittest

from collectors.okx.catalog import QualificationError, bucket_zone, validate_catalog_request
from collectors.okx.supplement_plan import (
    START, END, DAY, MINUTE, archive_buckets, catalogs, incremental_window,
    supplement_plan, validate_supplement_request,
)
from collectors.okx.core_history import HistoryRequest, PATHS


class SupplementPlanTests(unittest.TestCase):
    def test_complete_thirty_day_scope_preroll_and_global_request_headroom(self):
        plan = supplement_plan()
        self.assertEqual(END - START, 30 * DAY)
        self.assertEqual(len(plan["histories"]), 6)
        self.assertEqual({s["request"]["kind"] for s in plan["histories"]}, {"mark", "bars"})
        for item in plan["histories"]:
            self.assertEqual(item["request"]["start_ms"], START - MINUTE)
            self.assertEqual(item["request"]["end_ms"], END)
            self.assertEqual(item["expected_closed_minutes"], 43201)
            validate_supplement_request(PATHS[item["request"]["kind"]], HistoryRequest(**item["request"]).params())
        self.assertLess(plan["successful_request_ceiling"], plan["proposed_limits"]["attempts"])
        self.assertFalse(plan["prior_budgets_reset"])
        self.assertFalse(plan["publish"])

    def test_utc8_nonbook_files_cover_both_utc_boundary_days(self):
        days = archive_buckets(START, END, module="1")
        self.assertEqual(len(days), 31)
        self.assertEqual(str(days[0]), "2026-10-05")
        self.assertEqual(str(days[-1]), "2026-11-04")
        zone = bucket_zone("1")
        first = int(dt.datetime.combine(days[0], dt.time(), zone).timestamp()) * 1000
        last = int(dt.datetime.combine(days[-1] + dt.timedelta(days=1), dt.time(), zone).timestamp()) * 1000
        self.assertLessEqual(first, START)
        self.assertGreaterEqual(last, END)
        self.assertEqual(len(archive_buckets(START, END, module="4")), 30)

    def test_catalogs_use_valid_monthly_funding_and_daily_any_borrow(self):
        inventory = catalogs()
        self.assertEqual(len(inventory), 37)
        for item in inventory:
            validate_catalog_request(item["params"])
            validate_supplement_request(item["path"], item["params"])
            self.assertFalse(item["download_allowed"])
            self.assertNotIn(item["params"]["module"], {"4", "5", "6"})
        funding = [i for i in inventory if i["params"]["module"] == "3"]
        self.assertEqual(len(funding), 1)
        self.assertEqual(funding[0]["params"]["dateAggrType"], "monthly")
        self.assertTrue(all(i["params"]["instIdList"] == "ANY" for i in inventory if i["params"]["module"] == "11"))

    def test_current_index_and_full_window_rates_are_reused_not_redownloaded(self):
        plan = supplement_plan()
        self.assertEqual({r["kind"] for r in plan["reuse_after_exact_audit"]}, {"index", "borrow", "funding"})
        self.assertNotIn("trades", {h["request"]["kind"] for h in plan["histories"]})
        self.assertIn("ARCHIVE_MODULE1", plan["trades"])

    def test_lifecycle_is_paged_by_actual_expiry_ts_without_backdating_factors(self):
        for item in supplement_plan()["lifecycle"]:
            self.assertFalse(item["historical_factor_backdating"])
            validate_supplement_request(item["path"], item["params"])
            validate_supplement_request(item["path"], dict(item["params"], after=str(END - DAY)))
            with self.assertRaises(QualificationError):
                validate_supplement_request(item["path"], dict(item["params"], after=str(END + 1)))

    def test_extra_symbol_history_before_2025_private_or_book_routes_reject(self):
        first = supplement_plan()["histories"][0]
        params = HistoryRequest(**first["request"]).params()
        for path, changes in ((PATHS["mark"], {"instId": "BTC-USDT-SWAP"}),
                              (PATHS["mark"], {"after": str(START - DAY)}),
                              ("/api/v5/trade/order", {}),
                              ("/api/v5/market/books", {})):
            with self.assertRaises(QualificationError):
                validate_supplement_request(path, dict(params, **changes))

    def test_incremental_window_lag_overlap_catchup_bound_and_no_future_bars(self):
        result = incremental_window(previous_complete_end_ms=100 * MINUTE,
            now_ms=180 * MINUTE + 12345, lag_ms=2 * MINUTE, overlap_ms=5 * MINUTE, max_window_ms=60 * MINUTE)
        self.assertEqual((result["start_ms"], result["end_ms"]), (95 * MINUTE, 155 * MINUTE))
        self.assertEqual(result["remaining_new_ms"], 23 * MINUTE)
        self.assertTrue(result["complete_frontier_may_advance_only_after_coverage"])

    def test_no_new_closed_bar_or_invalid_overlap_cannot_advance_frontier(self):
        base = dict(previous_complete_end_ms=10 * MINUTE, now_ms=10 * MINUTE + 1,
                    lag_ms=0, overlap_ms=5 * MINUTE, max_window_ms=60 * MINUTE)
        self.assertEqual(incremental_window(**base)["status"], "NO_CLOSED_NEW_WINDOW")
        for changes in ({"max_window_ms": 5 * MINUTE}, {"previous_complete_end_ms": 1},
                        {"now_ms": 9 * MINUTE}, {"lag_ms": -1}, {"overlap_ms": True}):
            with self.assertRaises(QualificationError):
                incremental_window(**dict(base, **changes))


if __name__ == "__main__":
    unittest.main()
