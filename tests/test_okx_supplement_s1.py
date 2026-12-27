import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.client import BudgetExceeded
from collectors.okx.supplement_s1 import S1Wire, run
from collectors.okx.supplement_plan import START, END, supplement_plan


class WireTests(unittest.TestCase):
    def test_durable_reservation_is_visible_before_io_and_actual_sends_are_spaced(self):
        with tempfile.TemporaryDirectory() as folder:
            ticks = [0.0]
            observed = []
            wire = None
            def transport(url, timeout, cap):
                observed.append((ticks[0], wire.summary()))
                return b'{"code":"0","data":[]}', {"http_status": 200}
            def sleep(seconds):
                ticks[0] += seconds
            wire = S1Wire(folder, guard=lambda: None, transport=transport, clock=lambda: ticks[0], sleep=sleep)
            self.addCleanup(wire.db.close)
            for _ in range(2):
                wire.get("unused-test-url", 5, 100)
            self.assertEqual([x[1]["attempts"] for x in observed], [1, 2])
            self.assertGreaterEqual(observed[1][0] - observed[0][0], 1.01)
            self.assertEqual(observed[0][1]["response_charged_bytes"], 101)
            self.assertEqual(wire.summary()["response_charged_bytes"], 44)
            self.assertEqual(len(list((Path(folder)/"responses").glob("*.json"))), 4)

    def test_transport_failure_is_charged_and_caps_cannot_reset(self):
        with tempfile.TemporaryDirectory() as folder:
            def fail(*_):
                raise TimeoutError("test network failure")
            wire = S1Wire(folder, guard=lambda: None, transport=fail)
            self.addCleanup(wire.db.close)
            with self.assertRaises(TimeoutError):
                wire.get("unused", 1, 100)
            self.assertEqual(wire.summary()["response_charged_bytes"], 101)
            wire.limits = dict(wire.limits, attempts=1)
            with self.assertRaises(BudgetExceeded):
                wire.get("unused", 1, 100)
            self.assertEqual(wire.summary()["attempts"], 1)

    def test_oversize_transport_preserves_reservation_and_raw_cap(self):
        with tempfile.TemporaryDirectory() as folder:
            wire = S1Wire(folder, guard=lambda: None, transport=lambda *args: (b"x"*101, {}))
            self.addCleanup(wire.db.close)
            with self.assertRaises(BudgetExceeded):
                wire.get("unused", 1, 100)
            self.assertEqual(wire.summary()["response_charged_bytes"], 101)
            self.assertEqual(wire.summary()["response_actual_bytes"], 0)


class EndToEndTests(unittest.TestCase):
    def test_mocked_whole_packet_retains_gaps_does_not_claim_source_completeness(self):
        class FakeClient:
            def __init__(self, **kwargs):
                self.validator = kwargs["validator"]
            def get(self, path, params):
                self.validator(path, params)
                if path.endswith("candles"):
                    raw = [str(START-60000), "2", "3", "1", "2"]
                    return [raw + (["1", "2", "2", "1"] if path.endswith("/history-candles") else ["1"])]
                return []
        with tempfile.TemporaryDirectory() as folder, patch("collectors.okx.supplement_s1.PublicMetadataClient", FakeClient):
            result = run(folder, guard=lambda: None)
            self.assertEqual(result["errors"], [])
            self.assertEqual(len(result["histories"]), 6)
            for item in result["histories"]:
                self.assertEqual(item["audit"]["rows"], 1)
                self.assertEqual(item["audit"]["missing_minutes"], 43200)
                self.assertEqual(item["audit"]["coverage_status"], "EXPLICIT_SOURCE_GAPS_OR_ACQUISITION_CAP")
            self.assertEqual(len(result["catalog_inventory"]), 37)
            self.assertTrue(all(r["status"] == "SOURCE_EMPTY_UNRESOLVED" for r in result["lifecycle"]))
            self.assertFalse(result["consumer_released"])
            self.assertEqual(result["archive_downloads"], result["raw_deleted"], 0)

    def test_source_failure_stops_and_preserves_raw_checkpoint_no_auto_retry(self):
        class FailedClient:
            def __init__(self, **_):
                pass
            def get(self, *_):
                raise RuntimeError("source test failure")
        with tempfile.TemporaryDirectory() as folder, patch("collectors.okx.supplement_s1.PublicMetadataClient", FailedClient):
            result = run(folder, guard=lambda: None)
            self.assertEqual(result["status"], "STOPPED_RETAINED_NO_AUTO_RETRY")
            self.assertEqual(result["errors"][0]["reason"], "source test failure")
            self.assertTrue((Path(folder)/"history/journal.sqlite").is_file())

    def test_launcher_is_no_build_no_pull_no_source_bind_exact_resources(self):
        from tools import run_okx_supplement_s1_20261112 as launcher
        source = Path(launcher.__file__).read_text()
        self.assertIn('"--pull", "never"', source)
        self.assertIn('"--restart", "no"', source)
        self.assertIn('"--cpus", "1", "--memory", "1g"', source)
        self.assertIn('"--memory-swap", "1g"', source)
        self.assertIn("no second run/reset/retry", source)
        self.assertNotIn("docker build", source)
        self.assertNotIn("pip install", source)
        self.assertEqual(supplement_plan()["successful_request_ceiling"], 1497)


if __name__ == "__main__":
    unittest.main()
