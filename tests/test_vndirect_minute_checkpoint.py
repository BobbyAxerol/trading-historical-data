import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import requests

from collectors.vn_derivatives.minute_checkpoint import MinuteCheckpoint
from collectors.providers.vndirect_dchart_derivatives import VndirectDChartProvider
from tests.test_vndirect_dchart_phase1 import FakeResponse


class TestMinuteCheckpoint(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.env = patch.dict(os.environ, {"STATE_ROOT": self.tmp.name})
        self.env.start()
        self.state = MinuteCheckpoint("vn_derivatives/vndirect_dchart_1m.json")
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.env.stop)

    def payload(self, count=300):
        return {"windows": {f"w{i:05}": {"status": "completed", "updated_at": f"{i:05}", "rows_written": i}
                            for i in range(count)}, "latest_time": "2026-11-06 14:45:00", "provider": "vndirect_dchart"}

    def test_legacy_compaction_preserves_exact_original_and_cursor(self):
        payload = self.payload()
        original = json.dumps(payload, indent=2).encode()
        self.state.path.write_bytes(original)
        result = self.state.compact_existing()
        backup = self.state.path.parent / result["original_archive"]
        self.assertEqual(backup.read_bytes(), original)
        self.assertEqual(result["original_sha256"], hashlib.sha256(original).hexdigest())
        active = self.state.read()
        self.assertEqual(active["latest_time"], payload["latest_time"])
        self.assertEqual(active["provider"], payload["provider"])
        self.assertEqual(len(active["windows"]), 256)
        self.assertEqual(active["archived_window_count"], 44)
        self.assertEqual(self.state.compact_existing()["status"], "already_bounded")

    def test_overflow_is_archived_before_atomic_checkpoint_and_in_memory_cache_is_bounded(self):
        payload = self.payload()
        all_windows = dict(payload["windows"])
        self.state.write(payload)
        archives = list((self.state.path.parent / "vndirect_dchart_1m_archives").glob("windows-*.json"))
        self.assertEqual(len(archives), 1)
        archived = json.loads(archives[0].read_text())["windows"]
        self.assertEqual(archived | payload["windows"], all_windows)
        self.assertEqual(len(payload["windows"]), 256)
        self.assertEqual(self.state.read(), payload)

    def test_archive_failure_leaves_original_checkpoint_untouched(self):
        self.state.write(self.payload(5))
        before = self.state.path.read_bytes()
        with patch.object(self.state, "_archive", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.state.write(self.payload())
        self.assertEqual(self.state.path.read_bytes(), before)

    def test_corrupt_checkpoint_fails_closed_without_reset(self):
        self.state.path.write_text("not-json")
        with self.assertRaises(ValueError):
            self.state.read()
        self.assertEqual(self.state.path.read_text(), "not-json")

    def test_oversized_active_checkpoint_requires_offline_migration(self):
        self.state.path.write_text(" " * 100)
        with patch.object(self.state, "MAX_ACTIVE_BYTES", 50):
            with self.assertRaisesRegex(RuntimeError, "offline compaction"):
                self.state.read()


class TestBoundedDChartResponse(unittest.TestCase):
    def fetch(self, response, cap=64):
        provider = VndirectDChartProvider()
        provider.MAX_RESPONSE_BYTES = cap
        provider.session.get = Mock(return_value=response)
        result = provider.fetch(start=pd.Timestamp("2026-11-06"), end=pd.Timestamp("2026-11-07"), resolution="1m")
        self.assertTrue(response.closed)
        self.assertTrue(provider.session.get.call_args.kwargs["stream"])
        return result

    def test_reject_large_content_length_without_reading(self):
        response = FakeResponse(200, {"s": "no_data"})
        response.headers["Content-Length"] = "1000"
        response.iter_content = Mock(side_effect=AssertionError("must not read"))
        self.assertEqual(self.fetch(response).status, "schema_error")

    def test_chunked_or_decompressed_body_cannot_exceed_limit(self):
        response = FakeResponse(200, {})
        response.iter_content = Mock(return_value=iter([b" " * 40, b" " * 40]))
        result = self.fetch(response)
        self.assertEqual(result.status, "schema_error")
        self.assertIn("byte limit", result.error)

    def test_network_error_while_streaming_is_not_no_data(self):
        response = FakeResponse(200, {})
        response.iter_content = Mock(side_effect=requests.Timeout("interrupted"))
        self.assertEqual(self.fetch(response).status, "network_error")

    def test_invalid_root_or_array_shape_is_schema_error(self):
        for payload in ([], {"s": "ok", "t": 1, "o": [], "h": [], "l": [], "c": [], "v": []}):
            with self.subTest(payload=payload):
                self.assertEqual(self.fetch(FakeResponse(200, payload), cap=1024).status, "schema_error")

    def test_row_limit_is_applied_before_dataframe_allocation(self):
        response = FakeResponse(200, {"s": "ok", **{key: [1, 2] for key in ("t", "o", "h", "l", "c", "v")}})
        with patch.object(VndirectDChartProvider, "MAX_ROWS", 1):
            self.assertEqual(self.fetch(response, cap=1024).status, "schema_error")

    def test_explicit_no_data_and_rate_limit_still_distinct(self):
        self.assertEqual(self.fetch(FakeResponse(200, {"s": "no_data"})).status, "no_data")
        self.assertEqual(self.fetch(FakeResponse(429)).status, "rate_limited")


if __name__ == "__main__":
    unittest.main()
