import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.history_snapshot import project_snapshot


def bar(stamp, close="1.5"):
    return [str(stamp), "1", "2", "0.5", close, "1"]


class HistorySnapshotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.source = self.base / "source"
        self.journal = HistoryJournal(self.source, guard=lambda: None)
        self.addCleanup(self.journal.close)
        self.request = HistoryRequest("index", "ETH-USD", 0, 180000)

    def ingest(self, request=None, data=None, **kwargs):
        binding = self.journal.window(request or self.request)
        self.journal.ingest(binding, data or [bar(120000), bar(60000), bar(0)], observed_ms=300000, **kwargs)
        return binding

    def snapshot(self, name="snapshot", **kwargs):
        return project_snapshot(self.source, self.base / name, self.request,
            guard=lambda: None, group_rows=2, **kwargs)

    def read(self, name="snapshot"):
        import pyarrow.parquet as pq
        refs = json.loads((self.base / name / "candidate.json").read_bytes())["parts"]
        return [row for ref in refs for row in pq.read_table(self.base / name / ref["path"]).to_pylist()]

    def test_global_sorted_exact_decimal_and_bounded_groups(self):
        self.ingest()
        result = self.snapshot()
        rows = self.read()
        self.assertEqual([r["event_ts_ms"] for r in rows], [0, 60000, 120000])
        self.assertEqual([str(r["close"]) for r in rows], ["1.500000000000000000"] * 3)
        self.assertEqual([r["rows"] for r in result["parts"]], [2, 1])
        self.assertEqual(result["coverage_status"], "REQUESTED_MINUTES_COMPLETE")
        self.assertFalse(result["consumer_released"])
        self.assertFalse(result["source_history_complete"])

    def test_revision_in_the_middle_does_not_duplicate_or_misorder_rows(self):
        original = self.ingest()
        self.ingest(HistoryRequest("index", "ETH-USD", 0, 240000),
                    [bar(180000), bar(60000, "1.6"), bar(0)])
        result = self.snapshot()
        rows = self.read()
        self.assertEqual([r["event_ts_ms"] for r in rows], [0, 60000, 120000])
        self.assertEqual(str(rows[1]["close"]), "1.600000000000000000")
        self.assertEqual(self.journal.audit(original)["written"], 3)
        self.assertEqual(result["watermark"]["source_revisions"], 1)

    def test_capture_after_frozen_transaction_does_not_change_snapshot(self):
        self.ingest()
        def advance(point):
            self.assertEqual(point, "after_snapshot_transaction")
            self.ingest(HistoryRequest("index", "ETH-USD", 0, 240000),
                        [bar(180000), bar(60000, "1.7"), bar(0)])
        first = self.snapshot(fault=advance)
        self.assertEqual(str(self.read()[1]["close"]), "1.500000000000000000")
        second = self.snapshot("newer")
        self.assertEqual(str(self.read("newer")[1]["close"]), "1.700000000000000000")
        self.assertNotEqual(first["selected_revision_watermark_sha256"], second["selected_revision_watermark_sha256"])
        self.assertEqual(str(self.read()[1]["close"]), "1.500000000000000000")

    def test_missing_minute_is_not_called_complete(self):
        self.ingest(data=[bar(120000), bar(0)])
        result = self.snapshot()
        self.assertEqual(result["coverage_status"], "EXPLICIT_SOURCE_GAPS")
        self.assertEqual(result["max_observed_gap_ms"], 120000)

    def test_same_millisecond_trades_sort_by_numeric_id_not_lexicographic(self):
        request = HistoryRequest("trades", "ETH-USDT", 0, 1000)
        binding = self.journal.window(request)
        self.journal.ingest(binding, [dict(instId="ETH-USDT", ts="10", tradeId=name,
            px="2", sz="1", side="buy") for name in ("100", "9", "90")], observed_ms=2000)
        result = project_snapshot(self.source, self.base / "snapshot", request, guard=lambda: None, group_rows=2)
        self.assertEqual([r["trade_id"] for r in self.read()], ["9", "90", "100"])
        self.assertEqual(result["coverage_status"], "OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF")
        self.assertFalse(result["rate_schedule_inferred"])

    def test_raw_hash_mutation_and_part_mutation_reject(self):
        binding = self.ingest()
        raw = self.source / binding / "page-000000.json"
        original = raw.read_bytes()
        raw.write_bytes(original + b" ")
        with self.assertRaisesRegex(QualificationError, "SOURCE_HASH"):
            self.snapshot("raw-bad")
        raw.write_bytes(original)
        with (self.source / binding / "page-000000.parquet").open("ab") as stream:
            stream.write(b"mutated")
        with self.assertRaisesRegex(QualificationError, "SOURCE_HASH"):
            self.snapshot("part-bad")

    def test_durable_pending_page_rejects_without_recovering_or_get(self):
        self.ingest()
        self.journal.fault = lambda point: (_ for _ in ()).throw(RuntimeError("crash"))
        binding = self.journal.window(HistoryRequest("index", "ETH-USD", 0, 240000))
        with self.assertRaises(RuntimeError):
            self.journal.ingest(binding, [bar(180000)], observed_ms=300000)
        with self.assertRaisesRegex(QualificationError, "PENDING_RECOVERY"):
            self.snapshot()
        self.assertEqual(self.journal.state(binding)["pages"], 0)

    def test_source_and_old_snapshot_cannot_be_overwritten(self):
        self.ingest()
        self.snapshot()
        with self.assertRaisesRegex(QualificationError, "NEW_SNAPSHOT_REQUIRED"):
            self.snapshot()
        inside = self.source / "not-created"
        with self.assertRaisesRegex(QualificationError, "INSIDE_SOURCE"):
            project_snapshot(self.source, inside, self.request, guard=lambda: None)
        self.assertFalse(inside.exists())

    def test_source_part_symlink_and_dangling_current_locator_reject(self):
        binding = self.ingest()
        part = self.source / binding / "page-000000.parquet"
        replacement = self.base / "replacement.parquet"
        part.rename(replacement)
        part.symlink_to(replacement)
        with self.assertRaises(QualificationError):
            self.snapshot("symlink")
        part.unlink()
        replacement.rename(part)
        with self.journal.db:
            self.journal.db.execute("UPDATE current_events SET page=99")
        with self.assertRaisesRegex(QualificationError, "DANGLING_CURRENT_LOCATOR"):
            self.snapshot("dangling")

    def test_read_row_part_output_and_guard_caps_stop_preserve_source(self):
        binding = self.ingest()
        for name, kwargs in (("read-cap", dict(read_cap=1)), ("row-cap", dict(max_rows=1)),
                             ("part-cap", dict(max_parts=1)), ("output-cap", dict(output_cap=1))):
            with self.subTest(name=name), self.assertRaises(QualificationError):
                self.snapshot(name, **kwargs)
        def stop():
            raise RuntimeError("monitor stop")
        with self.assertRaisesRegex(RuntimeError, "monitor stop"):
            project_snapshot(self.source, self.base / "guard-stop", self.request, guard=stop)
        self.assertFalse((self.base / "guard-stop").exists())
        self.assertEqual(self.journal.audit(binding)["written"], 3)


if __name__ == "__main__":
    unittest.main()
