import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal, MAX_PAGE_BYTES


def borrow(stamp, rate="0.050000000000000000001", currency="ETH"):
    return dict(ccy=currency, ts=str(stamp), rate=rate, lendingRate="0.04")


class HistoryJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def journal(self, **kwargs):
        journal = HistoryJournal(self.root, guard=lambda: None, **kwargs)
        self.addCleanup(journal.close)
        return journal

    def test_parquet_precedes_durable_cursor_and_audit(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        result = journal.ingest(binding, [borrow(90), borrow(50)], observed_ms=200)
        self.assertEqual(result["cursor"], "50")
        self.assertEqual(journal.next_params(binding)["after"], "50")
        result = journal.ingest(binding, [borrow(40), borrow(10)], observed_ms=200)
        self.assertEqual(result["status"], "REQUEST_BOUNDARY_REACHED")
        self.assertIsNone(journal.next_params(binding))
        audit = journal.audit(binding)
        self.assertEqual((audit["pages"], audit["written"]), (2, 4))
        self.assertFalse(audit["history_complete"])
        self.assertEqual(audit["raw_deleted"], 0)

    def test_each_precommit_crash_reuses_raw_and_exact_parquet_without_get(self):
        for point in ("after_raw_fsync", "after_part_fsync", "before_cursor_commit"):
            with self.subTest(point=point), tempfile.TemporaryDirectory() as folder:
                def fail(where):
                    if where == point:
                        raise RuntimeError("injected crash")
                with HistoryJournal(folder, guard=lambda: None, fault=fail) as journal:
                    binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
                    with self.assertRaisesRegex(RuntimeError, "injected"):
                        journal.ingest(binding, [borrow(10)], observed_ms=200)
                    self.assertEqual(journal.state(binding)["pages"], 0)
                    with self.assertRaisesRegex(QualificationError, "PENDING_RECOVERY"):
                        journal.next_params(binding)
                part = Path(folder) / binding / "page-000000.parquet"
                original_inode = part.stat().st_ino if part.exists() else None
                with HistoryJournal(folder, guard=lambda: None) as resumed:
                    result = resumed.recover(binding)
                    self.assertEqual(result["written"], 1)
                    self.assertEqual(resumed.audit(binding)["pages"], 1)
                if original_inode is not None:
                    self.assertEqual(part.stat().st_ino, original_inode)

    def test_crash_after_commit_never_commits_same_response_again(self):
        def fail(where):
            if where == "after_cursor_commit":
                raise RuntimeError("injected")
        journal = self.journal(fault=fail)
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        with self.assertRaises(RuntimeError):
            journal.ingest(binding, [borrow(10)], observed_ms=200)
        self.assertEqual(journal.audit(binding)["written"], 1)
        self.assertIsNone(journal.next_params(binding))

    def test_same_overlap_values_dedupe_but_revision_is_preserved(self):
        journal = self.journal()
        first = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        journal.ingest(first, [borrow(90), borrow(10)], observed_ms=200)
        second = journal.window(HistoryRequest("borrow", "ETH", 10, 110))
        result = journal.ingest(second, [borrow(100), borrow(90), borrow(10, "0.06")], observed_ms=300)
        self.assertEqual((result["written"], result["unchanged"], result["revisions"]), (2, 1, 1))
        self.assertEqual(journal.db.execute("SELECT count(*) FROM current_events").fetchone()[0], 3)
        self.assertEqual(journal.db.execute("SELECT count(*) FROM revisions").fetchone()[0], 1)
        # Original accepted input remains readable, never rewritten by overlap.
        self.assertEqual(journal.audit(first)["written"], 2)
        self.assertEqual(journal.audit(second)["written"], 2)

    def test_series_scope_separates_currency_and_bar_resolution(self):
        journal = self.journal()
        eth = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        usd = journal.window(HistoryRequest("borrow", "USDT", 10, 100))
        journal.ingest(eth, [borrow(10)], observed_ms=200)
        journal.ingest(usd, [borrow(10, currency="USDT")], observed_ms=200)
        for bar in ("1m", "1Dutc"):
            binding = journal.window(HistoryRequest("index", "ETH-USD", 0, 86400000, bar=bar))
            result = journal.ingest(binding, [["0", "1", "2", "0.5", "1.5", "1"]], observed_ms=86400001)
            self.assertEqual(result["written"], 1)
        self.assertEqual(journal.db.execute("SELECT count(*) FROM current_events").fetchone()[0], 4)

    def test_same_capture_id_resumes_but_new_id_reconciles_without_reset(self):
        journal = self.journal()
        request = HistoryRequest("borrow", "ETH", 10, 100)
        first = journal.window(request, capture_id="approved-cycle-1")
        journal.ingest(first, [borrow(90), borrow(10)], observed_ms=200)
        self.assertEqual(journal.window(request, capture_id="approved-cycle-1"), first)
        self.assertIsNone(journal.next_params(first))
        second = journal.window(request, capture_id="approved-cycle-2")
        self.assertNotEqual(first, second)
        result = journal.ingest(second, [borrow(90), borrow(10, "0.06")], observed_ms=300)
        self.assertEqual((result["written"], result["unchanged"], result["revisions"]), (1, 1, 1))
        self.assertEqual(journal.audit(first)["written"], 2)
        self.assertEqual(journal.state(first)["status"], "REQUEST_BOUNDARY_REACHED")
        self.assertEqual(journal.db.execute("SELECT count(*) FROM current_events").fetchone()[0], 2)

    def test_bad_capture_scope_rejects_and_legacy_binding_is_unchanged(self):
        import hashlib
        from collectors.okx.history_ingest import encoded
        journal = self.journal()
        request = HistoryRequest("borrow", "ETH", 10, 100)
        for name in ("", "../escape", "a"*81, 12):
            with self.assertRaisesRegex(QualificationError, "INVALID_CAPTURE_SCOPE"):
                journal.window(request, capture_id=name)
        self.assertEqual(journal.window(request), hashlib.sha256(encoded(request.__dict__)).hexdigest())

    def test_empty_is_retained_unresolved_not_complete(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        result = journal.ingest(binding, [], observed_ms=200)
        self.assertEqual(result["status"], "SOURCE_EMPTY_UNRESOLVED")
        self.assertEqual(journal.audit(binding)["written"], 0)
        self.assertTrue((self.root / binding / "page-000000.json").exists())

    def test_same_millisecond_trades_use_exclusive_id_not_timestamp_cursor(self):
        def trade(ident):
            return dict(instId="ETH-USDT", ts="50", tradeId=str(ident), px="10", sz="1", side="buy")
        journal = self.journal()
        binding = journal.window(HistoryRequest("trades", "ETH-USDT", 10, 100))
        journal.ingest(binding, [trade(900), trade(800)], observed_ms=200)
        self.assertEqual(journal.next_params(binding)["type"], "1")
        self.assertEqual(journal.next_params(binding)["after"], "800")
        journal.ingest(binding, [trade(700), trade(600)], observed_ms=200)
        self.assertEqual(journal.audit(binding)["written"], 4)
        with self.assertRaisesRegex(QualificationError, "TRADE_ID_BOUNDARY"):
            journal.ingest(binding, [trade(700), trade(500)], observed_ms=200)

    def test_legacy_equality_unchanged_and_opt_in_strict_equality_continues(self):
        def trade(ident,stamp):
            return dict(instId='ETH-USDT',ts=str(stamp),tradeId=str(ident),px='10',sz='1',side='buy')
        for strict in (False,True):
            with self.subTest(strict=strict),tempfile.TemporaryDirectory() as folder:
                with HistoryJournal(folder,guard=lambda:None,strict_trade_boundary=strict) as journal:
                    binding=journal.window(HistoryRequest('trades','ETH-USDT',10,100))
                    first=journal.ingest(binding,[trade(3,10)],observed_ms=200)
                    self.assertEqual(first['status'],'PAGE_COMMITTED_NOT_COMPLETE' if strict else 'REQUEST_BOUNDARY_REACHED')
                    if strict:
                        self.assertEqual(journal.next_params(binding)['after'],'3')
                        last=journal.ingest(binding,[trade(2,10),trade(1,9)],observed_ms=200)
                        self.assertEqual(last['status'],'REQUEST_BOUNDARY_REACHED')
                        self.assertEqual(journal.audit(binding)['written'],2)
                    else:self.assertIsNone(journal.next_params(binding))

    def test_newer_trade_seed_rejects_instead_of_reporting_zero_history(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("trades", "ETH-USDT", 10, 100))
        with self.assertRaisesRegex(QualificationError, "TIMESTAMP_SEED"):
            journal.ingest(binding, [dict(instId="ETH-USDT", ts="101", tradeId="1", px="10", sz="1", side="buy")], observed_ms=200)
        self.assertEqual(journal.state(binding)["pages"], 0)

    def test_exact_precision_rejects_before_cursor_but_preserves_raw(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        with self.assertRaisesRegex(QualificationError, "precision"):
            journal.ingest(binding, [borrow(10, "0.0000000000000000000000001")], observed_ms=200)
        self.assertEqual(journal.state(binding)["pages"], 0)
        self.assertTrue(journal.pending_path(binding).is_file())

    def test_guard_failure_does_not_advance_cursor(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        def fail():
            raise RuntimeError("monitor blocked")
        journal.guard = fail
        with self.assertRaisesRegex(RuntimeError, "monitor blocked"):
            journal.ingest(binding, [borrow(10)], observed_ms=200)
        self.assertEqual(journal.state(binding)["pages"], 0)

    def test_corruption_and_unsafe_orphan_are_not_overwritten(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        journal.pending_path(binding).write_text("wrong")
        with self.assertRaisesRegex(QualificationError, "IMMUTABLE_PAGE_CONFLICT"):
            journal.ingest(binding, [borrow(10)], observed_ms=200)
        self.assertEqual(journal.state(binding)["pages"], 0)

    def test_pending_response_tamper_is_not_adopted(self):
        def fail(where):
            if where == "after_raw_fsync":
                raise RuntimeError("injected")
        journal = self.journal(fault=fail)
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        with self.assertRaises(RuntimeError):
            journal.ingest(binding, [borrow(10)], observed_ms=200)
        path = journal.pending_path(binding)
        doc = json.loads(path.read_bytes())
        doc["data"][0]["rate"] = "0.06"
        path.write_text(json.dumps(doc))
        with self.assertRaisesRegex(QualificationError, "RAW_HASH_AUTHORITY"):
            journal.recover(binding)

    def test_second_writer_cannot_enter_same_private_journal(self):
        self.journal()
        with self.assertRaises(BlockingIOError):
            HistoryJournal(self.root, guard=lambda: None)

    def test_full_audit_checks_all_part_hashes_not_only_footer(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        journal.ingest(binding, [borrow(10)], observed_ms=200)
        part = self.root / binding / "page-000000.parquet"
        with part.open("ab") as handle:
            handle.write(b"mutation")
        with self.assertRaisesRegex(QualificationError, "PARQUET_MUTATION"):
            journal.audit(binding)

    def test_page_caps_and_source_identity_before_checkpoint(self):
        journal = self.journal()
        binding = journal.window(HistoryRequest("borrow", "ETH", 10, 100))
        for data in ([borrow(10)] * 401, [borrow(10, "1" * MAX_PAGE_BYTES)]):
            with self.assertRaises(QualificationError):
                journal.ingest(binding, data, observed_ms=200)
        with self.assertRaises(QualificationError):
            journal.ingest(binding, [borrow(10, currency="BTC")], observed_ms=200)
        self.assertEqual(journal.state(binding)["pages"], 0)


if __name__ == "__main__":
    unittest.main()
