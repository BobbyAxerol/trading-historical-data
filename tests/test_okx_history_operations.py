"""Finite source fixtures; no scheduler, real HTTP or live runtime state."""
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.history_operations import CycleLimits, capture_cycle, incremental_window, archive_tail, gap_windows


class OperationsPlanningTests(unittest.TestCase):
    def test_closed_minute_overlap_and_bounded_catchup(self):
        request = incremental_window('bars', 'ETH-USDT', complete_through_ms=600000,
            now_ms=1200000, retention_start_ms=0, max_span_ms=600000)
        self.assertEqual((request.start_ms, request.end_ms), (300000, 900000))
        self.assertEqual(request.bar, '1m')

    def test_no_future_window_and_no_trade_rest_backfill(self):
        self.assertIsNone(incremental_window('index', 'ETH-USD', complete_through_ms=0,
                                            now_ms=60000, retention_start_ms=0))
        with self.assertRaises(QualificationError):
            incremental_window('trades', 'ETH-USDT', complete_through_ms=0,
                               now_ms=1200000, retention_start_ms=0)

    def test_archive_tail_only_closed_utc8_days_and_overlap(self):
        # 2026-11-01T00:00Z. The UTC+8 Nov1 file is still open.
        result = archive_tail(1793491200000-86400000, 1793491200000, module='1')
        self.assertEqual([str(x) for x in result], ['2026-10-30', '2026-10-31'])

    def test_policy_rejects_unbounded_and_bool(self):
        for policy in (CycleLimits(True, 1, 100), CycleLimits(1, 0, 100)):
            with self.assertRaises(QualificationError):
                policy.validate()

    def test_gap_proposals_bounded_without_forward_fill(self):
        from collectors.okx.core_history import HistoryRequest
        request = HistoryRequest('index', 'ETH-USD', 0, 300000)
        windows = gap_windows(request, iter([0, 180000, 240000]), max_span_ms=60000)
        self.assertEqual([(w.start_ms, w.end_ms) for w in windows], [(60000, 120000), (120000, 180000)])
        with self.assertRaisesRegex(QualificationError, 'CAP'):
            gap_windows(request, [], max_windows=1, max_span_ms=60000)
        with self.assertRaisesRegex(QualificationError, 'ORDER_OR_GRID'):
            gap_windows(request, [60000, 60000])


class OperationsJournalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.journal = HistoryJournal(Path(self.tmp.name)/'journal', guard=lambda: None)
        self.addCleanup(self.journal.close)
        self.request = incremental_window('index', 'ETH-USD', complete_through_ms=0,
            now_ms=300000, retention_start_ms=0)
        self.limits = CycleLimits(2, 4*1024**2, 900000)
        self.messages = []

    def run_cycle(self, fetch, **kw):
        options = dict(cycle_id='approved-cycle-1', limits=self.limits, guard=lambda: None,
                       now_ms=lambda: 400000, emit=self.messages.append)
        options.update(kw)
        return capture_cycle(self.journal, self.request, fetch=fetch, **options)

    def rows(self, stamps=(120000, 60000, 0), close='1.5'):
        return [[str(t), '1', '2', '0.5', close, '1'] for t in stamps]

    def test_complete_overlap_revisions_and_no_second_get_after_completion(self):
        result = self.run_cycle(lambda params: self.rows())
        self.assertEqual(result['status'], 'COMPLETE_FINITE_WINDOW')
        self.assertEqual(result['complete_through_ms'], 180000)
        again = self.run_cycle(lambda params: self.fail('must not GET completed cycle'))
        self.assertEqual(again['attempts'], 1)
        revised = self.run_cycle(lambda params: self.rows(close='1.6'), cycle_id='approved-cycle-2')
        self.assertEqual(revised['revisions'], 3)
        self.assertTrue(any(x.get('alert_code') == 'SOURCE_REVISION_RECORDED' for x in self.messages))

    def test_empty_response_and_missing_minute_never_advance_watermark(self):
        result = self.run_cycle(lambda params: [])
        self.assertEqual(result['status'], 'SOURCE_EMPTY_UNRESOLVED')
        self.assertIsNone(result['complete_through_ms'])
        gap = self.run_cycle(lambda params: self.rows((120000, 0)), cycle_id='gap-cycle')
        self.assertEqual(gap['status'], 'GAPS_BLOCK_WATERMARK')
        self.assertEqual(gap['missing_buckets'], 1)

    def test_pending_recovery_precedes_network(self):
        def crash(point):
            if point == 'after_raw_fsync':
                raise RuntimeError('fixture crash')
        self.journal.fault = crash
        with self.assertRaises(RuntimeError):
            self.run_cycle(lambda params: self.rows())
        self.journal.fault = lambda point: None
        result = self.run_cycle(lambda params: self.fail('must recover without GET'))
        self.assertEqual((result['attempts'], result['status']), (1, 'COMPLETE_FINITE_WINDOW'))

    def test_network_failure_charged_once_sanitized_and_deferred(self):
        def fail(params):
            raise TimeoutError('https://secret.example/token=PRIVATE')
        result = self.run_cycle(fail)
        self.assertEqual(result['attempts'], 1)
        self.assertEqual(result['reserved_response_bytes'], 2*1024**2)
        self.assertEqual(result['status'], 'RETRY_DEFERRED_NO_AUTOMATIC_RETRY')
        self.assertNotIn('PRIVATE', str(self.messages))
        self.assertEqual(self.run_cycle(lambda p: self.fail('backoff must refuse'))['attempts'], 1)

    def test_policy_drift_and_deadline_refused_no_budget_reset(self):
        self.run_cycle(lambda params: self.rows())
        with self.assertRaisesRegex(QualificationError, 'POLICY_CHANGED'):
            self.run_cycle(lambda p: [], limits=CycleLimits(3, 6*1024**2, 900000))
        with self.assertRaisesRegex(QualificationError, 'DEADLINE'):
            self.run_cycle(lambda p: [], cycle_id='expired', now_ms=lambda: 900001)

    def test_page_cap_does_not_become_history_complete(self):
        result = self.run_cycle(lambda params: self.rows((120000,)), limits=CycleLimits(1, 2*1024**2, 900000))
        self.assertEqual(result['status'], 'FINITE_BUDGET_STOP_NOT_COMPLETE')
        self.assertIsNone(result['complete_through_ms'])
