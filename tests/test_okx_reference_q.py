import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import BudgetExceeded, SourceError
from collectors.okx.core_history import HistoryRequest, collect
from collectors.okx.history_storage import materialize
from collectors.okx.reference_q import (LIMITS, WireLedger, audit_index, millis,
                                       plan, validate_scope)


class Client:
    def __init__(self, pages):
        self.pages = iter(pages)

    def get(self, *_):
        return next(self.pages)


class QTests(unittest.TestCase):
    def test_exact_priority_preroll_and_592_pages_leave_retry_headroom(self):
        specs = plan(millis('2026-11-11T17:00:00Z'))
        self.assertEqual(sum(s[2] for s in specs), 592)
        self.assertEqual([(r.end_ms-r.start_ms)//60000 for _, r, _ in specs[:2]], [43201, 10081])
        self.assertTrue(all(r.identity.startswith('ETH') or r.identity == 'USDT' for _, r, _ in specs))

    def test_q_rejects_book_btc_daily_and_metadata(self):
        for path, params in [('/api/v5/market/books', {'instId': 'ETH-USDT'}),
            ('/api/v5/market/history-index-candles', {'instId': 'BTC-USD', 'bar': '1m', 'limit': '100', 'after': '1'}),
            ('/api/v5/market/history-index-candles', {'instId': 'ETH-USD', 'bar': '1Dutc', 'limit': '100', 'after': '1'}),
            ('/api/v5/public/instruments', {'instType': 'SPOT', 'instId': 'ETH-USDT'})]:
            with self.assertRaises(QualificationError):
                validate_scope(path, params)

    def test_request_cursor_timestamp_then_tradeid(self):
        request = HistoryRequest('trades', 'ETH-USDT', 1, 60000)
        self.assertEqual(request.params()['type'], '2')
        self.assertEqual(request.params(91)['type'], '1')
        self.assertEqual(request.params(91)['after'], '91')

    def test_wire_reservation_precedes_io_and_success_charges_exact_bytes(self):
        with tempfile.TemporaryDirectory() as folder:
            now = [100.]
            def transport(_, timeout, maximum):
                doc = json.loads((Path(folder)/'network-ledger.json').read_text())
                self.assertEqual(doc['attempts'], len(doc['events']))
                self.assertEqual(doc['response_charged_bytes'], maximum+1+3*(doc['attempts']-1))
                return b'123', {'http_status': 200}
            def sleep(seconds):
                now[0] += seconds
            wire = WireLedger(folder, lambda: None, transport, lambda: now[0], sleep)
            wire.get('url', 2, 100)
            self.assertEqual((wire.attempts, wire.charged, wire.actual), (1, 3, 3))
            wire.get('url', 2, 100)
            self.assertGreaterEqual(wire.events[1]['sent_at_monotonic']-
                                    wire.events[0]['sent_at_monotonic'], 1.009999)
            self.assertEqual((wire.attempts, wire.charged, wire.actual), (2, 6, 6))

    def test_variable_guard_cost_waits_instead_of_aborting_checkpoint(self):
        with tempfile.TemporaryDirectory() as folder:
            now, sent = [100.], []
            def sleep(seconds):
                now[0] += seconds
            def transport(*_):
                sent.append(now[0]); return b'x', {}
            wire = WireLedger(folder, lambda: None, transport, lambda: now[0], sleep)
            wire.get('url', 2, 100)
            now[0] += .998  # The old double-timestamp check incorrectly stopped.
            wire.get('url', 2, 100)
            self.assertGreaterEqual(sent[1]-sent[0], 1.009999)
            self.assertEqual(wire.attempts, 2)

    def test_failed_transport_keeps_reservation_and_request_debit(self):
        with tempfile.TemporaryDirectory() as folder:
            def fail(*_):
                raise SourceError('NETWORK_TIMEOUT_OR_TRANSPORT')
            wire = WireLedger(folder, lambda: None, fail, lambda: 100)
            with self.assertRaises(SourceError):
                wire.get('url', 2, 100)
            self.assertEqual((wire.attempts, wire.charged, wire.actual), (1, 101, 0))
            self.assertEqual(wire.events[0]['status'], 'FAILED_RESERVATION_RETAINED')

    def test_hard_request_and_aggregate_byte_caps_no_new_io(self):
        with tempfile.TemporaryDirectory() as folder:
            wire = WireLedger(folder, lambda: None, lambda *_: self.fail('network after cap'))
            wire.attempts = LIMITS['attempts']
            with self.assertRaises(BudgetExceeded):
                wire.get('url', 2, 100)
            wire.attempts = 0; wire.charged = LIMITS['response_bytes']
            with self.assertRaises(BudgetExceeded):
                wire.get('url', 2, 100)

    def fixture(self, root, stamps):
        request = HistoryRequest('index', 'ETH-USD', 60000, 180000)
        rows = [[str(s), '100', '101', '99', '100.125', '1'] for s in stamps]
        source, numeric = root/'source', root/'numeric'
        collect(Client([rows]), request, source, observed_clock=lambda: 200000,
                guard=lambda: None, max_pages=1)
        result = materialize(source, numeric, guard=lambda: None)
        return source, result, request

    def test_full_exact_numeric_reference_and_causal_preroll(self):
        with tempfile.TemporaryDirectory() as folder:
            source, numeric, request = self.fixture(Path(folder), [120000, 60000])
            report = audit_index(source, numeric, request)
            self.assertEqual(report['status'], 'REFERENCE_CANDIDATE_PASS_NOT_RELEASED')
            self.assertEqual(report['numeric_query'], (2, 2, 60000, 120000, 0))
            self.assertEqual(report['selection']['status'], 'ACTUAL_REFERENCE_CAUSAL_INTERVALS_PASS')
            self.assertFalse(report['consumer_released'])
            self.assertFalse(report['held_replay_coverage_proven'])

    def test_missing_bar_not_marked_full_or_eof(self):
        with tempfile.TemporaryDirectory() as folder:
            source, numeric, request = self.fixture(Path(folder), [120000])
            report = audit_index(source, numeric, request)
            self.assertEqual(report['status'], 'REFERENCE_INCOMPLETE')
            self.assertEqual(report['missing_minutes'], 1)
            self.assertEqual(report['acquisition_status'], 'PAGE_BUDGET_REACHED')

    def test_empty_source_is_unresolved_not_complete(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); request = HistoryRequest('index', 'ETH-USD', 60000, 180000)
            collect(Client([[]]), request, root/'source', observed_clock=lambda: 200000,
                    guard=lambda: None, max_pages=1)
            numeric = materialize(root/'source', root/'numeric', guard=lambda: None)
            report = audit_index(root/'source', numeric, request)
            self.assertEqual(report['status'], 'REFERENCE_INCOMPLETE')
            self.assertEqual(report['acquisition_status'], 'SOURCE_EMPTY_UNRESOLVED')

    def test_source_mutation_cannot_receive_reference_pass(self):
        with tempfile.TemporaryDirectory() as folder:
            source, numeric, request = self.fixture(Path(folder), [120000, 60000])
            page = source/'page-000000.json'; page.write_bytes(page.read_bytes()+b' ')
            with self.assertRaises(QualificationError):
                audit_index(source, numeric, request)

    def test_missing_numeric_proof_never_gets_source_only_pass(self):
        with tempfile.TemporaryDirectory() as folder:
            source, numeric, request = self.fixture(Path(folder), [120000, 60000])
            numeric['parts'] = []
            with self.assertRaises(QualificationError):
                audit_index(source, numeric, request)


if __name__ == '__main__':
    unittest.main()
