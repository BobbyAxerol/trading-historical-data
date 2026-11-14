"""Tiny offline fixtures; injected HTTP/JSON codec, never actual capture."""
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from urllib.parse import parse_qs, urlsplit

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_full_capture import FullCaptureTransport, run_capture
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_source_recovery import settled_failure_witness
from tests.test_okx_venue_full_capture import (AUTH, FACTORIES, STAMP, Clock,
    Opener, Response, candle, envelope, instrument, plan)

DELIVERY = Instrument('ETH-USD-261106', 'FUTURES', 'ETH', 'USD', 1793923200000)
SETTLED = encoded(dict(code='50047', data=[],
    msg='ETH-USD-261106 has already settled. Please use ETH-USD-261113.'))


class SourceRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='hmd-v06-source-recovery-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.clock = Clock()

    def transport(self, opener):
        value = FullCaptureTransport(self.root/'transport', lambda: None,
            authority_sha256=AUTH, opener=opener, clock=self.clock,
            sleep=self.clock.sleep, wallclock=lambda: (STAMP+100*MINUTE)/1000)
        self.addCleanup(value.close)
        return value

    def execute(self, frozen, transport, *, enabled=True, **kwargs):
        return run_capture(self.root/'capture', frozen, transport=transport,
            guard=lambda: None, journal_factories=FACTORIES,
            recover_settled_sources=enabled, **kwargs)

    def frozen(self, instruments=None):
        return plan(instruments or [DELIVERY, instrument('ETH')], end=STAMP+MINUTE)

    def ledger(self):
        return self.root/'capture/source-unavailable-v1.json'

    def journal_state(self, request):
        binding = hashlib.sha256(encoded(asdict(request))).hexdigest()
        path = self.root/'capture/minute/journal.sqlite'
        with sqlite3.connect(f'file:{path}?mode=ro&immutable=1', uri=True) as db:
            db.row_factory = sqlite3.Row
            return dict(db.execute('SELECT * FROM windows WHERE binding=?', (binding,)).fetchone())

    def state_for_delivery(self, frozen):
        task = next(task for task in frozen['minute']['tasks'] if task['symbol'] == DELIVERY.inst_id)
        return self.journal_state(MinuteRequest(**task['request']))

    def committed_files(self):
        return {str(path.relative_to(self.root)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in (self.root/'capture').rglob('page-*')}

    def test_new50047_isolated_without_retry_redirect_or_cursor_advance(self):
        frozen = self.frozen()
        opener = Opener(Response(SETTLED), Response(envelope([candle()])))
        transport = self.transport(opener)
        result = self.execute(frozen, transport)
        self.assertEqual(len(opener.calls), 2)
        ids = [parse_qs(urlsplit(call[0].full_url).query)['instId'][0] for call in opener.calls]
        self.assertEqual(ids, [DELIVERY.inst_id, 'ETH-USDT-SWAP'])
        self.assertNotIn('ETH-USD-261113', ids)
        self.assertEqual((result['rows_written_this_start'], result['tasks_boundary_reached']), (1, 1))
        self.assertEqual(result['tasks_empty_unresolved'], 0)
        self.assertEqual(result['source_recovery']['source_unavailable_symbols'], [DELIVERY.inst_id])
        state = self.state_for_delivery(frozen)
        self.assertEqual((state['pages'], state['cursor'], state['status']), (0, None, 'IN_PROGRESS'))
        self.assertEqual(transport.state['attempts'], 2)
        self.assertFalse(result['source_history_complete'])
        self.assertFalse(result['consumer_released'])

    def test_terminal_retained_error_resumes_without_refetch_or_completed_page_change(self):
        frozen = self.frozen([instrument('BTC'), DELIVERY, instrument('ETH')])
        opener = Opener(Response(envelope([candle()])), Response(SETTLED), Response(envelope([candle()])))
        transport = self.transport(opener)
        with self.assertRaisesRegex(QualificationError, 'RETRIES_EXHAUSTED'):
            self.execute(frozen, transport, enabled=False)
        retained = self.committed_files()
        failed_state = self.state_for_delivery(frozen)
        budget = transport.state
        transport.close()
        resumed_opener = Opener(opener.responses.pop(0))
        transport = self.transport(resumed_opener)
        result = self.execute(frozen, transport)
        self.assertEqual(len(resumed_opener.calls), 1)
        self.assertEqual(result['rows_written_this_start'], 1)
        self.assertEqual(result['tasks_boundary_reached'], 2)
        self.assertEqual(self.state_for_delivery(frozen), failed_state)
        current = self.committed_files()
        self.assertTrue(all(current[path] == digest for path, digest in retained.items()))
        self.assertEqual(transport.state['attempts'], budget['attempts']+1)
        self.assertGreater(transport.state['response_bytes'], budget['response_bytes'])
        self.assertGreater(transport.resources()['output_bytes'], 0)

    def test_reopening_sidecar_reuses_disposition_and_all_old_data(self):
        frozen = self.frozen()
        transport = self.transport(Opener(Response(SETTLED), Response(envelope([candle()]))))
        self.execute(frozen, transport)
        first_ledger = self.ledger().read_bytes()
        first_files, budget = self.committed_files(), transport.state
        transport.close()
        opener = Opener()
        transport = self.transport(opener)
        result = self.execute(frozen, transport)
        self.assertFalse(opener.calls)
        self.assertEqual(self.ledger().read_bytes(), first_ledger)
        self.assertEqual(self.committed_files(), first_files)
        self.assertEqual(transport.state, budget)
        self.assertEqual(result['rows_written_this_start'], 0)

    def test_no_opt_in_keeps_legacy_failure_and_never_creates_disposition(self):
        transport = self.transport(Opener(Response(SETTLED)))
        with self.assertRaisesRegex(QualificationError, 'RETRIES_EXHAUSTED'):
            self.execute(self.frozen(), transport, enabled=False)
        self.assertFalse(self.ledger().exists())

    def test_option_must_be_explicit_boolean(self):
        transport = self.transport(Opener())
        with self.assertRaisesRegex(QualificationError, 'EXPLICIT_SOURCE_RECOVERY'):
            self.execute(self.frozen(), transport, enabled='approved')

    def test_every_future_window_of_unavailable_exact_id_is_retained_not_queried(self):
        frozen = plan([DELIVERY, instrument('ETH')], start=STAMP+26*86400000,
            end=STAMP+28*86400000)
        opener = Opener(Response(SETTLED), Response(), Response())
        result = self.execute(frozen, self.transport(opener))
        self.assertEqual(len(opener.calls), 3)
        self.assertEqual(result['tasks_source_unavailable_this_start'], 2)
        self.assertEqual(result['tasks_empty_unresolved'], 2)  # other ID only
        self.assertEqual(result['source_recovery']['source_unavailable_records'], 1)

    def test_mutated_retained_body_refuses_resume_before_any_get(self):
        frozen = self.frozen()
        transport = self.transport(Opener(Response(SETTLED), Response()))
        self.execute(frozen, transport)
        body = self.root/'transport/responses/000001.body.json'
        body.write_bytes(SETTLED.replace(b'261113', b'261120'))
        calls = len(transport.opener.calls)
        with self.assertRaises(QualificationError):
            self.execute(frozen, transport)
        self.assertEqual(len(transport.opener.calls), calls)

    def test_ledger_plan_or_witness_change_blocks_without_replacement_fetch(self):
        frozen = self.frozen()
        transport = self.transport(Opener(Response(SETTLED), Response()))
        self.execute(frozen, transport)
        original = self.ledger().read_bytes()
        for field in ('plan_sha256', 'authority_sha256'):
            document = json.loads(original); document[field] = 'f'*64
            self.ledger().write_bytes(encoded(document))
            with self.subTest(field=field), self.assertRaisesRegex(QualificationError, 'IMMUTABLE_LEDGER'):
                self.execute(frozen, transport)
        document = json.loads(original)
        document['records'][DELIVERY.inst_id]['cursor_not_advanced'] = '1'
        self.ledger().write_bytes(encoded(document))
        with self.assertRaisesRegex(QualificationError, 'WITNESS_CHANGED'):
            self.execute(frozen, transport)

    def test_unsettled_unknown_reservation_stays_charged_and_blocks(self):
        from urllib.error import URLError
        transport = self.transport(Opener(URLError('offline fixture')))
        with self.assertRaises(QualificationError):
            self.execute(self.frozen(), transport)
        budget = transport.state
        self.assertGreater(budget['reserved_bytes'], 0)
        with self.assertRaisesRegex(QualificationError, 'ACCOUNTING_MUST_BE_SETTLED'):
            self.execute(self.frozen(), transport)
        self.assertEqual(transport.state, budget)
        self.assertEqual(len(transport.opener.calls), 1)

    def test_other_business_error_or_exhausted_5xx_does_not_allow_continuation(self):
        for responses in ([Response(encoded(dict(code='51001', data=[])))],
                [Response(b'upstream', status=503) for _ in range(3)]):
            with tempfile.TemporaryDirectory(prefix='hmd-v06-other-error-') as folder:
                prior = self.root; self.root = Path(folder)
                try:
                    transport = self.transport(Opener(*responses))
                    with self.assertRaises(QualificationError):
                        self.execute(self.frozen(), transport)
                    self.assertFalse(self.ledger().exists())
                    self.assertEqual(transport.state['attempts'], len(responses))
                    transport.close()
                finally:
                    self.root = prior

    def test_50047_for_swap_or_spot_is_not_the_dated_contract_exception(self):
        for inst in (instrument('ETH'), Instrument('ETH-USDT', 'SPOT', 'ETH', 'USDT')):
            with tempfile.TemporaryDirectory(prefix='hmd-v06-wrong-product-') as folder:
                prior = self.root; self.root = Path(folder)
                try:
                    transport = self.transport(Opener(Response(SETTLED)))
                    with self.assertRaises(QualificationError):
                        self.execute(self.frozen([inst]), transport)
                    self.assertFalse(self.ledger().exists())
                    transport.close()
                finally:
                    self.root = prior

    def test_schema_failure_after_isolation_remains_fatal_with_pending_raw(self):
        broken = candle(); broken[6] = 'not-a-number'
        transport = self.transport(Opener(Response(SETTLED), Response(envelope([broken]))))
        with self.assertRaises(QualificationError):
            self.execute(self.frozen(), transport)
        self.assertTrue(self.ledger().exists())
        self.assertIsNotNone(transport.delivery)
        self.assertEqual(len(list((self.root/'capture/minute').rglob('page-*.json'))), 1)

    def test_pure_witness_checks_source_body_cursor_page_and_identity(self):
        frozen = self.frozen()
        transport = self.transport(Opener(Response(SETTLED)))
        with self.assertRaises(QualificationError):
            self.execute(frozen, transport, enabled=False)
        task = next(task for task in frozen['minute']['tasks'] if task['symbol'] == DELIVERY.inst_id)
        request = MinuteRequest(**task['request'])
        receipt = json.loads((self.root/'transport/responses/000001.json').read_bytes())
        state = self.journal_state(request)
        kwargs = dict(receipt_raw=encoded(receipt), body_raw=SETTLED, budget=transport.state,
            request=request, journal_state=state, plan_sha256=hashlib.sha256(encoded(frozen)).hexdigest())
        witness = settled_failure_witness(**kwargs)
        self.assertFalse(witness['source_eof'])
        self.assertFalse(witness['cursor_advanced'])
        for key, value in (('cursor', str(STAMP)), ('pages', 1),
                ('binding', 'f'*64), ('status', 'REQUEST_BOUNDARY_REACHED')):
            changed = dict(kwargs, journal_state=state | {key:value})
            with self.subTest(key=key), self.assertRaises(QualificationError):
                settled_failure_witness(**changed)
        for key, value in (('path', '/other'), ('http_status', 429),
                ('status', 'RECEIVED_COMPLETE_RETAINED'), ('sha256', 'f'*64)):
            with self.subTest(key=key), self.assertRaises(QualificationError):
                settled_failure_witness(**dict(kwargs, receipt_raw=encoded(receipt | {key:value})))

    def test_source_unavailable_ledger_symlink_blocks_before_get(self):
        frozen = self.frozen()
        (self.root/'capture').mkdir()
        target = self.root/'outside.json'; target.write_bytes(b'{}')
        self.ledger().symlink_to(target)
        opener = Opener()
        with self.assertRaisesRegex(QualificationError, 'PHYSICAL_BOUNDED'):
            self.execute(frozen, self.transport(opener))
        self.assertFalse(opener.calls)


if __name__ == '__main__':
    unittest.main()
