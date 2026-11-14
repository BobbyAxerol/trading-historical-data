"""Tiny offline V06 fixtures; HTTP is injected, no host runtime or real GET.

The stdlib suite replaces ONLY the already-tested Arrow page codec with a
durable JSON witness. Broader native schema/exact Arrow tests remain a
separate suite requiring normal primus-build admission. The approved V06
capture additionally has its own bounded one-page real codec startup gate.
"""
from dataclasses import asdict
from decimal import Decimal
from email.message import Message
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.venue_bars import Instrument, MINUTE, METRIC_ROUTES
from collectors.okx.venue_full_capture import (FullCaptureTransport, bind_capture_plan,
    run_capture, validate_request)
from collectors.okx.venue_full_history_plan import native_history_plan
from collectors.okx.venue_journal import VenueJournal, encoded
from collectors.okx.venue_native_rest import MinuteRequest, NativeMinuteJournal

STAMP = 1791158400000
AUTH = 'a'*64
EMPTY = b'{"code":"0","data":[]}'


def instrument(base='BTC', *, listed_ms=None):
    return Instrument(base+'-USDT-SWAP', 'SWAP', base, 'USDT', listed_ms=listed_ms)


def candle(stamp=STAMP, *, quote='6897061.685'):
    return [str(stamp), '30066.4', '30069', '30022.1', '30028.8', '22959', '229.59', quote, '1']


def envelope(rows):
    return encoded(dict(code='0', data=rows))


def plan(instruments=None, *, start=STAMP, end=STAMP+10*MINUTE, metrics=None):
    return dict(authority_sha256=AUTH,
        minute=native_history_plan(instruments or [instrument()], start_ms=start, end_ms=end),
        metrics=dict(tasks=[] if metrics is None else metrics))


class Clock:
    def __init__(self):
        self.value = 100.0
        self.sleeps = []

    def __call__(self):
        return self.value

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.value += seconds


class Response(io.BytesIO):
    def __init__(self, body=EMPTY, *, status=200, retry=None, mime='application/json', length=None):
        super().__init__(body)
        self.status = status
        self.headers = Message()
        self.headers['Content-Type'] = mime
        self.headers['Content-Length'] = str(len(body) if length is None else length)
        if retry is not None:
            self.headers['Retry-After'] = str(retry)

    def read(self, count=-1):
        if count < 0 or count > 65536:
            raise AssertionError('unbounded HTTP fixture read')
        return super().read(count)


class Opener:
    def __init__(self, *responses, before=None):
        self.responses, self.calls, self.before = list(responses), [], before

    def open(self, request, timeout):
        if self.before is not None:
            self.before()
        self.calls.append((request, timeout))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


def fixture_part(self, raw_path, rows):
    path = raw_path.with_suffix('.parquet')
    exclusive_file(path, encoded(rows))
    return path


class FixtureMinuteJournal(NativeMinuteJournal):
    _part = fixture_part


class FixtureMetricJournal(VenueJournal):
    _part = fixture_part


FACTORIES = dict(minute=FixtureMinuteJournal, metrics=FixtureMetricJournal)


class FullCaptureTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='hmd-v06-fixture-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.clock = Clock()

    def transport(self, opener, **kwargs):
        value = FullCaptureTransport(self.root/'transport', lambda: None, authority_sha256=AUTH,
            opener=opener, clock=self.clock, sleep=self.clock.sleep,
            wallclock=lambda: (STAMP+100*MINUTE)/1000, **kwargs)
        self.addCleanup(value.close)
        return value

    def params(self):
        return MinuteRequest('minute', asdict(instrument()), STAMP, STAMP+10*MINUTE).params()

    def test_wait_clock_crossing_deadline_never_sleeps_negative(self):
        transport = self.transport(Opener())
        tick = [0.0]
        slept = []
        def clock():
            tick[0] += 0.6
            return tick[0]
        def sleep(seconds):
            self.assertGreaterEqual(seconds, 0)
            slept.append(seconds)
        transport.clock, transport.sleep = clock, sleep
        transport._wait(1.0)
        self.assertTrue(slept)

    def execute(self, transport, frozen=None, **kwargs):
        return run_capture(self.root/'capture', plan() if frozen is None else frozen,
            transport=transport, guard=lambda: None, journal_factories=FACTORIES, **kwargs)

    def test_scope_private_archive_and_noncore_routes_refused(self):
        validate_request('/api/v5/market/history-candles', self.params())
        for path, params in [('/api/v5/trade/orders-pending', {}),
            ('/api/v5/public/instruments', dict(instType='OPTION')),
            (METRIC_ROUTES['taker_volume'], dict(instId='BTC-USDT-SWAP', period='5m', limit='100', end=str(STAMP))),
            ('/api/v5/market/history-candles', self.params() | dict(instId='SOL-USDT'))]:
            with self.subTest(path=path), self.assertRaises(QualificationError):
                validate_request(path, params)

    def test_reservation_is_durable_before_get_and_requires_acknowledgement(self):
        def before():
            state = json.loads((self.root/'transport/budget.json').read_bytes())
            self.assertEqual((state['attempts'], state['reserved_bytes']), (1, 2*1024**2))
            self.assertTrue((self.root/'transport/responses/000001.json').exists())
        opener = Opener(Response(), before=before)
        transport = self.transport(opener)
        raw, observed = transport.json('/api/v5/market/history-candles', self.params())
        self.assertEqual(raw, EMPTY)
        self.assertEqual(observed, STAMP+100*MINUTE)
        self.assertEqual(transport.state['response_bytes'], len(raw))
        self.assertEqual(transport.delivery['sha256'], hashlib.sha256(raw).hexdigest())
        self.assertEqual(transport.json('/api/v5/market/history-candles', self.params()), (raw, observed))
        self.assertEqual(len(opener.calls), 1)
        with self.assertRaisesRegex(QualificationError, 'DELIVERY_CONTEXT'):
            transport.json('/api/v5/public/instruments', dict(instType='SWAP'))
        transport.acknowledge(hashlib.sha256(raw).hexdigest())
        self.assertIsNone(transport.delivery)

    def test_durable_delivery_survives_reopen_without_repeat_get(self):
        transport = self.transport(Opener(Response()))
        original = transport.json('/api/v5/market/history-candles', self.params())
        transport.close()
        opener = Opener()
        transport = self.transport(opener)
        self.assertEqual(transport.json('/api/v5/market/history-candles', self.params()), original)
        self.assertFalse(opener.calls)
        self.assertEqual(transport.state['attempts'], 1)

    def test_unknown_reservation_never_refunded_or_retried(self):
        opener = Opener(URLError('secret should not leak'))
        transport = self.transport(opener)
        with self.assertRaises(QualificationError) as caught:
            transport.json('/api/v5/market/history-candles', self.params())
        self.assertNotIn('secret', str(caught.exception))
        self.assertEqual((transport.state['attempts'], transport.state['reserved_bytes']), (1, 2*1024**2))
        transport.close()
        transport = self.transport(Opener())
        with self.assertRaisesRegex(QualificationError, 'UNKNOWN_RESERVATION'):
            transport.json('/api/v5/market/history-candles', self.params())

    def test_429_and_5xx_backoff_charge_every_attempt_and_known_error_body(self):
        bodies = [b'limited', b'upstream', EMPTY]
        opener = Opener(Response(bodies[0], status=429, retry=2), Response(bodies[1], status=503), Response())
        transport = self.transport(opener)
        self.assertEqual(transport.json('/api/v5/market/history-candles', self.params())[0], EMPTY)
        self.assertEqual(transport.state['attempts'], 3)
        self.assertEqual(transport.state['response_bytes'], sum(map(len, bodies)))
        self.assertEqual(transport.state['reserved_bytes'], 0)
        self.assertGreaterEqual(self.clock.value, 104)
        self.assertEqual(len(list((self.root/'transport/responses').glob('*.body.json'))), 3)

    def test_business_rate_error_is_not_confirmed_empty(self):
        raw = b'{"code":"50011","data":[]}'
        transport = self.transport(Opener(Response(raw), Response(raw), Response(raw)))
        with self.assertRaisesRegex(QualificationError, 'RETRIES_EXHAUSTED'):
            transport.json('/api/v5/market/history-candles', self.params())
        self.assertEqual(transport.state['attempts'], 3)
        self.assertIsNone(transport.delivery)
        self.assertEqual(transport.state['response_bytes'], 3*len(raw))

    def test_unbounded_retry_after_stops_and_retains_body(self):
        transport = self.transport(Opener(Response(b'limit', status=429, retry=1000)))
        with self.assertRaisesRegex(QualificationError, 'BOUNDED_BACKOFF'):
            transport.json('/api/v5/market/history-candles', self.params())
        self.assertEqual(transport.state['attempts'], 1)
        self.assertEqual(transport.state['response_bytes'], 5)

    def test_minute_global_four_per_second_and_metrics_two_per_second(self):
        transport = self.transport(Opener(Response(), Response(), Response(), Response()))
        for _ in range(2):
            raw, _ = transport.json('/api/v5/market/history-candles', self.params())
            transport.acknowledge(hashlib.sha256(raw).hexdigest())
        self.assertEqual(self.clock.value, 100.25)
        params = dict(instId='BTC-USDT-SWAP', period='5m', limit='100', end=str(STAMP))
        for kind in ('open_interest', 'account_long_short'):
            raw, _ = transport.json(METRIC_ROUTES[kind], params)
            transport.acknowledge(hashlib.sha256(raw).hexdigest())
        self.assertGreaterEqual(self.clock.value, 101.0)

    def test_attempt_cap_refuses_before_next_get_and_is_bound_on_reopen(self):
        opener = Opener(Response())
        transport = self.transport(opener, caps=dict(attempts=1))
        raw, _ = transport.json('/api/v5/market/history-candles', self.params())
        transport.acknowledge(hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(QualificationError, 'GET_OR_RESPONSE_CAP'):
            transport.json('/api/v5/market/history-candles', self.params())
        self.assertEqual(len(opener.calls), 1)
        transport.close()
        with self.assertRaisesRegex(QualificationError, 'IMMUTABLE_BINDING'):
            self.transport(Opener(), caps=dict(attempts=2))

    def test_counter_authority_and_plan_cannot_change_across_starts(self):
        transport = self.transport(Opener())
        bind_capture_plan(self.root/'capture', plan())
        with self.assertRaises(QualificationError):
            bind_capture_plan(self.root/'capture', plan(end=STAMP+11*MINUTE))
        transport.close()
        with self.assertRaises(QualificationError):
            FullCaptureTransport(self.root/'transport', lambda: None, authority_sha256='b'*64)

    def test_capture_empty_is_unresolved_not_earliest_history_or_publication(self):
        transport = self.transport(Opener(Response()))
        result = self.execute(transport)
        self.assertEqual((result['tasks_empty_unresolved'], result['tasks_boundary_reached']), (1, 0))
        self.assertFalse(result['source_history_complete'])
        self.assertFalse(result['consumer_released'])
        self.assertEqual(result['rows_written_this_start'], 0)

    def test_native_quantities_preserved_and_cursor_follows_durable_page(self):
        transport = self.transport(Opener(Response(envelope([candle(STAMP+MINUTE), candle()]))))
        result = self.execute(transport)
        self.assertEqual((result['rows_written_this_start'], result['tasks_boundary_reached']), (2, 1))
        part = next((self.root/'capture/minute').rglob('*.parquet'))
        row = json.loads(part.read_bytes())[0]
        self.assertEqual((Decimal(row['volume']), Decimal(row['volume_native']), Decimal(row['quote_volume'])),
            (Decimal('229.59'), Decimal('22959'), Decimal('6897061.685')))
        self.assertIsNone(transport.delivery)
        self.assertGreater(transport.resources()['output_bytes'], transport.state['response_bytes'])

    def test_pending_raw_recovery_has_no_repeat_get_and_same_cursor_budget(self):
        class CrashJournal(FixtureMinuteJournal):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, fault=lambda point: (_ for _ in ()).throw(RuntimeError('crash'))
                    if point == 'after_raw_fsync' else None, **kwargs)
        opener = Opener(Response(envelope([candle()])))
        transport = self.transport(opener)
        with self.assertRaises(RuntimeError):
            run_capture(self.root/'capture', plan(), transport=transport, guard=lambda: None,
                journal_factories=dict(minute=CrashJournal, metrics=FixtureMetricJournal))
        self.assertIsNotNone(transport.delivery)
        result = self.execute(transport)
        self.assertEqual(result['rows_written_this_start'], 1)
        self.assertEqual(len(opener.calls), 1)
        self.assertEqual(transport.state['attempts'], 1)

    def test_crash_after_committed_cursor_acknowledges_exact_old_delivery(self):
        class CrashJournal(FixtureMinuteJournal):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, fault=lambda point: (_ for _ in ()).throw(RuntimeError('crash'))
                    if point == 'after_cursor_commit' else None, **kwargs)
        opener = Opener(Response(envelope([candle()])))
        transport = self.transport(opener)
        with self.assertRaises(RuntimeError):
            run_capture(self.root/'capture', plan(), transport=transport, guard=lambda: None,
                journal_factories=dict(minute=CrashJournal, metrics=FixtureMetricJournal))
        self.assertIsNotNone(transport.delivery)
        result = self.execute(transport)
        self.assertEqual(result['rows_written_this_start'], 0)
        self.assertEqual(result['tasks_boundary_reached'], 1)
        self.assertIsNone(transport.delivery)
        self.assertEqual(len(opener.calls), 1)

    def test_lifecycle_conflict_quarantines_whole_id_without_bad_cursor_or_stopping_other_ids(self):
        frozen = plan([instrument(listed_ms=STAMP+MINUTE), instrument('ETH')])
        opener = Opener(Response(envelope([candle()])), Response(envelope([candle()])))
        transport = self.transport(opener)
        result = self.execute(transport, frozen)
        self.assertEqual((result['rows_written_this_start'], result['tasks_boundary_reached']), (1, 1))
        witness = result['quarantines']['symbol:BTC-USDT-SWAP']
        self.assertEqual(witness['reason'], 'OKX_PRE_LISTING_ROW')
        self.assertIsNone(witness['cursor_not_advanced'])
        self.assertEqual(witness['page_not_advanced'], 0)
        self.assertTrue((self.root/'capture'/witness['retained_raw_path']).exists())
        self.assertIsNone(transport.delivery)
        resumed = self.execute(transport, frozen)
        self.assertEqual(resumed['rows_written_this_start'], 0)
        self.assertEqual(len(opener.calls), 2)

    def test_schema_or_precision_error_keeps_pending_and_stops_not_empty(self):
        broken = candle(); broken[6] = 'None'
        transport = self.transport(Opener(Response(envelope([broken]))))
        with self.assertRaises(QualificationError):
            self.execute(transport)
        self.assertIsNotNone(transport.delivery)
        self.assertEqual(len(list((self.root/'capture/minute').rglob('page-*.json'))), 1)
        self.assertFalse((self.root/'capture/quarantines.json').exists())
        self.assertGreater(transport.resources()['output_bytes'], transport.state['response_bytes'])

    def test_quarantine_crash_before_ack_resumes_without_fetching_bad_page_again(self):
        frozen = plan([instrument(listed_ms=STAMP+MINUTE), instrument('ETH')])
        opener = Opener(Response(envelope([candle()])), Response(envelope([candle()])))
        transport = self.transport(opener)
        original = transport.acknowledge
        def crash(_):
            raise RuntimeError('fixture ack crash')
        transport.acknowledge = crash
        with self.assertRaises(RuntimeError):
            self.execute(transport, frozen)
        self.assertTrue((self.root/'capture/quarantines.json').exists())
        transport.acknowledge = original
        result = self.execute(transport, frozen)
        self.assertEqual(result['rows_written_this_start'], 1)
        self.assertEqual(len(opener.calls), 2)
        self.assertIsNone(transport.delivery)

    def test_quarantined_raw_mutation_is_not_silently_trusted_on_resume(self):
        frozen = plan([instrument(listed_ms=STAMP+MINUTE)])
        transport = self.transport(Opener(Response(envelope([candle()]))))
        result = self.execute(transport, frozen)
        witness = result['quarantines']['symbol:BTC-USDT-SWAP']
        # Deliberate corruption is confined to this synthetic temporary fixture.
        (self.root/'capture'/witness['retained_raw_path']).write_bytes(b'{}')
        with self.assertRaisesRegex(QualificationError, 'QUARANTINE_RETAINED_HASH'):
            self.execute(transport, frozen)

    def test_newest_month_across_all_ids_precedes_historical_month(self):
        # 31 Oct ->2 Nov gives two UTC-month windows per ID.
        start, end = STAMP+26*86400000, STAMP+28*86400000
        frozen = plan([instrument('BTC'), instrument('ETH')], start=start, end=end)
        opener = Opener(*[Response() for _ in range(4)])
        transport = self.transport(opener)
        self.execute(transport, frozen)
        params = [parse_qs(urlsplit(call[0].full_url).query) for call in opener.calls]
        self.assertEqual([item['instId'][0] for item in params],
            ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'BTC-USDT-SWAP', 'ETH-USDT-SWAP'])
        self.assertEqual([int(item['after'][0]) for item in params[:2]], [end, end])

    def test_page_cap_is_not_source_eof_or_reset_and_acceptance_still_required(self):
        opener = Opener(Response(envelope([candle(STAMP+MINUTE)])))
        transport = self.transport(opener)
        result = self.execute(transport, max_pages=1)
        self.assertEqual(result['status'], 'CALLER_PAGE_CAP_RETAINED_NOT_EOF')
        self.assertFalse(result['source_history_complete'])
        self.assertEqual(result['pages_committed_this_start'], 1)
        self.assertEqual(transport.state['attempts'], 1)

    def test_metric_horizon_longer_than_1440_native_points_is_refused(self):
        request = dict(kind='open_interest', instrument=asdict(instrument()), start_ms=STAMP,
            end_ms=STAMP+1441*5*MINUTE)
        frozen = plan(metrics=[request])
        with self.assertRaisesRegex(QualificationError, 'METRIC_HORIZON'):
            bind_capture_plan(self.root/'capture', frozen)

    def test_known_path_accounting_is_persistent_monotonic_and_no_tree_walk(self):
        transport = self.transport(Opener(Response(envelope([candle()]))))
        self.execute(transport)
        before = transport.resources()
        transport.close()
        transport = self.transport(Opener())
        self.assertGreaterEqual(transport.resources()['output_bytes'], before['output_bytes'])
        self.assertEqual(transport.resources()['decoded_bytes'], before['decoded_bytes'])
        self.execute(transport)
        self.assertEqual(transport.resources()['decoded_bytes'], before['decoded_bytes'])


class FullCaptureCodecTests(unittest.TestCase):
    """Actual Arrow integration: run with normal primus-build admission only."""
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='hmd-v06-codec-fixture-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.clock = Clock()

    def transport(self, *responses):
        value = FullCaptureTransport(self.root/'transport', lambda: None, authority_sha256=AUTH,
            opener=Opener(*responses), clock=self.clock, sleep=self.clock.sleep,
            wallclock=lambda: (STAMP+100*MINUTE)/1000)
        self.addCleanup(value.close)
        return value

    def test_actual_native_arrow_full_page_roundtrip_and_canonical_schema(self):
        import pyarrow.parquet as pq
        from collectors.okx.venue_journal import schema
        native = [candle(STAMP+i*MINUTE) for i in range(300)]
        transport = self.transport(Response(envelope(native)))
        result = run_capture(self.root/'capture', plan(end=STAMP+301*MINUTE),
            transport=transport, guard=lambda: None)
        self.assertEqual(result['rows_written_this_start'], 300)
        part = next((self.root/'capture/minute').rglob('*.parquet'))
        with pq.ParquetFile(part) as reader:
            table = reader.read(use_threads=False)
            self.assertTrue(table.schema.equals(schema(), check_metadata=True))
            self.assertEqual(table.num_rows, 300)
            row = table.to_pylist()[0]
            self.assertEqual((row['volume'], row['volume_native'], row['quote_volume']),
                (Decimal('229.59'), Decimal('22959'), Decimal('6897061.685')))

    def test_actual_metric_arrow_source_exact_and_retention_limited(self):
        import pyarrow.parquet as pq
        req = dict(kind='open_interest', instrument=asdict(instrument()),
            start_ms=STAMP, end_ms=STAMP+5*MINUTE)
        transport = self.transport(Response(envelope([[str(STAMP), '1000', '10', '300000']])))
        frozen = plan(metrics=[req]); frozen['minute']['tasks'] = []
        result = run_capture(self.root/'capture', frozen, transport=transport, guard=lambda: None)
        self.assertEqual((result['rows_written_this_start'], result['tasks_boundary_reached']), (1, 1))
        part = next((self.root/'capture/metrics').rglob('*.parquet'))
        with pq.ParquetFile(part) as reader:
            row = reader.read(use_threads=False).to_pylist()[0]
        self.assertEqual((row['open_interest_contracts'], row['sum_open_interest'], row['sum_open_interest_value']),
            (Decimal('1000'), Decimal('10'), Decimal('300000')))
        self.assertFalse(result['source_history_complete'])

    def test_actual_excess_precision_is_fatal_not_rounded_or_cursor_committed(self):
        import pyarrow as pa
        transport = self.transport(Response(envelope([candle(quote='6897061.1234567890123456789012345')])))
        with self.assertRaises(pa.ArrowInvalid):
            run_capture(self.root/'capture', plan(), transport=transport, guard=lambda: None)
        self.assertIsNotNone(transport.delivery)
        self.assertFalse((self.root/'capture/quarantines.json').exists())
        with NativeMinuteJournal(self.root/'capture/minute', guard=lambda: None) as journal:
            self.assertEqual(journal.summary()[0]['pages'], 0)
            self.assertIsNone(journal.summary()[0]['cursor'])


if __name__ == '__main__':
    unittest.main()
