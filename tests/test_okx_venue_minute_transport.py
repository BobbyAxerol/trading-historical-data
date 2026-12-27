"""Bounded injected HTTP fixtures; no real network or runtime directory writes."""
import hashlib
import io
import json
from email.message import Message
from pathlib import Path
import tempfile
import unittest
from urllib.error import HTTPError, URLError

from collectors.okx.catalog import CATALOG_PATH, QualificationError, bucket_ms
from collectors.okx.venue_minute_transport import BudgetedTransport, CEILINGS, validate_request

RAW = b'{"code":"0","data":[]}'
ZIP = b'PK\x05\x06'+b'\0'*18
KEY = 'a'*64
URL = 'https://static.okx.com/archive/sample.zip?PRIVATE_SYNTHETIC_QUERY_DO_NOT_LOG'
MINUTE_PARAMS = dict(instId='ETH-USDT-SWAP', bar='1m', limit='300', after='1794528000000')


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
    def __init__(self, body=RAW, *, status=200, mime='application/json', length=None, encoding=None):
        super().__init__(body)
        self.status = status
        self.headers = Message()
        self.headers['Content-Type'] = mime
        self.headers['Content-Length'] = str(len(body) if length is None else length)
        if encoding:
            self.headers['Content-Encoding'] = encoding
        self.read_sizes = []

    def read(self, count=-1):
        self.read_sizes.append(count)
        if count < 0 or count > 65536:
            raise AssertionError('transport requested unbounded HTTP read')
        return super().read(count)


class Opener:
    def __init__(self, *responses, before=None):
        self.responses = list(responses)
        self.requests = []
        self.before = before

    def open(self, request, timeout):
        if self.before:
            self.before()
        self.requests.append((request, timeout))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


class VenueMinuteTransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='venue-transport-fixture-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)/'transport'
        self.clock = Clock()

    def transport(self, opener, **kwargs):
        transport = BudgetedTransport(self.root, lambda: None, opener=opener,
            clock=self.clock, sleep=self.clock.sleep, wallclock=lambda: 1794559420.7, **kwargs)
        self.addCleanup(transport.close)
        return transport

    def test_ledger_and_receipt_are_fsynced_before_open_and_json_retained(self):
        def before():
            state = json.loads((self.root/'budget.json').read_bytes())
            self.assertEqual(state['attempts'], 1)
            self.assertEqual(state['reserved_bytes'], 2*1024**2)
            self.assertTrue((self.root/'responses/00001.json').exists())
        opener = Opener(Response(), before=before)
        transport = self.transport(opener)
        raw, observed = transport.json('/api/v5/market/history-candles', MINUTE_PARAMS)
        self.assertEqual(raw, RAW)
        self.assertEqual(observed, 1794559420700)
        self.assertEqual((transport.state['attempts'], transport.state['response_bytes'], transport.state['reserved_bytes']),
                         (1, len(RAW), 0))
        self.assertEqual((self.root/'responses/00001.body.json').read_bytes(), RAW)
        self.assertEqual(opener.requests[0][0].method, 'GET')
        self.assertIsNone(opener.requests[0][0].get_header('Authorization'))

    def test_one_rate_budget_for_json_and_archive_and_archive_reuse_no_get(self):
        transport = self.transport(Opener(Response(), Response(ZIP, mime='application/zip')))
        transport.json('/api/v5/public/instruments', dict(instType='FUTURES'))
        path, digest, observed = transport.archive(URL, KEY)
        self.assertGreaterEqual(self.clock.value, 101.01)
        self.assertEqual(path.read_bytes(), ZIP)
        self.assertEqual(digest, hashlib.sha256(ZIP).hexdigest())
        self.assertEqual(transport.archive(URL, KEY), (path, digest, observed))
        self.assertEqual(transport.state['attempts'], 2)
        contents = '\n'.join(path.read_text() for path in self.root.rglob('*.json'))
        self.assertNotIn('PRIVATE_SYNTHETIC_QUERY', contents)
        self.assertIn('REDACTED', contents)

    def test_counters_and_spacing_survive_reopen_without_reset(self):
        transport = self.transport(Opener(Response()))
        transport.json('/api/v5/public/instruments', dict(instType='SPOT'))
        transport.close()
        reopened = self.transport(Opener(Response()))
        reopened.json('/api/v5/public/instruments', dict(instType='SWAP'))
        self.assertEqual(reopened.state['attempts'], 2)
        self.assertEqual(reopened.state['response_bytes'], 2*len(RAW))
        self.assertGreaterEqual(self.clock.value, 101.01)

    def test_failure_reservation_is_retained_reopen_does_not_retry(self):
        opener = Opener(URLError('secret '+URL))
        transport = self.transport(opener)
        with self.assertRaises(QualificationError) as caught:
            transport.archive(URL, KEY)
        self.assertNotIn('PRIVATE_SYNTHETIC_QUERY', str(caught.exception))
        self.assertEqual(transport.state['reserved_bytes'], 512*1024**2)
        transport.close()
        reopened_opener = Opener()
        reopened = self.transport(reopened_opener)
        with self.assertRaisesRegex(QualificationError, 'PENDING_RESERVATION'):
            reopened.json('/api/v5/public/instruments', dict(instType='SPOT'))
        self.assertFalse(reopened_opener.requests)
        self.assertEqual(reopened.state['attempts'], 1)

    def test_attempt_response_and_output_caps_refuse_before_network(self):
        configurations = (dict(attempts=1), dict(response_bytes=8), dict(output_bytes=32))
        for index, caps in enumerate(configurations):
            with self.subTest(caps=caps):
                self.root = Path(self.tmp.name)/str(index)
                opener = Opener(Response(), Response())
                transport = self.transport(opener, caps=caps)
                if index == 0:
                    transport.json('/api/v5/public/instruments', dict(instType='SPOT'))
                with self.assertRaises(QualificationError):
                    transport.json('/api/v5/public/instruments', dict(instType='SPOT'))
                self.assertEqual(len(opener.requests), 1 if index == 0 else 0)

    def test_non200_and_business_errors_are_raw_not_confirmed_empty(self):
        for index, response in enumerate((Response(b'failure', status=429, mime='text/plain'),
                                        Response(b'{"code":"50011","data":[]}'))):
            self.root = Path(self.tmp.name)/str(index)
            transport = self.transport(Opener(response))
            with self.assertRaises(QualificationError):
                transport.json('/api/v5/public/instruments', dict(instType='SWAP'))
            self.assertGreater(transport.state['reserved_bytes'], 0)
            self.assertTrue((self.root/'responses/00001.body.json').exists())
            receipt = json.loads((self.root/'responses/00001.json').read_bytes())
            self.assertEqual(receipt['status'], 'FAILED_RESERVATION_RETAINED')

    def test_zip_streaming_hash_and_no_crc_or_member_quality_claim(self):
        content = ZIP+b'x'*200000
        response = Response(content, mime='application/octet-stream')
        transport = self.transport(Opener(response))
        path, digest, _ = transport.archive(URL, KEY)
        self.assertEqual(path.stat().st_size, len(content))
        self.assertEqual(digest, hashlib.sha256(content).hexdigest())
        self.assertTrue(all(0 < count <= 65536 for count in response.read_sizes))
        saved = json.loads((self.root/'cache'/(KEY+'.json')).read_bytes())
        self.assertTrue(saved['transport_only_not_crc_or_units_qualified'])

    def test_truncated_oversized_bad_mime_and_not_zip_preserve_failure(self):
        responses = (Response(ZIP, mime='application/zip', length=len(ZIP)+10),
                     Response(ZIP, mime='application/zip', length=512*1024**2),
                     Response(ZIP, mime='text/plain'),
                     Response(b'not-a-zip', mime='application/zip'),
                     Response(ZIP, mime='application/zip', encoding='gzip'))
        for index, response in enumerate(responses):
            self.root = Path(self.tmp.name)/str(index)
            transport = self.transport(Opener(response))
            with self.assertRaises(QualificationError):
                transport.archive(URL, KEY)
            self.assertGreater(transport.state['reserved_bytes'], 0)
            self.assertFalse((self.root/'cache'/(KEY+'.json')).exists())
            self.assertTrue((self.root/'responses/00001.json').exists())

    def test_body_cap_without_declared_length_retains_bounded_partial(self):
        response = Response(b'x'*100)
        del response.headers['Content-Length']
        transport = self.transport(Opener(response), caps=dict(page_response_bytes=32))
        with self.assertRaises(QualificationError):
            transport.json('/api/v5/public/instruments', dict(instType='SPOT'))
        self.assertEqual((self.root/'responses/00001.partial').stat().st_size, 32)
        self.assertEqual(transport.state['reserved_bytes'], 32)

    def test_public_route_and_scope_allowlist(self):
        catalog = dict(module='2', instType='SWAP', instFamilyList='ETH-USDT,BTC-USDT',
            dateAggrType='monthly', begin=bucket_ms('2026-10-01', '2'), end=bucket_ms('2026-10-01', '2'))
        validate_request(CATALOG_PATH, catalog)
        for path, params in (('/api/v5/account/balance', {}), (CATALOG_PATH, catalog|{'module':'4'}),
            (CATALOG_PATH, catalog|{'instFamilyList':'ANY'}),
            ('/api/v5/market/history-candles', MINUTE_PARAMS|{'instId':'XRP-USDT-SWAP'}),
            ('/api/v5/market/history-candles', MINUTE_PARAMS|{'instId':'ETH-USD-261332'}),
            ('/api/v5/market/history-candles', MINUTE_PARAMS|{'bar':'1Dutc'}),
            ('/api/v5/public/instruments', {'instType':'OPTION'})):
            with self.assertRaises(QualificationError):
                validate_request(path, params)

    def test_unapproved_origin_key_or_changed_caps_prevent_requests(self):
        opener = Opener()
        transport = self.transport(opener)
        for url, key in (('http://static.okx.com/file.zip', KEY), ('https://evil.example/file.zip', KEY),
                         ('https://u:p@static.okx.com/file.zip', KEY), (URL, '../escape')):
            with self.assertRaises(QualificationError):
                transport.archive(url, key)
        self.assertFalse(opener.requests)
        transport.close()
        with self.assertRaises(QualificationError):
            BudgetedTransport(self.root, lambda: None, caps=dict(attempts=599))
        with self.assertRaises(QualificationError):
            BudgetedTransport(Path(self.tmp.name)/'invalid', lambda: None, caps=dict(attempts=601))

    def test_archive_reuse_detects_changed_url_or_payload(self):
        transport = self.transport(Opener(Response(ZIP, mime='application/zip')))
        path, _, _ = transport.archive(URL, KEY)
        with self.assertRaises(QualificationError):
            transport.archive(URL+'changed', KEY)
        path.write_bytes(ZIP+b'x')
        with self.assertRaises(QualificationError):
            transport.archive(URL, KEY)
        self.assertEqual(transport.state['attempts'], 1)

    def test_default_opener_has_no_proxy_or_redirect_handler(self):
        transport = BudgetedTransport(self.root, lambda: None)
        self.addCleanup(transport.close)
        handlers = transport.opener.handlers
        redirect = [handler for handler in handlers if hasattr(handler, 'redirect_request')]
        self.assertEqual(len(redirect), 1)
        self.assertIsNone(redirect[0].redirect_request(None, None, 302, '', {}, 'https://evil.example'))

    def test_active_writer_lock_and_ledger_mutation_cannot_reset_costs(self):
        transport = self.transport(Opener(Response()))
        with self.assertRaises(BlockingIOError):
            BudgetedTransport(self.root, lambda: None)
        returned = transport.state
        returned['attempts'] = 0
        returned['caps']['attempts'] = 1
        self.assertEqual(transport.state['caps']['attempts'], CEILINGS['attempts'])
        self.assertEqual(transport.state['attempts'], 0)


if __name__ == '__main__':
    unittest.main()
