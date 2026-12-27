import datetime as dt
from email.message import Message
import gzip
import hashlib
import http.client
import io
import json
from pathlib import Path
import tempfile
import unittest
from urllib.error import HTTPError

from collectors.okx.raw_batch import CaptureError, Downloader, Ledger, SCOPES, digest, plan, response_range


def headers(size, etag='"rev1"', content_range=None):
    result = Message()
    result['Content-Length'] = str(size)
    result['Content-Type'] = 'application/gzip'
    result['ETag'] = etag
    if content_range:
        result['Content-Range'] = content_range
    return result


def catalog(day='2026-10-05'):
    result = []
    for (kind, scope), product in SCOPES.items():
        filename = f'{product}-L2orderbook-400lv-{day}.tar.gz'
        result.append(dict(module='4', inst_type=kind, scope=scope, filename=filename,
                           logical_file_key=hashlib.sha256((day+product).encode()).hexdigest(),
                           bucket_ms=int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000),
                           url_redacted=f'https://static.okx.com/cdn/okx/match/orderbook/pro/L2/400lv/daily/{day.replace("-", "")}/{filename}'))
    return result


class Response(io.BytesIO):
    def __init__(self, body, status=200, etag='"rev1"', content_range=None, disconnect=False):
        super().__init__(body)
        self.status, self.headers = status, headers(len(body), etag, content_range)
        self.disconnect = disconnect

    def read(self, amount=-1):
        if self.disconnect:
            if self.tell() == 0:
                return super().read(5)
            raise http.client.IncompleteRead(b'', 1)
        return super().read(amount)


class Opener:
    def __init__(self, *responses):
        self.responses, self.requests = iter(responses), []

    def open(self, request, timeout):
        self.requests.append(request)
        response = next(self.responses)
        if isinstance(response, Exception):
            raise response
        return response


class RawBatchTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='hmd-okx-raw-test-')
        self.root = Path(self.temp.name)
        self.tasks = plan(catalog(), '2026-10-05', '2026-10-05')
        self.limits = dict(file_bytes=1024**2, wall_seconds=60, network_bytes=1024**2,
                           attempts_per_file=3, http_attempts=18)
        self.ledger = Ledger(self.root/'job', self.tasks, 'test-source', self.limits)
        self.task = self.tasks[0]
        self.key = self.task['logical_file_key']
        self.body = gzip.compress(b'valid transport, semantics intentionally not claimed')

    def tearDown(self):
        self.ledger.db.close()
        self.temp.cleanup()

    def download(self, *responses):
        opener = Opener(*responses)
        Downloader(self.ledger, lambda: None, opener=opener, sleeper=lambda _: None).one(self.task)
        return opener

    def test_complete_durable_capture_and_idempotent_resume(self):
        self.download(Response(self.body))
        row = self.ledger.row(self.key)
        self.assertEqual(row['status'], 'CAPTURED')
        self.assertEqual(digest(Path(row['path'])), hashlib.sha256(self.body).hexdigest())
        before = int(self.ledger.get('requests'))
        self.assertTrue(self.ledger.reconcile(self.key))
        self.assertEqual(int(self.ledger.get('requests')), before)
        receipt = json.loads(next((self.root/'job/receipts').iterdir()).read_text())
        self.assertFalse(receipt['full_gzip_crc_checked'])
        self.assertEqual(receipt['qualification'], 'NOT_REPLAY_QUALIFIED')

    def test_partial_resumes_only_validated_strong_etag(self):
        opener = self.download(Response(self.body, disconnect=True),
                               Response(self.body[5:], status=206, content_range=f'bytes 5-{len(self.body)-1}/{len(self.body)}'))
        self.assertEqual(opener.requests[1].get_header('Range'), 'bytes=5-')
        self.assertEqual(opener.requests[1].get_header('If-range'), '"rev1"')
        self.assertEqual(Path(self.ledger.row(self.key)['path']).read_bytes(), self.body)

    def test_changed_revision_or_ignored_range_never_appends(self):
        new_body = gzip.compress(b'a new revision, not concatenated with stale prefix')
        self.download(Response(self.body, disconnect=True), Response(new_body, etag='"rev2"'))
        self.assertEqual(Path(self.ledger.row(self.key)['path']).read_bytes(), new_body)
        self.assertEqual(len(list((self.root/'job/partial').iterdir())), 1)

    def test_no_strong_etag_restarts_preserving_old_partial(self):
        opener = self.download(Response(self.body, etag='W/"weak"', disconnect=True), Response(self.body))
        self.assertIsNone(opener.requests[1].get_header('Range'))
        self.assertEqual(len(list((self.root/'job/partial').iterdir())), 1)

    def test_resume_does_not_reset_attempt_or_byte_budget(self):
        self.ledger.charge('requests', 2, 18)
        self.ledger.charge('reserved_bytes', 123, 1024**2)
        deadline = self.ledger.get('deadline')
        self.ledger.db.close()
        self.ledger = Ledger(self.root/'job', self.tasks, 'test-source', self.limits)
        self.assertEqual(self.ledger.get('requests'), '2')
        self.assertEqual(self.ledger.get('reserved_bytes'), '123')
        self.assertEqual(self.ledger.get('deadline'), deadline)

    def test_source_identity_change_stops(self):
        with self.assertRaises(CaptureError):
            Ledger(self.root/'job', self.tasks, 'changed-source', self.limits)

    def test_crash_after_rename_reconciles_without_network(self):
        sha = hashlib.sha256(self.body).hexdigest()
        path = self.root/'job/blobs'/(sha+'.tar.gz')
        path.write_bytes(self.body)
        self.ledger.change(self.key, sha256=sha)
        self.assertTrue(self.ledger.reconcile(self.key))
        self.assertEqual(self.ledger.row(self.key)['status'], 'CAPTURED')

    def test_corruption_cannot_be_skipped_as_completed(self):
        self.download(Response(self.body))
        Path(self.ledger.row(self.key)['path']).write_bytes(b'bad')
        with self.assertRaises(CaptureError):
            self.ledger.reconcile(self.key)

    def test_http_404_is_not_empty_or_success(self):
        with self.assertRaises(CaptureError):
            self.download(HTTPError('https://static.okx.com/x', 404, 'not found', headers(0), None))
        self.assertNotEqual(self.ledger.row(self.key)['status'], 'CAPTURED')

    def test_retry_after_above_cap_stops_without_early_retry(self):
        h = headers(0)
        h['Retry-After'] = '120'
        with self.assertRaises(CaptureError):
            self.download(HTTPError('https://static.okx.com/x', 429, 'throttle', h, None))
        self.assertEqual(self.ledger.get('requests'), '1')

    def test_budget_and_disk_fail_before_checkpoint(self):
        with self.assertRaises(CaptureError):
            self.ledger.charge('reserved_bytes', 1024**2+1, 1024**2)
        with self.assertRaises(CaptureError):
            Downloader(self.ledger, lambda: (_ for _ in ()).throw(CaptureError('disk floor')),
                       opener=Opener(Response(self.body))).one(self.task)
        self.assertEqual(self.ledger.get('requests'), '0')

    def test_error_body_never_accepted_as_gzip(self):
        with self.assertRaises(CaptureError):
            self.download(Response(b'<html>error</html>'))
        self.assertNotEqual(self.ledger.row(self.key)['status'], 'CAPTURED')

    def test_no_read_network_in_planner_and_exact_six_scopes(self):
        self.assertEqual(len(self.tasks), 6)
        self.assertEqual({t['product'] for t in self.tasks}, set(SCOPES.values()))

    def test_missing_duplicate_unsafe_or_unapproved_catalog_rejected(self):
        cases = [catalog()[:-1], catalog()+catalog()[:1],
                 [dict(x, url_redacted=x['url_redacted']+'?secret=x') for x in catalog()],
                 [dict(x, module='5') for x in catalog()],
                 [dict(x, logical_file_key='../unsafe') for x in catalog()]]
        for files in cases:
            with self.subTest(files=files[:1]), self.assertRaises(CaptureError):
                plan(files, '2026-10-05', '2026-10-05')

    def test_plan_no_automatic_expansion_or_empty_window(self):
        for start, end in [('2026-10-06', '2026-10-05'), ('2026-10-01', '2026-11-03'),
                           ('2026-10-05', '2026-10-06')]:
            with self.subTest(start=start, end=end), self.assertRaises(CaptureError):
                plan(catalog(), start, end)

    def test_range_mismatch_weak_tag_and_oversize_rejected(self):
        for h in [headers(5, content_range='bytes 6-10/11'),
                  headers(5, etag='W/"weak"', content_range='bytes 5-9/10'),
                  headers(5, etag='"other"', content_range='bytes 5-9/10')]:
            with self.assertRaises(CaptureError):
                response_range(206, h, 5, '"rev1"', 10, 100)
        with self.assertRaises(CaptureError):
            response_range(200, headers(101), 0, None, None, 100)


if __name__ == '__main__':
    unittest.main()
