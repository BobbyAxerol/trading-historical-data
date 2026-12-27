"""All HTTP/openers/clocks are synthetic; no market GET or runtime writes."""
from email.message import Message
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from collectors.okx.catalog import QualificationError,bucket_ms
from collectors.okx.nonbook_transport import ArchiveDownloads,CEILINGS,public_archive_opener
from collectors.okx.numeric_archive import sha

URL='https://static.okx.com/archive/test.zip?SYNTHETIC_SIGNED_QUERY_MUST_NOT_LOG'
BODY=b'PK\x03\x04'+b'x'*128  # Transport fixture, deliberately NOT a qualified ZIP.


class Reply(io.BytesIO):
    def __init__(self,body=BODY,*,status=200,**headers):
        super().__init__(body);self.status=status;self.headers=Message();self.read_sizes=[]
        for k,v in dict({'Content-Type':'application/zip','Content-Length':str(len(body))},**headers).items():
            self.headers[k]=v
    def read(self,size=-1):
        self.read_sizes.append(size);return super().read(size)


class Opener:
    def __init__(self,reply=None,before=lambda:None):
        self.reply=reply or Reply();self.before=before;self.calls=[]
    def open(self,request,*,timeout):
        self.calls.append((request,timeout));self.before()
        if isinstance(self.reply,BaseException):raise self.reply
        return self.reply


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)/'download';self.ticks=[1000.0]
        self.task=dict(logical_file_key='a'*64,module='1',inst_type='SWAP',scope='ETH-USDT',
            bucket_ms=int(bucket_ms('2026-11-01','1')),filename='fixture.zip',
            url_sha256=hashlib.sha256(URL.encode()).hexdigest())
        self.key=self.task['logical_file_key']
        self.kw=dict(packet_sha256='b'*64,inventory_sha256='c'*64,
            limits=dict(CEILINGS,interval_seconds=1.01,file_bytes=1024,response_bytes=8192),
            deadline_epoch=1300.0,clock_domain='SYNTHETIC_MONOTONIC_DOMAIN',guard=lambda:None,
            clock=lambda:self.ticks[0],monotonic=lambda:self.ticks[0],sleep=self.sleep)
    def sleep(self,seconds):self.ticks[0]+=seconds
    def journal(self,**changes):return ArchiveDownloads(self.root,[self.task],**dict(self.kw,**changes))
    def capture(self,journal,**kw):return journal.capture(self.key,URL,opener=Opener(),**kw)

    def test_reservation_visible_before_io_then_body_only_charge_and_private_receipt(self):
        with self.journal() as journal:
            def before():
                self.assertEqual(journal.summary()['http_attempts'],1)
                self.assertEqual(journal.summary()['response_charged_bytes'],1025)
                self.assertEqual(journal.summary()['unknown_response_attempts'],1)
                self.assertEqual(journal.db.execute('SELECT state FROM tasks').fetchone()[0],'IN_FLIGHT')
            opened=Opener(before=before);receipt=journal.capture(self.key,URL,opener=opened)
            self.assertEqual(journal.summary()['response_charged_bytes'],len(BODY))
            self.assertEqual(journal.summary()['response_actual_bytes'],len(BODY))
            self.assertEqual(journal.summary()['unknown_response_attempts'],0)
            self.assertEqual(sha(self.root/receipt['path']),receipt['content_sha256'])
            self.assertTrue(receipt['http_eof_checked']);self.assertFalse(receipt['full_member_crc_checked'])
            self.assertFalse(receipt['schema_units_qualified']);self.assertFalse(receipt['consumer_released'])
            self.assertEqual(opened.calls[0][0].get_method(),'GET')
            self.assertEqual(opened.calls[0][0].get_header('Accept-encoding'),'identity')
            self.assertTrue(all(0 < n <= 256*1024 for n in opened.reply.read_sizes))
            for path in list((self.root/'receipts').iterdir())+[self.root/'downloads.sqlite']:
                self.assertNotIn(b'SYNTHETIC_SIGNED_QUERY',path.read_bytes())

    def test_completed_reopen_never_calls_network_or_resets_any_budget(self):
        with self.journal() as journal:receipt=self.capture(journal);before=journal.summary()
        with self.journal() as journal:
            opened=Opener(reply=AssertionError('MUST_NOT_GET'))
            self.assertEqual(journal.capture(self.key,URL,opener=opened),receipt)
            self.assertFalse(opened.calls);self.assertEqual(journal.summary(),before)

    def test_crash_after_expected_hash_rename_or_receipt_recovers_without_get(self):
        for point in ('after_expected_sha','after_blob_rename','after_receipt_fsync'):
            with self.subTest(point=point),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)/'job'
                with ArchiveDownloads(root,[self.task],**self.kw) as journal:
                    def fault(at):
                        if at==point:raise RuntimeError('SYNTHETIC_CRASH')
                    with self.assertRaisesRegex(RuntimeError,'SYNTHETIC_CRASH'):self.capture(journal,fault=fault)
                    before=journal.summary()
                with ArchiveDownloads(root,[self.task],**self.kw) as journal:
                    receipt=self.capture(journal)
                    self.assertEqual(receipt['content_sha256'],hashlib.sha256(BODY).hexdigest())
                    self.assertEqual(journal.summary()['http_attempts'],before['http_attempts'])
                    self.assertEqual(journal.summary()['response_charged_bytes'],before['response_charged_bytes'])

    def test_failure_keeps_full_reservation_and_partial_explicit_retry_capped(self):
        with self.journal() as journal:
            for _ in range(2):
                reply=Reply(BODY,**{'Content-Length':str(len(BODY)+1)})
                with self.assertRaisesRegex(QualificationError,'TRUNCATED'):
                    journal.capture(self.key,URL,opener=Opener(reply))
            self.assertEqual(journal.summary()['response_charged_bytes'],2050)
            self.assertEqual(len(list((self.root/'partial').iterdir())),2)
            with self.assertRaisesRegex(QualificationError,'FILE_ATTEMPT_CAP'):self.capture(journal)
            self.assertEqual(journal.summary()['http_attempts'],2)

    def test_actual_request_spacing_is_persistent_across_reopen_and_purposes(self):
        with self.journal() as journal:
            journal.reserve_external('catalog',max_bytes=100);first=self.ticks[0]
        with self.journal() as journal:
            journal.reserve_external('rest_crosscheck',max_bytes=100);second=self.ticks[0]
            opened=Opener();journal.capture(self.key,URL,opener=opened)
            self.assertGreaterEqual(second-first,1.01)
            self.assertGreaterEqual(self.ticks[0]-second,1.01)
            self.assertEqual(journal.summary()['http_attempts'],3)
            self.assertEqual(journal.summary()['response_charged_bytes'],202+len(BODY))

    def test_catalog_crosscheck_and_archive_share_total_attempt_and_byte_caps(self):
        limits=dict(self.kw['limits'],http_attempts=2,rest_crosscheck_attempts=1)
        with self.journal(limits=limits) as journal:
            journal.reserve_external('rest_crosscheck',max_bytes=100)
            with self.assertRaisesRegex(QualificationError,'CROSSCHECK_CAP'):
                journal.reserve_external('rest_crosscheck',max_bytes=100)
            journal.reserve_external('catalog',max_bytes=100)
            with self.assertRaisesRegex(QualificationError,'CUMULATIVE'):self.capture(journal)
            self.assertEqual(journal.summary()['http_attempts'],2)

    def test_remaining_response_cap_is_returned_not_original_requested_cap(self):
        limits=dict(self.kw['limits'],response_bytes=220)
        with self.journal(limits=limits) as journal:
            journal.reserve_external('catalog',max_bytes=200)
            ident,cap=journal.reserve_external('catalog',max_bytes=200)
            self.assertEqual(cap,18);self.assertEqual(journal.summary()['response_charged_bytes'],220)
            with self.assertRaisesRegex(QualificationError,'CUMULATIVE'):self.capture(journal)

    def test_packet_inventory_limits_deadline_domain_changes_cannot_reset(self):
        with self.journal() as journal:journal.reserve_external('catalog',max_bytes=100)
        for changes in (dict(packet_sha256='d'*64),dict(inventory_sha256='d'*64),
                        dict(limits=dict(self.kw['limits'],http_attempts=599)),
                        dict(deadline_epoch=1400.0),dict(clock_domain='another-boot')):
            with self.subTest(changes=changes),self.assertRaisesRegex(QualificationError,'BINDING_CHANGED'):
                self.journal(**changes)
        with self.journal() as journal:self.assertEqual(journal.summary()['http_attempts'],1)

    def test_declared_mime_encoding_range_status_oversize_magic_and_extra_fail(self):
        cases=[Reply(status=206),Reply(**{'Content-Type':'text/html'}),
            Reply(**{'Content-Encoding':'gzip'}),Reply(**{'Content-Range':'bytes 0-3/4'}),
            Reply(**{'Content-Length':'0'}),Reply(**{'Content-Length':'-1'}),
            Reply(**{'Content-Length':'1025'}),Reply(**{'Content-Length':str(len(BODY)-1)}),
            Reply(b'NOT_A_ZIP')]
        for reply in cases:
            with self.subTest(headers=dict(reply.headers)),tempfile.TemporaryDirectory() as folder:
                with ArchiveDownloads(Path(folder)/'job',[self.task],**self.kw) as journal:
                    with self.assertRaises(QualificationError):journal.capture(self.key,URL,opener=Opener(reply))
                    self.assertEqual(journal.summary()['response_charged_bytes'],1025)
                    self.assertEqual(journal.summary()['captured_files'],0)

    def test_signed_url_or_origin_change_rejected_before_reservation_or_io(self):
        with self.journal() as journal:
            for url in (URL+'&other=1',URL.replace('static.okx.com','evil.example'),
                        URL.replace('https:','http:'),URL+'#fragment'):
                opened=Opener()
                with self.subTest(url=url),self.assertRaises(QualificationError):
                    journal.capture(self.key,url,opener=opened)
                self.assertFalse(opened.calls)
            self.assertEqual(journal.summary()['http_attempts'],0)

    def test_http_and_timeout_error_messages_never_leak_signed_query(self):
        for error in (HTTPError(URL,429,'SYNTHETIC_SIGNED_QUERY',Message(),io.BytesIO()),
                      TimeoutError(URL)):
            with self.subTest(error=type(error).__name__),tempfile.TemporaryDirectory() as folder:
                with ArchiveDownloads(Path(folder)/'job',[self.task],**self.kw) as journal:
                    with self.assertRaises(QualificationError) as caught:
                        journal.capture(self.key,URL,opener=Opener(error))
                    self.assertNotIn('SIGNED_QUERY',str(caught.exception))
                    self.assertEqual(journal.summary()['http_attempts'],1)

    def test_http_retry_after_survives_reopen_and_unbounded_wait_needs_review(self):
        headers=Message();headers['Retry-After']='5'
        with self.journal() as journal:
            with self.assertRaisesRegex(QualificationError,'HTTP_429'):
                journal.capture(self.key,URL,opener=Opener(HTTPError(URL,429,'limited',headers,io.BytesIO())))
            failed_at=self.ticks[0]
        with self.journal() as journal:
            self.capture(journal)
            self.assertGreaterEqual(self.ticks[0]-failed_at,5)
        for wait in ('61','inf','nan'):
            with self.subTest(wait=wait),tempfile.TemporaryDirectory() as folder:
                headers=Message();headers['Retry-After']=wait
                with ArchiveDownloads(Path(folder)/'job',[self.task],**self.kw) as journal:
                    with self.assertRaises(QualificationError):
                        journal.capture(self.key,URL,opener=Opener(HTTPError(URL,429,'limited',headers,io.BytesIO())))
                    with self.assertRaisesRegex(QualificationError,'REQUIRES_REVIEW'):self.capture(journal)
                    self.assertEqual(journal.summary()['http_attempts'],1)

    def test_expired_or_backwards_clock_does_not_issue_request(self):
        with self.journal() as journal:journal.reserve_external('catalog',max_bytes=100)
        self.ticks[0]=999
        with self.journal() as journal:
            with self.assertRaisesRegex(QualificationError,'MONOTONIC_DOMAIN'):self.capture(journal)
        self.ticks[0]=1301
        with self.journal() as journal:
            with self.assertRaisesRegex(QualificationError,'DEADLINE'):self.capture(journal)

    def test_blob_or_receipt_tamper_never_gets_silently_replaced(self):
        with self.journal() as journal:
            receipt=self.capture(journal)
            (self.root/receipt['path']).write_bytes(BODY+b'changed')
            with self.assertRaisesRegex(QualificationError,'HASH_OR_SIZE'):self.capture(journal)
            self.assertEqual(journal.summary()['http_attempts'],1)
        with tempfile.TemporaryDirectory() as folder:
            with ArchiveDownloads(Path(folder)/'job',[self.task],**self.kw) as journal:
                self.capture(journal);receipt_file=next((journal.root/'receipts').iterdir())
                receipt_file.write_bytes(b'changed')
                with self.assertRaisesRegex(QualificationError,'RECEIPT_CHANGED'):self.capture(journal)

    def test_unclean_inflight_never_adopts_unpinned_orphan_or_transmits_again(self):
        with self.journal() as journal:
            journal._reserve('archive',1024,self.key)
            (self.root/'partial'/f'{self.key}-0001.part').write_bytes(BODY)
        with self.journal() as journal:
            opened=Opener()
            with self.assertRaisesRegex(QualificationError,'UNCLEAN_ATTEMPT'):
                journal.capture(self.key,URL,opener=opened)
            self.assertFalse(opened.calls);self.assertEqual(journal.summary()['response_charged_bytes'],1025)

    def test_guard_stop_retains_cost_and_never_creates_completed_checkpoint(self):
        with self.journal() as journal:
            def stop(at):
                if at=='after_reservation':raise KeyboardInterrupt()
            with self.assertRaises(KeyboardInterrupt):self.capture(journal,fault=stop)
            self.assertEqual(journal.summary()['captured_files'],0)
            self.assertEqual(journal.summary()['response_charged_bytes'],1025)

    def test_scope_root_symlink_and_concurrent_writer_fail_closed(self):
        with self.journal():
            with self.assertRaises(BlockingIOError):self.journal()
        real=Path(self.tmp.name)/'real';real.mkdir();link=Path(self.tmp.name)/'link';link.symlink_to(real)
        with self.assertRaisesRegex(QualificationError,'ROOT_SYMLINK'):
            ArchiveDownloads(link,[self.task],**self.kw)
        for changed in (dict(module='4'),dict(scope='BTC-USD'),dict(bucket_ms=1)):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):
                ArchiveDownloads(self.root,[dict(self.task,**changed)],**self.kw)

    def test_safe_opener_factory_disables_proxy_and_redirect_without_io(self):
        from collectors.okx.client import NoRedirect
        with patch('urllib.request.build_opener',return_value='NO_NETWORK') as factory:
            self.assertEqual(public_archive_opener(),'NO_NETWORK')
        proxy,redirect=factory.call_args.args
        self.assertEqual(proxy.proxies,{})
        self.assertIsInstance(redirect,NoRedirect)

    def test_large_body_is_streamed_and_clock_stall_has_finite_stop(self):
        limits=dict(self.kw['limits'],file_bytes=1024**2,response_bytes=2*1024**2)
        body=b'PK\x03\x04'+b'x'*(600*1024)
        opened=Opener(Reply(body))
        with self.journal(limits=limits) as journal:
            result=journal.capture(self.key,URL,opener=opened)
            self.assertEqual(result['bytes'],len(body))
            self.assertGreater(len(opened.reply.read_sizes),3)
            self.assertLessEqual(max(opened.reply.read_sizes),256*1024)
        with tempfile.TemporaryDirectory() as folder:
            with ArchiveDownloads(Path(folder)/'job',[self.task],**dict(self.kw,sleep=lambda _:None)) as journal:
                journal.reserve_external('catalog',max_bytes=100)
                with self.assertRaisesRegex(QualificationError,'CLOCK_NOT_ADVANCING'):
                    journal.reserve_external('catalog',max_bytes=100)
                self.assertEqual(journal.summary()['http_attempts'],1)

    def test_archive_parser_handoff_keeps_transport_and_schema_acceptance_separate(self):
        from collectors.okx.nonbook_archive import CsvProfile,encode_zip
        with self.journal() as journal:
            receipt=self.capture(journal)
            profile=CsvProfile('SYNTHETIC_ONLY','1',('i','t','id','p','q','s'),
                ('instrument','event_ts_ms','trade_id','price','quantity','aggressor_side'))
            with self.assertRaises(QualificationError):
                encode_zip(self.root/receipt['path'],dict(self.task,content_sha256=receipt['content_sha256']),
                    self.root/'bad-candidate',profile,start_ms=int(bucket_ms('2026-11-01','1')),
                    end_ms=int(bucket_ms('2026-11-02','1')),observed_ms=int(bucket_ms('2026-11-12','1')),
                    guard=lambda:None)


if __name__=='__main__':unittest.main()
