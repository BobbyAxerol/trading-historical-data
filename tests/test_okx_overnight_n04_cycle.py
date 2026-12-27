"""Tiny orchestration fixtures with fake capture/SQLite; no real Arrow/HTTP."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.client import SourceError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_operations import CycleLimits
from tools.okx_overnight import n04_cycle as c
from tools.okx_overnight.n04_budget import DailyLedger,DAY,costs
from tools.okx_overnight.n04_wire import JsonWire

CYCLE='b'*64
REQ=HistoryRequest('bars','ETH-USDT',0,180000)


class FakeJournal:
    numeric_profile='decimal128_rates24_prices18_amounts24_v2'
    def __init__(self,root):
        self.db=sqlite3.connect(root/'journal.sqlite');self.db.row_factory=sqlite3.Row


class CycleTests(unittest.TestCase):
    def fixture(self,root):
        self.now=DAY+10000;self.messages=[];self.journal=FakeJournal(root)
        self.addCleanup(self.journal.db.close)
        self.ledger=DailyLedger(root/'budget.sqlite',binding='a'*64,now_ms=self.now)
        self.addCleanup(self.ledger.__exit__,None,None,None)
        (root/'wire').mkdir()
        self.wire=JsonWire(ledger=self.ledger,root=root/'wire',cycle=CYCLE,clock_ms=lambda:self.now,
            guard=lambda reserved:None,growth=lambda:4096,
            transport=lambda *args:(b'{"code":"0","data":[]}',dict(http_status=200)))

    def stage(self,request=REQ,**kwargs):
        return c.stage(self.journal,request,cycle_id=CYCLE,limits=CycleLimits(2,4*1024**2,self.now+120000),
            wire=self.wire,guard=lambda:None,emit=self.messages.append,now_ms=lambda:self.now,**kwargs)

    def test_existing_capture_is_reused_no_snapshot_or_publication_shortcut(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(Path(folder))
            def capture(journal,request,**kw):
                self.assertIs(journal,self.journal);self.assertEqual(request,REQ)
                kw['emit'](dict(status='PAGE_DURABLE',revisions=0))
                return dict(status='COMPLETE_FINITE_WINDOW',complete_through_ms=180000)
            with patch.object(c,'capture_cycle',side_effect=capture) as mock:
                result=self.stage();mock.assert_called_once()
            self.assertFalse(result['public_frontier_advanced']);self.assertTrue(result['accepted_snapshot_required'])

    def test_revision_from_new_or_recovered_page_pauses_before_forwarding(self):
        for status in ('PAGE_DURABLE','DURABLE_PENDING_RECOVERED_BEFORE_GET'):
            with self.subTest(status=status),tempfile.TemporaryDirectory() as folder:
                self.fixture(Path(folder))
                def capture(*args,**kw):kw['emit'](dict(status=status,revisions=1));self.fail('must stop')
                with patch.object(c,'capture_cycle',side_effect=capture):
                    with self.assertRaises(c.RevisionQuarantined):self.stage()
                self.assertEqual(self.messages,[])
                with patch.object(c,'capture_cycle',side_effect=AssertionError('no retry')):
                    with self.assertRaisesRegex(QualificationError,'PAUSED_SERIES'):self.stage()

    def test_global_get_spacing_is_paced_once_not_busy_loop(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(Path(folder));first=self.ledger.reserve(kind='get',cycle='c'*64,item='d'*64,
                limits=costs(requests=1,response_bytes=100),now_ms=self.now)
            self.ledger.settle(first['token'],actual=costs(requests=1,response_bytes=10),growth_bytes=0,now_ms=self.now)
            slept=[]
            def sleep(seconds):slept.append(seconds);self.now+=round(seconds*1000)
            def capture(*args,**kw):kw['fetch'](REQ.params());return dict(status='SOURCE_EMPTY_UNRESOLVED')
            with patch.object(c,'capture_cycle',side_effect=capture):self.stage(sleep=sleep)
            self.assertEqual(slept,[1.01])

    def test_unknown_pending_native_transport_is_not_clean_deferred_cycle(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(Path(folder))
            def transport(*args):raise TimeoutError('unknown native response')
            self.wire.transport=transport
            def capture(*args,**kw):kw['fetch'](REQ.params());self.fail('must stop')
            with patch.object(c,'capture_cycle',side_effect=capture):
                with self.assertRaisesRegex(QualificationError,'UNKNOWN_RESPONSE_RETAINED_ACCOUNTING_STOP'):self.stage()
            self.assertEqual(self.ledger.report(now_ms=self.now)['pending_reservations'],1)

    def test_scope_page_drift_and_unbounded_request_are_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(Path(folder))
            for request in (HistoryRequest('bars','BTC-USDT',0,180000),
                    HistoryRequest('trades','ETH-USDT',0,180000),
                    HistoryRequest('bars','ETH-USDT',0,15*c.DAY)):
                with self.assertRaises(QualificationError):self.stage(request)
            def capture(*args,**kw):kw['fetch'](dict(REQ.params(),instId='BTC-USDT'))
            with patch.object(c,'capture_cycle',side_effect=capture):
                with self.assertRaisesRegex(QualificationError,'PAGE_REQUEST_SCOPE'):self.stage()

    def test_shared_backoff_defers_cycle_without_transport_or_public_frontier(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(Path(folder));start=self.now
            self.wire.transport=lambda *args:(b'{}',dict(http_status=429,retry_after=3))
            with self.assertRaises(SourceError):self.wire.get(c.PATHS[REQ.kind],REQ.params())
            self.now+=1010
            def no_transport(*args):self.fail('global cooldown must prevent transport')
            self.wire.transport=no_transport
            self.journal.db.execute('CREATE TABLE operation_cycles(cycle_id TEXT PRIMARY KEY,retry_ms INTEGER)')
            self.journal.db.execute('INSERT INTO operation_cycles VALUES(?,0)',(CYCLE,))
            def capture(*args,**kw):
                try:kw['fetch'](REQ.params())
                except TimeoutError:return dict(status='RETRY_DEFERRED_NO_AUTOMATIC_RETRY',complete_through_ms=None)
                self.fail('must defer')
            with patch.object(c,'capture_cycle',side_effect=capture):result=self.stage()
            self.assertIsNone(result['complete_through_ms']);self.assertFalse(result['public_frontier_advanced'])
            retry=self.journal.db.execute('SELECT retry_ms FROM operation_cycles').fetchone()[0]
            self.assertEqual(retry,start+3000)
            self.assertEqual(self.ledger.report(now_ms=self.now)['charged']['requests'],1)


if __name__=='__main__':unittest.main()
