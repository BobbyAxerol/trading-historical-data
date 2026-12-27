"""Generated wire crash/replay cases only; no public network/provider calls."""
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import SourceError
from tools.okx_overnight.n04_budget import DailyLedger,DAY
from tools.okx_overnight.f_finish_f4_wire import ReplayWire

NOW=DAY+10000
PATH='/api/v5/market/history-candles'
PARAMS=dict(instId='ETH-USDT',bar='1m',limit='300',after='1793750400000')


class WireReplayTests(unittest.TestCase):
    def wire(self,root,db,transport):
        self.now=NOW
        return ReplayWire(ledger=db,root=root,cycle='c'*64,clock_ms=lambda:self.now,
            guard=lambda n:None,growth=lambda:4096,transport=transport)

    def test_replay_original_before_journal_ingest_costs_no_second_get(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):calls.append(args);return b'{"code":"0","data":[]}',dict(http_status=200)
            w=self.wire(root,db,transport);first=w.get_or_replay(PATH,PARAMS);self.now+=2000
            second=w.get_or_replay(PATH,PARAMS)
            self.assertEqual(len(calls),1);self.assertTrue(second['retained_reused'])
            self.assertEqual(first['token'],second['token']);self.assertEqual(first['receipt'],second['receipt'])
            self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],1)

    def test_incomplete_unknown_response_never_becomes_another_get(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):calls.append(args);raise TimeoutError('generated transport failure')
            w=self.wire(root,db,transport)
            with self.assertRaises(TimeoutError):w.get(PATH,PARAMS)
            self.now+=2000
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE_RESPONSE'):w.get_or_replay(PATH,PARAMS)
            self.assertEqual(len(calls),1);self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],1)

    def test_two_identical_responses_keep_first_observation_not_latest(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir()
            w=self.wire(root,db,lambda *a:(b'{"code":"0","data":[]}',dict(http_status=200)))
            first=w.get(PATH,PARAMS);self.now+=2000;w.get(PATH,PARAMS)
            self.now+=2000;value=w.retained(PATH,PARAMS)
            self.assertEqual(value['token'],first['token']);self.assertEqual(value['receipt'],first['receipt'])
            self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],2)

    def test_two_successful_changed_values_are_a_revision_not_latest_repin(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):
                calls.append(args);return (b'{"code":"0","data":["old"]}' if len(calls)==1 else b'{"code":"0","data":["new"]}'),dict(http_status=200)
            w=self.wire(root,db,transport);w.get(PATH,PARAMS);self.now+=2000;w.get(PATH,PARAMS)
            self.now+=2000
            with self.assertRaisesRegex(QualificationError,'SOURCE_REVISION'):w.get_or_replay(PATH,PARAMS)
            self.assertEqual(len(calls),2)

    def test_known_rate_limit_is_charged_and_replayed_as_error_without_retry(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):calls.append(args);return b'{}',dict(http_status=429,retry_after=2)
            w=self.wire(root,db,transport)
            with self.assertRaises(SourceError):w.get(PATH,PARAMS)
            self.now+=3000
            with self.assertRaises(SourceError):w.get_or_replay(PATH,PARAMS)
            self.assertEqual(len(calls),1);self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],1)

    def test_changed_retained_bytes_fail_without_provider_retry(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='a'*64,now_ms=NOW) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):calls.append(args);return b'{"code":"0","data":[]}',dict(http_status=200)
            w=self.wire(root,db,transport);first=w.get(PATH,PARAMS)
            (root/first['token']/'response.bin').write_bytes(b'changed generated payload')
            self.now+=2000
            with self.assertRaises(QualificationError):w.get_or_replay(PATH,PARAMS)
            self.assertEqual(len(calls),1)


if __name__=='__main__':unittest.main()
