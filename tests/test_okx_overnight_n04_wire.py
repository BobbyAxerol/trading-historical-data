"""Tiny synthetic N04 wire fixtures: no actual HTTP, runtime or codecs."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import SourceError
from tools.okx_overnight.n04_budget import DailyLedger,DAY
from tools.okx_overnight.n04_wire import JsonWire,MAX_RESPONSE,validate

BINDING='a'*64
CYCLE='b'*64
PATH='/api/v5/market/history-candles'
PARAMS=dict(instId='ETH-USDT',bar='1m',limit='300',after='1793750400000')
SPREAD='ETH-USDT_ETH-USDT-SWAP'


class WireTests(unittest.TestCase):
    def wire(self,root,ledger,transport):
        self.now=DAY+10000;self.guards=[]
        return JsonWire(ledger=ledger,root=root,cycle=CYCLE,clock_ms=lambda:self.now,
            guard=lambda reserve:self.guards.append(reserve),growth=lambda:4096,
            transport=transport,spreads=(SPREAD,))

    def test_eth_only_and_no_private_or_unreleased_spread_or_daily_route(self):
        validate(PATH,PARAMS,catalogue=(),spreads=())
        for path,params in ((PATH,dict(PARAMS,instId='BTC-USDT')),
                (PATH,dict(PARAMS,bar='1Dutc')),('/api/v5/trade/order',{}),
                ('/api/v5/market/sprd-history-candles',dict(sprdId=SPREAD,bar='1m',limit='100'))):
            with self.assertRaises(Exception):validate(path,params,catalogue=(),spreads=())

    def test_reservation_visible_before_network_raw_fsync_before_settlement(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            def transport(url,timeout,maximum):
                self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],1)
                self.assertEqual(db.report(now_ms=self.now)['charged']['response_bytes'],MAX_RESPONSE+1)
                self.assertIn('instId=ETH-USDT',url);self.assertEqual((timeout,maximum),(10,MAX_RESPONSE))
                self.assertEqual(len(list(root.glob('*/request.json'))),1)
                return b'{"code":"0","data":[]}',dict(http_status=200)
            value=self.wire(root,db,transport).get(PATH,PARAMS)
            self.assertEqual(value['rows'],[])
            self.assertEqual(value['status'],'RAW_DURABLE_NOT_COVERAGE_OR_CURSOR_ACCEPTANCE')
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],0)
            self.assertEqual(db.report(now_ms=self.now)['charged']['response_bytes'],22)
            self.assertEqual((root/value['token']/'response.bin').read_bytes(),value['raw'])
            self.assertEqual(self.guards[0],MAX_RESPONSE+1)

    def test_timeout_retains_full_unknown_charge_no_automatic_retry(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def timeout(*args):calls.append(args);raise TimeoutError('do not retain URL/secrets')
            wire=self.wire(root,db,timeout)
            with self.assertRaises(TimeoutError):wire.get(PATH,PARAMS)
            self.now+=2000
            with self.assertRaisesRegex(QualificationError,'PENDING_RESERVATION'):wire.get(PATH,PARAMS)
            self.assertEqual(len(calls),1)
            self.assertEqual(db.report(now_ms=self.now)['charged']['response_bytes'],MAX_RESPONSE+1)
            self.assertNotIn('secrets',next(root.glob('*/failure.json')).read_text())

    def test_http_business_and_malformed_failures_are_charged_not_empty_eof(self):
        for raw,headers in ((b'{"code":"0","data":[]}',dict(http_status=429,retry_after=3)),
                (b'{"code":"50011","data":[]}',dict(http_status=200)),(b'broken',dict(http_status=200))):
            with self.subTest(raw=raw,headers=headers),tempfile.TemporaryDirectory() as folder,\
                    DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
                root=Path(folder)/'wire';root.mkdir()
                wire=self.wire(root,db,lambda *args:(raw,headers))
                with self.assertRaises(SourceError):wire.get(PATH,PARAMS)
                report=db.report(now_ms=self.now)
                self.assertEqual(report['charged']['requests'],1)
                self.assertEqual(report['charged']['response_bytes'],len(raw))
                self.assertEqual(report['pending_reservations'],0)

    def test_same_logical_request_cannot_evade_two_attempts_or_spacing(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            wire=self.wire(root,db,lambda *args:(b'{"code":"0","data":[]}',dict(http_status=200)))
            wire.get(PATH,PARAMS)
            with self.assertRaisesRegex(QualificationError,'RATE_NOT_READY'):wire.get(PATH,PARAMS)
            self.now+=1010;wire.get(PATH,dict(reversed(list(PARAMS.items()))))
            self.now+=1010
            with self.assertRaisesRegex(QualificationError,'TWO_GET_ATTEMPTS'):wire.get(PATH,PARAMS)

    def test_post_fsync_crash_recovery_requires_exact_original_bytes(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            wire=self.wire(root,db,lambda *args:(b'{"code":"0","data":[]}',dict(http_status=200)))
            original=db.settle
            def crash(*args,**kwargs):raise RuntimeError('crash after fsync before settlement')
            db.settle=crash
            with self.assertRaises(RuntimeError):wire.get(PATH,PARAMS)
            db.settle=original;token=next(root.iterdir()).name
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],1)
            wire.recover(token);self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],0)
            wire.recover(token);self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],1)
            (root/token/'response.bin').write_bytes(b'{"code":"0","data":[1]}')
            with self.assertRaisesRegex(QualificationError,'HASH'):wire.recover(token)

    def test_incomplete_evidence_or_symlink_is_not_recovery(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            def broken(*args):raise ConnectionError()
            wire=self.wire(root,db,broken)
            with self.assertRaises(ConnectionError):wire.get(PATH,PARAMS)
            token=next(root.iterdir()).name
            with self.assertRaisesRegex(QualificationError,'BOUNDED_PHYSICAL'):wire.recover(token)
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],1)


if __name__=='__main__':unittest.main()
