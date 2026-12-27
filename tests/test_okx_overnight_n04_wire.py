"""Tiny synthetic N04 wire fixtures: no actual HTTP, runtime or codecs."""
import hashlib
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import SourceError
from tools.okx_overnight.n04_budget import DailyLedger,DAY,SharedBackoff
from tools.okx_overnight.n04_wire import JsonWire,MAX_RESPONSE,validate,response_backoff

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

    def test_429_backoff_is_shared_across_route_cycle_and_no_request_during_hold(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(*args):
                calls.append(self.now)
                return (b'{"code":"0","data":[]}',dict(http_status=429,retry_after=3)) if len(calls)==1 \
                    else (b'{"code":"0","data":[]}',dict(http_status=200))
            wire=self.wire(root,db,transport);start=self.now
            with self.assertRaises(SourceError):wire.get(PATH,PARAMS)
            self.now+=1010;wire.cycle='c'*64
            with self.assertRaises(SharedBackoff):wire.get(PATH,dict(PARAMS,instId='BETH-ETH'))
            self.assertEqual(calls,[start]);self.assertEqual(len(list(root.iterdir())),1)
            self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],1)
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],0)
            self.now=start+3000;wire.get(PATH,dict(PARAMS,instId='BETH-ETH'))
            self.assertEqual(calls,[start,start+3000])

    def test_fractional_5xx_crash_recovery_uses_original_time_not_now(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            wire=self.wire(root,db,lambda *args:(b'{}',dict(http_status=503,retry_after=1.2341)))
            start=self.now;original=db.settle
            def crash(*args,**kwargs):raise RuntimeError('post-backoff/pre-settlement crash')
            db.settle=crash
            with self.assertRaises(RuntimeError):wire.get(PATH,PARAMS)
            token=next(root.iterdir()).name;self.now+=1200;db.settle=original
            wire.recover(token)
            self.assertEqual(db.report(now_ms=self.now)['network_retry_not_before_ms'],start+1235)
            self.now+=1000;wire.recover(token)
            self.assertEqual(db.report(now_ms=self.now)['network_retry_not_before_ms'],start+1235)
            self.assertFalse(db.report(now_ms=self.now)['network_backoff_active'])
            self.assertEqual(db.report(now_ms=self.now)['charged']['requests'],1)

    def test_business_rate_limits_are_durable_but_malformed_code_is_not_a_type_error(self):
        for raw,active in ((b'{"code":"50011","data":[]}',True),
                (b'{"code":"50040","data":[]}',True),(b'{"code":[],"data":[]}',False)):
            with self.subTest(raw=raw),tempfile.TemporaryDirectory() as folder,\
                    DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
                root=Path(folder)/'wire';root.mkdir()
                wire=self.wire(root,db,lambda *args:(raw,dict(http_status=200)))
                with self.assertRaises(SourceError):wire.get(PATH,PARAMS)
                report=db.report(now_ms=self.now)
                self.assertEqual(report['network_backoff_active'],active)
                self.assertEqual(report['pending_reservations'],0)
                self.assertEqual(report['charged']['response_bytes'],len(raw))

    def test_recovery_refuses_invalid_status_retry_and_keeps_errors_sanitized(self):
        base=dict(http_status=429,retry_after_seconds=0,observed_at_ms=1)
        for changed in (dict(http_status=True),dict(retry_after_seconds=True),
                dict(retry_after_seconds=Decimal('NaN')),dict(retry_after_seconds=86401),
                dict(retry_after_seconds=-1),dict(retry_after_seconds='3')):
            with self.subTest(changed=changed),self.assertRaisesRegex(QualificationError,'HTTP_STATUS_AND_RETRY_AFTER'):
                response_backoff(dict(base,**changed),b'{}')
        self.assertEqual(response_backoff(dict(base,retry_after_seconds=Decimal('1.000001')),b'{}')['until_ms'],1002)

    def test_crash_before_backoff_commit_keeps_original_network_reservation_pending(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding=BINDING,now_ms=DAY+10000) as db:
            root=Path(folder)/'wire';root.mkdir()
            wire=self.wire(root,db,lambda *args:(b'{}',dict(http_status=429,retry_after=3)))
            original=db.defer_get
            def crash(*args,**kwargs):raise RuntimeError('before-backoff-commit')
            db.defer_get=crash
            with self.assertRaises(RuntimeError):wire.get(PATH,PARAMS)
            token=next(root.iterdir()).name
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],1)
            self.assertEqual(db.report(now_ms=self.now)['charged']['response_bytes'],MAX_RESPONSE+1)
            db.defer_get=original;wire.recover(token)
            self.assertEqual(db.report(now_ms=self.now)['pending_reservations'],0)
            self.assertTrue(db.report(now_ms=self.now)['network_backoff_active'])


if __name__=='__main__':unittest.main()
