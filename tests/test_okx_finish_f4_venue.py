"""Generated source windows/wire fixtures; not actual commissioning."""
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument,RATIO_FIELDS
from tools.okx_overnight import f_finish_f4_venue as p
from tools.okx_overnight.n04_budget import DailyLedger
from tools.okx_overnight.n04_wire import MAX_RESPONSE

START=1791158400000


def frontier(kind='minute',symbol='BTC-USDT-SWAP'):
    base=symbol.split('-')[0]
    inst=Instrument(symbol,'SWAP',base,'USDT')
    return p.Frontier(kind,inst,START,START+30*p.DAY,'a'*64,'b'*64)


class VenueTests(unittest.TestCase):
    def test_core5_minute_have_native_base_quote_profile_and_closed_overlap(self):
        for base in p.CORE5:
            f=frontier(symbol=base+'-USDT-SWAP');w=p.next_window(f,now_ms=f.certified_end_ms+2*p.DAY)
            self.assertEqual(w.start_ms,f.certified_end_ms-5*p.MINUTE)
            self.assertEqual(w.end_ms-w.start_ms,300*p.MINUTE)
            self.assertEqual(w.request().params()['bar'],'1m')
            self.assertFalse(w.document()['source_empty_is_eof'])
            self.assertFalse(w.document()['accepted_frontier_advanced'])

    def test_spot_and_delivery_reuse_existing_native_request_without_new_universe(self):
        for inst in (Instrument('ETH-USDT','SPOT','ETH','USDT'),
                Instrument('BTC-USD-261225','FUTURES','BTC','USD',START+90*p.DAY)):
            f=replace(frontier(),instrument=inst);w=p.next_window(f,now_ms=f.certified_end_ms+10*p.MINUTE)
            self.assertEqual(w.request().params()['instId'],inst.inst_id)
        with self.assertRaises(QualificationError):p.next_window(replace(frontier(),
            instrument=Instrument('NEW-USDT','SPOT','NEW','USDT')),now_ms=START+31*p.DAY)

    def test_all_published_metric_components_keep_native_five_minute_inclusive_end(self):
        for kind in ('open_interest',*RATIO_FIELDS):
            f=frontier(kind);w=p.next_window(f,now_ms=f.certified_end_ms+p.DAY)
            self.assertEqual(w.end_ms-w.start_ms,100*5*p.MINUTE)
            self.assertEqual(w.request().params()['end'],str(w.end_ms-1))
            self.assertEqual(w.request().params()['period'],'5m')
        with self.assertRaises(QualificationError):p.next_window(frontier('taker_volume'),now_ms=START+31*p.DAY)

    def test_daily_stays_utc_day_grid_with_one_day_overlap_and_closed_lag(self):
        f=frontier('daily');now=f.certified_end_ms+p.DAY
        self.assertIsNone(p.next_window(f,now_ms=now))  # newest day not closed for 2min
        w=p.next_window(f,now_ms=now+2*p.MINUTE)
        self.assertEqual(w.start_ms,f.certified_end_ms-p.DAY)
        self.assertEqual(w.end_ms,now);self.assertEqual(w.request().params()['bar'],'1Dutc')

    def test_expired_or_no_new_closed_bucket_never_fetches_or_claims_full_history(self):
        f=frontier();self.assertIsNone(p.next_window(f,now_ms=f.certified_end_ms+p.MINUTE))
        inst=Instrument('ETH-USD-261225','FUTURES','ETH','USD',f.certified_end_ms)
        self.assertIsNone(p.next_window(replace(f,instrument=inst),now_ms=f.certified_end_ms+p.DAY))

    def test_frontier_and_page_bounds_refuse_bad_grid_hash_types_or_future(self):
        f=frontier()
        for changed in (dict(certified_end_ms=f.certified_end_ms+1),dict(snapshot_sha256='bad'),
                dict(covered_from_ms=True),dict(certificate_sha256='bad')):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):
                p.next_window(replace(f,**changed),now_ms=START+31*p.DAY)
        for count in (True,0,301,1):
            with self.subTest(count=count),self.assertRaises(QualificationError):
                p.next_window(f,now_ms=START+31*p.DAY,count=count)

    def wire(self,root,shared,windows,transport):
        self.now=START+31*p.DAY
        return p.VenueWire(venue_windows=windows,ledger=shared,root=root,cycle='c'*64,
            clock_ms=lambda:self.now,guard=lambda n:None,growth=lambda:4096,transport=transport)

    def test_exact_window_transport_keeps_admission_raw_hashes_and_no_extra_provider_scope(self):
        f=frontier();w=p.next_window(f,now_ms=START+31*p.DAY)
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='d'*64,
                now_ms=START+31*p.DAY) as shared:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(url,timeout,maximum):
                self.assertEqual(shared.report(now_ms=self.now)['pending_reservations'],1)
                calls.append(url);self.assertEqual((timeout,maximum),(10,p.NATIVE_RESPONSE_BYTES))
                return b'{"code":"0","data":[]}',dict(http_status=200)
            wire=self.wire(root,shared,(w,),transport);request=w.request()
            wire._validate(request.path,request.params(str(w.end_ms-p.MINUTE)))
            value=wire.get(request.path,request.params())
            self.assertEqual(len(calls),1);self.assertEqual((root/value['token']/'response.bin').read_bytes(),value['raw'])
            self.assertEqual(shared.report(now_ms=self.now)['pending_reservations'],0)
            for path,params in ((request.path,dict(request.params(),after=str(w.start_ms))),
                    (request.path,dict(request.params(),after=str(w.end_ms+1))),
                    (request.path,dict(request.params(),bar='1Dutc')),
                    (request.path,dict(request.params(),instId='NEW-USDT-SWAP')),
                    ('/api/v5/trade/order',{})):
                with self.subTest(path=path,params=params),self.assertRaises(Exception):wire._validate(path,params)

    def test_narrow_native_body_cap_is_reserved_and_oversize_stays_unknown(self):
        w=p.next_window(frontier(),now_ms=START+31*p.DAY)
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='d'*64,
                now_ms=START+31*p.DAY) as shared:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            def transport(url,timeout,maximum):
                calls.append(maximum)
                self.assertEqual(shared.report(now_ms=self.now)['charged']['response_bytes'],p.NATIVE_RESPONSE_BYTES+1)
                return b'x'*(maximum+1),dict(http_status=200)
            wire=self.wire(root,shared,(w,),transport);request=w.request()
            with self.assertRaisesRegex(QualificationError,'BOUNDED_NATIVE_RESPONSE'):
                wire.get(request.path,request.params())
            self.assertEqual(calls,[p.NATIVE_RESPONSE_BYTES])
            self.assertEqual(shared.report(now_ms=self.now)['pending_reservations'],1)
            self.assertEqual(shared.report(now_ms=self.now)['charged']['requests'],1)
            self.assertTrue(next(root.glob('*/failure.json')).is_file())
            self.assertFalse(list(root.glob('*/received.json')))

    def test_legacy_body_cap_and_whole_rfq_are_not_silently_narrowed(self):
        self.assertEqual(p.JsonWire._max_response(None,'unused',{}),MAX_RESPONSE)
        self.assertEqual(p.VenueWire._max_response(object.__new__(p.VenueWire),
            '/api/v5/rfq/public-trades',{}),MAX_RESPONSE)

    def test_675_get_stop_is_original_ledger_cycle_wide_not_wire_counter(self):
        w=p.next_window(frontier(),now_ms=START+31*p.DAY)
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='d'*64,
                now_ms=START+31*p.DAY) as shared:
            root=Path(folder)/'wire';root.mkdir();calls=[]
            shared.db.executemany('INSERT INTO reservations(id,kind,cycle,state) VALUES(?,?,?,?)',
                [(str(i).zfill(64),'get','c'*64,'PENDING' if i%2 else 'SETTLED') for i in range(p.MAX_CYCLE_GETS)])
            for _ in range(2):
                wire=self.wire(root,shared,(w,),lambda *args:calls.append(args));request=w.request()
                with self.assertRaisesRegex(QualificationError,'675_GET_FORWARD_STOP'):
                    wire.get(request.path,request.params())
            self.assertEqual(calls,[]);self.assertEqual(list(root.iterdir()),[])
            self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get'").fetchone()[0],675)

    def test_daily_and_metrics_additive_scope_does_not_modify_old_wire_validator(self):
        windows=tuple(p.next_window(frontier(kind),now_ms=START+31*p.DAY+2*p.MINUTE)
            for kind in ('daily','open_interest'))
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder)/'budget',binding='d'*64,
                now_ms=START+31*p.DAY) as shared:
            root=Path(folder)/'wire';root.mkdir();wire=self.wire(root,shared,windows,lambda *a:None)
            for window in windows:
                req=window.request();wire._validate(req.path,req.params())
                with self.assertRaises(Exception):p.JsonWire._validate(wire,req.path,req.params())
            with self.assertRaises(QualificationError):self.wire(root,shared,(windows[0],windows[0]),lambda *a:None)


if __name__=='__main__':unittest.main()
