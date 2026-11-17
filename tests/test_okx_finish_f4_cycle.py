"""Tiny planning fences; NOT native/host/exchange/commissioning evidence."""
from copy import deepcopy
from dataclasses import asdict
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument,MINUTE,DAY
from tools.okx_overnight import f_finish_f4_cycle as c
from tools.okx_overnight.f_finish_f4_venue import Frontier,Window

START=1794412800000


class CyclePlanTests(unittest.TestCase):
    def profile(self,kind='index',identity='ETH-USD',**extra):
        return dict(kind=kind,identity=identity,start_ms=START-100*MINUTE,end_ms=START+90*MINUTE,
            last_event_ms=START,bar='1m',price_role='INDEX',series_kind='realized_funding',
            rate_role='borrow',native_rate_basis='native',product_scope='native',**extra)

    def test_sparse_funding_overlaps_actual_event_and_extends_without_calling_it_minute_grid(self):
        profile=self.profile('funding','ETH-USDT-SWAP')
        request=c.core_request(profile,now_ms=START+1000*MINUTE)
        self.assertEqual(request.start_ms,START);self.assertEqual(request.end_ms,START+998*MINUTE)
        self.assertLess(request.start_ms,profile['end_ms']);self.assertGreater(request.end_ms,profile['end_ms'])
        self.assertLess(START+8*60*MINUTE,request.end_ms)

    def test_no_failed_a1_bar_mark_or_unreleased_core_identity(self):
        for kind,identity in (('bars','ETH-USDT'),('mark','ETH-USDT-SWAP'),('funding','BTC-USDT-SWAP')):
            with self.subTest(kind=kind),self.assertRaises(QualificationError):
                c.core_request(self.profile(kind,identity),now_ms=START+1000*MINUTE)

    def test_too_old_sparse_native_event_cannot_jump_over_unproved_overlap(self):
        profile=self.profile('funding','ETH-USDT-SWAP');profile['end_ms']=START+14*DAY
        with self.assertRaisesRegex(QualificationError,'OVERLAP'):
            c.core_request(profile,now_ms=START+15*DAY)

    def test_sparse_event_time_bound_is_original_n04_policy_not_a_page_or_coverage_waiver(self):
        for kind,identity in (('funding','ETH-USDT-SWAP'),('borrow','ETH')):
            request=c.core_request(self.profile(kind,identity),now_ms=START+20*DAY)
            self.assertEqual(request.end_ms-request.start_ms,14*DAY)
        for kind,identity in (('index','ETH-USD'),('trades','ETH-USDT')):
            request=c.core_request(self.profile(kind,identity),now_ms=START+20*DAY)
            self.assertEqual(request.end_ms-request.start_ms,300*MINUTE)

    def test_open_current_minute_is_not_fetch_eligible(self):
        with self.assertRaisesRegex(QualificationError,'CLOSED_CLOCK'):
            c.core_request(self.profile(),now_ms=START+91*MINUTE)

    def test_native_trades_millisecond_tail_keeps_same_ms_ids_scope(self):
        profile=self.profile('trades','ETH-USDT');profile['last_event_ms']+=12345
        request=c.core_request(profile,now_ms=START+1000*MINUTE)
        self.assertEqual(request.kind,'trades');self.assertLessEqual(request.start_ms,profile['last_event_ms'])
        self.assertEqual(request.start_ms%MINUTE,0)

    def test_window_annotations_cannot_turn_private_request_into_green_release(self):
        frontier=Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT',None),
            START-10*MINUTE,START,'a'*64,'b'*64)
        window=Window(frontier,START-5*MINUTE,START+5*MINUTE);doc=window.document()
        self.assertEqual(c.window(doc),window)
        for key,value in (('consumer_released',True),('accepted_frontier_advanced',True),('source_empty_is_eof',True)):
            changed=deepcopy(doc);changed[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):c.window(changed)

    def test_no_arbitrary_session_or_import_side_effect_grants(self):
        with self.assertRaisesRegex(QualificationError,'ACTUAL_ADMITTED'):c.Cycle(object())
        self.assertEqual(c.VENUE_COUNTS,{c.OHLCV_ID:5,c.METRICS_ID:5,c.DAILY_ID:531})
        self.assertEqual(len(c.CORE_SCOPE),8)


if __name__=='__main__':unittest.main()
