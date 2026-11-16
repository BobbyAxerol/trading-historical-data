"""Generated one-page plans and temp real accounting/wire; no provider IO.

This suite does NOT qualify actual published membership, source histories,
native conversion/reader, OS isolation or permanent commissioning.
"""
from dataclasses import FrozenInstanceError, replace
import unittest
from unittest.mock import Mock

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest, PATHS, normalize
from collectors.okx.liquidity_pilot.liquidity import Stop, candle_rows
from tools.okx_overnight import f_finish_f4_native_page as p
from tools.okx_overnight import f_finish_f4_ongoing as o
from tools.okx_overnight.f_finish_f4_pauses import Series, legacy_request_series
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_wire import validate as old_validate
from tools.okx_overnight.n04_budget import SharedBackoff
from tests.test_okx_finish_f4_provenance import captured
from tests.test_okx_finish_f4_ongoing import fixture, body_for, pin, admission, WORK_LIMITS

SPREAD='ETH-USDT_ETH-USDT-SWAP'
START=1791158400000


def trades(cursor=None):
    return p.NativePage('trades','ETH-USDT',START,START+8*p.MINUTE,cursor)


def daily():
    return p.NativePage('candles_1Dutc',SPREAD,START,START+2*p.DAY)


def wire_for(model, pages, *, spreads=(SPREAD,)):
    return VenueWire(venue_windows=(),native_pages=pages,pauses=model.wire.pauses,
        ledger=model.meter,root=model.wire.root,cycle=model.wire.cycle,
        clock_ms=lambda:model.now,guard=lambda n:None,growth=lambda:4096,
        transport=model.wire.transport,spreads=spreads)


class NativePageTests(unittest.TestCase):
    def test_native_trade_timestamp_seed_then_exact_trade_id_not_timestamp_plus_one(self):
        for identity in p.ETH_TRADES:
            first=replace(trades(),identity=identity)
            path,params=first.request()
            self.assertEqual((path,params), (PATHS['trades'],HistoryRequest(
                'trades',identity,first.start_ms,first.end_ms).params()))
            self.assertEqual((params['type'],params['after']),('2',str(first.end_ms)))
            later=replace(first,cursor=9999999999999999)
            self.assertGreater(later.cursor,first.end_ms)
            self.assertEqual(later.request()[1]['type'],'1')
            self.assertEqual(later.request()[1]['after'],str(later.cursor))
            self.assertNotEqual(later.item(),first.item())

    def test_daily_uses_exact_native_utc_profile_and_separate_series_key(self):
        page=daily();path,params=page.request()
        self.assertEqual(path,p.NITRO_DAILY)
        self.assertEqual(params,dict(sprdId=SPREAD,bar='1Dutc',after=str(page.end_ms),limit='100'))
        self.assertEqual(legacy_request_series(path,params),page.series())
        minute=Series('liquidity','okx_nitro_market_history_v1','candles_1m',SPREAD)
        self.assertNotEqual(page.series().key(),minute.key())
        self.assertEqual(legacy_request_series(path,dict(params,bar='1m')),minute)

    def test_invalid_window_identity_native_interval_or_cursor_rejected(self):
        for change in (dict(identity='BTC-USDT'),dict(identity='ETH-USD-261225'),
                dict(kind='bars'),dict(start_ms=True),dict(end_ms=START),
                dict(end_ms=START+301*p.MINUTE),dict(cursor=True),dict(cursor=0),dict(cursor=10**16)):
            with self.subTest(change=change),self.assertRaises((QualificationError,Stop)):
                replace(trades(),**change).request()
        for change in (dict(start_ms=START+1),dict(end_ms=START+3*p.DAY),
                dict(cursor=START),dict(cursor=START+3*p.DAY),dict(identity='BTC-USDT_BTC-USDT-SWAP')):
            with self.subTest(change=change),self.assertRaises((QualificationError,Stop)):
                replace(daily(),**change).request()

    def test_closed_window_and_original_explicit_spread_membership_required(self):
        page=daily()
        for now,spreads in ((page.end_ms+p.MINUTE,(SPREAD,)),(page.end_ms+2*p.MINUTE,())):
            with self.assertRaises(QualificationError):page.admit(now_ms=now,spreads=spreads)
        self.assertEqual(page.admit(now_ms=page.end_ms+2*p.MINUTE,spreads=(SPREAD,)),page.series())

    def test_frozen_fields_and_old_wire_scope_remain_closed(self):
        for page in (trades(),daily()):
            with self.assertRaises(FrozenInstanceError):page.cursor=123
            path,params=page.request()
            with self.assertRaises((QualificationError,Stop)):
                old_validate(path,params,catalogue=(),spreads=(SPREAD,))

    def test_original_normalizers_keep_same_ms_trade_ids_and_signed_native_daily_units(self):
        request=HistoryRequest('trades','ETH-USDT',START,START+8*p.MINUTE)
        rows=[normalize(dict(instId='ETH-USDT',ts=str(START),tradeId=str(i),px='3000.000000000000000001',
            sz='0.000000000000000001',side='buy'),request,observed_ms=START+9*p.MINUTE,
            source_sha256='a'*64) for i in (10,11)]
        self.assertEqual(rows[0]['event_ts_ms'],rows[1]['event_ts_ms'])
        self.assertNotEqual(rows[0]['event_key'],rows[1]['event_key'])
        self.assertEqual(rows[0]['quantity'],'1E-18')
        candles=candle_rows([[str(START),'-1.25','-1.00','-2.00','-1.50','0.000000000000000001','1']],
            SPREAD,'1Dutc',START+2*p.DAY,'b'*64)
        self.assertEqual(candles[0]['close'],'-1.50')
        self.assertEqual(candles[0]['quantity_unit'],'NATIVE_SPRD_VOLUME_NOT_ASSUMED_ETH')
        self.assertEqual(candles[0]['bar'],'1Dutc')
        from tools.okx_overnight.n04_cycle import series_id
        with self.assertRaisesRegex(QualificationError,'N04_FINITE_ETH_INCREMENTAL_REQUEST'):series_id(request)

    def test_actual_additive_wire_requires_exact_page_and_keeps_both_original_debits(self):
        for page in (trades(),trades(9999999999999999),daily()):
            with self.subTest(page=page),captured() as model:
                model.now=max(model.now,page.end_ms+2*p.MINUTE)
                model.body=b'{"code":"0","data":[]}'
                wire=wire_for(model,(page,));path,params=page.request()
                before=model.shared.totals(model.now//p.DAY)['requests']
                value=wire.get(path,params)
                self.assertEqual(wire._validate(path,params),page.series())
                self.assertEqual(model.shared.totals(model.now//p.DAY)['requests'],before+1)
                self.assertEqual((wire.root/value['token']/'response.bin').read_bytes(),value['raw'])
                self.assertEqual(model.shared.db.execute('SELECT state FROM f4_finite_links WHERE token=?',
                    (value['token'],)).fetchone()[0],'RESPONSE_DEBITED')
                self.assertIsNotNone(wire.retained(path,params))
                self.assertEqual(model.shared.totals(model.now//p.DAY)['requests'],before+1)
                for bad in (dict(params,limit='99'),dict(params,after=str(int(params['after'])-1)),dict(params,extra='1')):
                    with self.assertRaises((QualificationError,Stop)):wire._validate(path,bad)

    def test_no_opt_in_no_duplicate_plan_no_unreleased_spread_or_latest_daily_route(self):
        with captured() as model:
            for pages in ([trades()],(trades(),trades()),('fake',)):
                with self.assertRaises(QualificationError):wire_for(model,pages)
            for page in (trades(),daily()):
                with self.assertRaises((QualificationError,Stop)):wire_for(model,())._validate(*page.request())
            model.now=daily().end_ms+2*p.MINUTE
            with self.assertRaises(QualificationError):wire_for(model,(daily(),),spreads=())._validate(*daily().request())
            with self.assertRaises((QualificationError,Stop)):
                wire_for(model,(daily(),))._validate('/api/v5/market/sprd-candles',daily().request()[1])
            self.assertEqual(len(model.calls),2)

    def test_paused_native_series_stops_before_get_and_does_not_pause_other_interval(self):
        with captured() as model:
            page=daily();model.now=max(model.now,page.end_ms+2*p.MINUTE);wire=wire_for(model,(page,))
            wire.pauses.pause(page.series(),cycle=wire.cycle,evidence_sha256='1'*64,
                reason='NATIVE_SOURCE_REVISION',observed_ms=model.now,now_ms=model.now)
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):wire.get(*page.request())
            wire.pauses.assert_open(Series('liquidity','okx_nitro_market_history_v1','candles_1m',SPREAD),now_ms=model.now)
            self.assertEqual(len(model.calls),2)


class OngoingNativeWireTests(unittest.TestCase):
    def setup_wire(self,root,shared,registry,frozen,auth,*,kind='trades',transport=None,validator=None):
        now=3*p.DAY+2*p.MINUTE
        page=(p.NativePage('trades','ETH-USDT',p.DAY,p.DAY+8*p.MINUTE) if kind=='trades' else
            p.NativePage('candles_1Dutc',SPREAD,p.DAY,3*p.DAY))
        body=body_for(shared)
        body['series'].append([page.series().family,page.series().dataset,page.series().kind,page.series().identity])
        frozen=pin(body)
        admitted=admission(shared,registry,frozen,auth,now=now)
        work=admitted.reserve_work(cycle='8'*64,limits=WORK_LIMITS,now_ms=now)
        calls=[]
        def fake(*args):calls.append(args);return b'{"code":"0","data":[]}',dict(http_status=200)
        target=root/'ongoing-wire';target.mkdir()
        wire=o.native_page_wire(admitted,work,page,root=target,clock_ms=lambda:now,
            guard=lambda n:None,growth=lambda:4096,authenticate_request=validator or Mock(return_value=None),
            transport=transport or fake)
        return admitted,work,page,wire,calls,now

    def test_real_original_wire_fsync_settlement_and_replay_use_only_original_daily_ledger(self):
        for kind in ('trades','candles_1Dutc'):
            with self.subTest(kind=kind),fixture() as args:
                admitted,work,page,wire,calls,now=self.setup_wire(*args,kind=kind)
                value=wire.get(*page.request());self.assertEqual(len(calls),1)
                self.assertEqual(wire.ledger.request_sha256,page.item())
                self.assertEqual(wire.ledger.series,page.series())
                self.assertEqual(wire.ledger.db.execute('SELECT state FROM reservations WHERE id=?',
                    (value['token'],)).fetchone()[0],'SETTLED')
                self.assertIsNone(wire.ledger.db.execute('SELECT 1 FROM f4_finite_links WHERE token=?',
                    (value['token'],)).fetchone())
                self.assertEqual(wire.retained(*page.request())['token'],value['token'])
                self.assertEqual(len(calls),1)
                admitted.settle_work(work,actual=dict(cpu_millis=1),growth_bytes=4096,now_ms=now+1,
                    terminal_guard=lambda *args,**kwargs:None)

    def test_request_proof_cannot_return_green_boolean_or_bypass_series_allowlist(self):
        with fixture() as args:
            with self.assertRaisesRegex(QualificationError,'NOT_GREEN_BOOLEAN'):
                self.setup_wire(*args,validator=Mock(return_value=True))
        with fixture() as (root,shared,registry,frozen,auth):
            admitted=admission(shared,registry,frozen,auth)
            work=admitted.reserve_work(cycle='8'*64,limits=WORK_LIMITS,now_ms=frozen.document()['qualified_at_ms'])
            with self.assertRaisesRegex(QualificationError,'NOT_DATASET_WILDCARD'):
                admitted.request_ledger(work,series=trades().series(),request_sha256=trades().item(),
                    now_ms=frozen.document()['qualified_at_ms'])

    def test_unknown_transport_keeps_original_get_pending_and_no_replay_refetch(self):
        calls=[]
        def unknown(*args):calls.append(args);raise TimeoutError('GENERATED_UNKNOWN')
        with fixture() as args:
            admitted,work,page,wire,_,now=self.setup_wire(*args,transport=unknown)
            with self.assertRaises(TimeoutError):wire.get(*page.request())
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE_RESPONSE'):wire.retained(*page.request())
            self.assertEqual(len(calls),1)
            self.assertEqual(wire.ledger.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND state='PENDING'").fetchone()[0],1)

    def test_changed_actual_plan_proof_after_construction_blocks_before_get(self):
        verifier=Mock(return_value=None)
        with fixture() as args:
            admitted,work,page,wire,calls,now=self.setup_wire(*args,validator=verifier)
            verifier.side_effect=QualificationError('GENERATED_RELEASE_OR_CURSOR_CHANGED')
            with self.assertRaisesRegex(QualificationError,'RELEASE_OR_CURSOR_CHANGED'):wire.get(*page.request())
            self.assertEqual(calls,[])
            self.assertEqual(wire.ledger.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND day=?",
                (now//p.DAY,)).fetchone()[0],0)

    def test_sanitized_429_sets_same_global_backoff_not_an_automatic_retry(self):
        def throttled(*args):return b'{"code":"50011","data":[]}',dict(http_status=429,retry_after=3)
        with fixture() as args:
            admitted,work,page,wire,_,now=self.setup_wire(*args,transport=throttled)
            with self.assertRaises(Exception):wire.get(*page.request())
            self.assertEqual(wire.ledger.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND state='PENDING'").fetchone()[0],0)
            with self.assertRaises(SharedBackoff):wire.get(*page.request())


if __name__=='__main__':unittest.main()
