"""Actual temporary SQLite/files, simulated transport only; no host activation."""
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import CATALOG_PATH,QualificationError
from collectors.okx.liquidity_pilot.liquidity import Stop
from collectors.okx.venue_bars import MINUTE,Instrument
from tools.okx_overnight import f_finish_f4_meter as dual,f_finish_f4_pauses as p
from tools.okx_overnight.f_finish_f4_venue import Frontier,VenueWire,next_window
from tools.okx_overnight.n04_budget import DailyLedger,DAY
from tools.okx_overnight.n04_plan import archive_next,ARCHIVE_SCOPE,group_id

ACT='a'*64;SCOPE='b'*64;CYCLE='c'*64;EVIDENCE='d'*64
NOW=DAY+10000
SPREAD='ETH-USDT_ETH-USDT-SWAP'


@contextmanager
def fixture():
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve()
        with DailyLedger(root/'shared.sqlite',binding=dual.binding(ACT,SCOPE),
                policy_digest=dual.policy(SCOPE),now_ms=NOW) as shared:
            registry=p.Registry(shared,activation=ACT,scope=SCOPE)
            yield root,shared,registry


def stop(registry,series,**changes):
    args=dict(cycle=CYCLE,evidence_sha256=EVIDENCE,reason='NATIVE_SOURCE_REVISION',
        observed_ms=NOW,now_ms=NOW);args.update(changes)
    return registry.pause(series,**args)


class RegistryTests(unittest.TestCase):
    def test_series_key_has_no_cycle_day_window_or_snapshot_reset(self):
        start=1791158400000
        frontier=Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
            start,start+30*MINUTE,'a'*64,'b'*64)
        first=next_window(frontier,now_ms=start+100*MINUTE,count=20)
        later=next_window(replace(frontier,certified_end_ms=frontier.certified_end_ms+DAY,
            snapshot_sha256='e'*64,certificate_sha256='f'*64),now_ms=start+DAY+100*MINUTE,count=20)
        self.assertEqual(p.venue_series(first).key(),p.venue_series(later).key())
        self.assertNotEqual(p.venue_series(first).key(),replace(p.venue_series(first),identity='BTC-USDT-SWAP').key())

    def test_scope_syntax_does_not_admit_other_families_or_undeclared_core_or_btc_liquidity(self):
        valid=(p.Series('core','okx_core_history_v1','borrow','ETH'),
            p.Series('nonbook','okx_nonbook_history_v1','archive',group_id(ARCHIVE_SCOPE[0])),
            p.Series('liquidity','okx_rfq_public_executions_v1','packages','ETH'),
            p.Series('liquidity','okx_nitro_market_history_v1','candles_1m',SPREAD))
        for series in valid:self.assertEqual(len(series.key()),64)
        for series in (replace(valid[0],identity='BTC'),replace(valid[0],family='other'),
                replace(valid[2],identity='BTC'),replace(valid[3],identity='BTC-USDT_BTC-USDT-SWAP'),
                p.Series('venue','okx_ohlcv_1m_v1','unknown','ETH-USDT-SWAP')):
            with self.subTest(series=series),self.assertRaises((QualificationError,Stop)):series.key()

    def test_first_stop_and_evidence_survive_later_cycle_without_new_reservation_or_refund(self):
        with fixture() as (_,shared,registry):
            series=p.Series('core','okx_core_history_v1','borrow','ETH')
            before=shared.totals(NOW//DAY);first=stop(registry,series)
            later=stop(registry,series,cycle='e'*64,evidence_sha256='f'*64,
                reason='PUBLIC_OVERLAP_REVISION',observed_ms=NOW+DAY,now_ms=NOW+DAY)
            self.assertEqual(later['first'],first['first']);self.assertTrue(later['later_evidence_did_not_replace_first'])
            self.assertEqual(shared.totals(NOW//DAY),before)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                registry.assert_open(series,now_ms=NOW+DAY)
            registry.assert_open(replace(series,identity='USDT'),now_ms=NOW+DAY)

    def test_reopen_next_utc_day_keeps_pause_and_unknown_get_fully_reserved(self):
        with fixture() as (root,shared,registry):
            series=p.Series('core','okx_core_history_v1','borrow','ETH')
            shared.reserve(kind='get',cycle=CYCLE,item='1'*64,limits=dict(requests=1,response_bytes=2000),now_ms=NOW)
            stop(registry,series);before=shared.totals(NOW//DAY)
            with DailyLedger(root/'shared.sqlite',binding=dual.binding(ACT,SCOPE),
                    policy_digest=dual.policy(SCOPE),now_ms=NOW+DAY) as reopened:
                again=p.Registry(reopened,activation=ACT,scope=SCOPE)
                with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                    again.assert_open(series,now_ms=NOW+DAY)
                with self.assertRaisesRegex(QualificationError,'PENDING_RESERVATION'):
                    reopened.reserve(kind='get',cycle='2'*64,item='3'*64,
                        limits=dict(requests=1,response_bytes=2000),now_ms=NOW+DAY)
                self.assertEqual(reopened.totals(NOW//DAY),before)
                self.assertEqual(reopened.report(now_ms=NOW+DAY)['pending_reservations'],1)

    def test_old_ledger_or_different_scope_refuses_before_creating_registry(self):
        with tempfile.TemporaryDirectory() as folder,DailyLedger(Path(folder).resolve()/'old.sqlite',
                binding=ACT,now_ms=NOW) as old:
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_SHARED_LEDGER'):
                p.Registry(old,activation=ACT,scope=SCOPE)
            self.assertIsNone(old.db.execute("SELECT 1 FROM sqlite_schema WHERE name=?",(p.TABLE,)).fetchone())
        with fixture() as (_,shared,registry):
            with self.assertRaises(QualificationError):p.Registry(shared,activation=ACT,scope='f'*64)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],0)

    def test_corrupt_existing_schema_or_trigger_refuses_without_replacing_evidence(self):
        for fault in ('schema','trigger'):
            with self.subTest(fault=fault),fixture() as (_,shared,registry):
                if fault=='schema':shared.db.execute('ALTER TABLE '+p.TABLE+' ADD COLUMN unexpected TEXT')
                else:shared.db.execute('CREATE TRIGGER unexpected AFTER INSERT ON '+p.TABLE+' BEGIN SELECT 1; END')
                before=shared.db.total_changes
                with self.assertRaisesRegex(QualificationError,'EXISTING_SCHEMA'):
                    p.Registry(shared,activation=ACT,scope=SCOPE)
                self.assertEqual(shared.db.total_changes,before)

    def test_meta_tamper_global_stop_backdated_clock_or_corrupt_stop_never_clears_state(self):
        for fault in ('binding','policy','stop','clock','evidence','identity','reason'):
            with self.subTest(fault=fault),fixture() as (_,shared,registry):
                series=p.Series('core','okx_core_history_v1','borrow','ETH');stop(registry,series)
                if fault in {'binding','policy'}:shared.db.execute('UPDATE meta SET '+fault+'=?',('e'*64,))
                elif fault=='stop':shared.db.execute("UPDATE meta SET stop_reason='GENERATED_STOP'")
                elif fault=='clock':shared.db.execute('UPDATE meta SET last_ms=?',(NOW+1,))
                else:shared.db.execute('UPDATE '+p.TABLE+' SET '+{'evidence':'evidence_sha256'}.get(fault,fault)+'=?',('INVALID',))
                before=shared.db.total_changes
                with self.assertRaises(QualificationError):registry.assert_open(series,now_ms=NOW)
                self.assertEqual(shared.db.total_changes,before)
                self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],1)

    def test_capacity_stop_retains_first_without_eviction_or_partial_second_insert(self):
        with fixture() as (_,shared,registry),patch.object(p,'MAX_SERIES',1):
            first=p.Series('core','okx_core_history_v1','borrow','ETH');stop(registry,first)
            with self.assertRaisesRegex(QualificationError,'CAP_NO_SILENT_EVICTION'):
                stop(registry,replace(first,identity='USDT'))
            self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],1)
            self.assertEqual(registry.first(first,now_ms=NOW)['evidence_sha256'],EVIDENCE)

    def test_invalid_reason_cycle_time_or_evidence_is_not_inserted(self):
        with fixture() as (_,shared,registry):
            series=p.Series('core','okx_core_history_v1','borrow','ETH')
            for change in (dict(reason='AUTO_UNPAUSE'),dict(cycle='bad'),dict(evidence_sha256='bad'),
                    dict(observed_ms=NOW+1),dict(now_ms=True)):
                with self.subTest(change=change),self.assertRaises(QualificationError):stop(registry,series,**change)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],0)

    def test_reopen_does_not_hide_corrupt_key_as_unpaused_series(self):
        with fixture() as (_,shared,registry):
            series=p.Series('core','okx_core_history_v1','borrow','ETH');stop(registry,series)
            shared.db.execute('UPDATE '+p.TABLE+' SET key=?',('0'*64,));before=shared.db.total_changes
            with self.assertRaisesRegex(QualificationError,'IMMUTABLE_SERIES_STOP_RECORD'):
                p.Registry(shared,activation=ACT,scope=SCOPE)
            self.assertEqual(shared.db.total_changes,before)
            self.assertEqual(shared.db.execute('SELECT key FROM '+p.TABLE).fetchone()[0],'0'*64)

    def test_wire_blocks_all_four_source_families_before_transport_or_get_admission(self):
        start=1791158400000
        window=next_window(Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
            start,start+30*MINUTE,'a'*64,'b'*64),now_ms=start+100*MINUTE,count=20)
        plan=archive_next({group_id(group):start-8*60*MINUTE for group in ARCHIVE_SCOPE},now_ms=start+2*DAY)
        catalogue=tuple(plan['catalogue']);item=catalogue[0]
        cases=((window.request().path,window.request().params(),p.venue_series(window)),
            ('/api/v5/market/history-candles',dict(instId='ETH-USDT',bar='1m',limit='300',after=str(start)),None),
            ('/api/v5/rfq/public-trades',dict(limit='100'),None),
            ('/api/v5/market/sprd-history-candles',dict(sprdId=SPREAD,bar='1m',limit='100'),None),
            (CATALOG_PATH,item['params'],None))
        for path,params,series in cases:
            with self.subTest(path=path),fixture() as (root,shared,registry):
                stop(registry,series or p.legacy_request_series(path,params));calls=[]
                wire_root=root/'wire';wire_root.mkdir()
                wire=VenueWire(venue_windows=(window,),pauses=registry,ledger=shared,root=wire_root,cycle=CYCLE,
                    clock_ms=lambda:NOW,guard=lambda n:None,growth=lambda:0,catalogue=catalogue,spreads=(SPREAD,),
                    transport=lambda *args:calls.append(args))
                with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):wire.get_or_replay(path,params)
                self.assertEqual(calls,[]);self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_pause_for_one_valid_series_never_admits_an_out_of_scope_api(self):
        with fixture() as (root,shared,registry):
            stop(registry,p.Series('core','okx_core_history_v1','borrow','ETH'))
            wire_root=root/'wire';wire_root.mkdir()
            wire=VenueWire(venue_windows=(),pauses=registry,ledger=shared,root=wire_root,cycle=CYCLE,
                clock_ms=lambda:NOW,guard=lambda n:None,growth=lambda:0,transport=lambda *a:None)
            with self.assertRaises(Stop):wire.get('/api/v5/trade/order',{})
            self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)


if __name__=='__main__':unittest.main()
