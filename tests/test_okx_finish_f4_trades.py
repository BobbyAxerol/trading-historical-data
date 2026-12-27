"""Generated transport/temp real journals/dual ledgers; no native codec here."""
from contextlib import contextmanager
from dataclasses import replace
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError, strict_json
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal, encoded
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_trades import TradesBridge, source_rows
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tests.test_okx_finish_f4_acceptance import CYCLE, START
from tests.test_okx_finish_f4_provenance import captured


def trade(ident, stamp, *, price='3000.000000000000000001', quantity='0.000000000000000001'):
    return dict(instId='ETH-USDT',ts=str(stamp),tradeId=str(ident),px=price,sz=quantity,side='buy')


@contextmanager
def fixture(*, fault=lambda point:None, max_pages=3, request=None):
    with captured() as model:
        model.body=encoded(dict(code='0',data=[]))
        with HistoryJournal(model.wire.root.parent/'trades',guard=lambda:None,fault=fault,
                strict_trade_boundary=True) as journal:
            request=request or HistoryRequest('trades','ETH-USDT',START,START+8*60000)
            box={}
            def factory(page):
                return VenueWire(venue_windows=(),native_pages=(page,),native_authenticate=box['bridge'].authenticate_page,
                    pauses=model.wire.pauses,ledger=model.meter,root=model.wire.root,cycle=CYCLE,
                    clock_ms=lambda:model.now,guard=lambda n:None,growth=lambda:4096,transport=model.wire.transport)
            bridge=TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,
                guard=lambda:None,charge=lambda *args:None,max_pages=max_pages)
            box['bridge']=bridge
            yield model,journal,request,bridge,box,factory


class TradesSourceTests(unittest.TestCase):
    def test_distinct_same_ms_ids_survive_and_continuation_uses_minimum_id(self):
        req=HistoryRequest('trades','ETH-USDT',START,START+8*60000)
        page=NativePage('trades','ETH-USDT',req.start_ms,req.end_ms)
        result=source_rows(req,page,[trade(9999999999999999,START+60000),trade(9999999999999998,START+60000)],observed_ms=req.end_ms)
        self.assertEqual([r['trade_id'] for r in result['rows']],['9999999999999998','9999999999999999'])
        self.assertEqual(result['next_cursor'],9999999999999998)
        self.assertEqual(len({r['event_key'] for r in result['rows']}),2)
        self.assertEqual(replace(page,cursor=result['next_cursor']).request()[1]['type'],'1')
        self.assertEqual(result['rows'][0]['quantity'],'1E-18')

    def test_all_excluded_rows_are_validated_not_silently_filtered(self):
        req=HistoryRequest('trades','ETH-USDT',START,START+60000);page=NativePage('trades','ETH-USDT',START,req.end_ms)
        for change in (dict(px='0'),dict(side='wrong'),dict(instId='BTC-USDT'),dict(tradeId='0001'),dict(tradeId='0')):
            row=trade(9,START-1);row.update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):source_rows(req,page,[row],observed_ms=req.end_ms)

    def test_duplicate_nonexclusive_unordered_and_future_native_pages_refused(self):
        req=HistoryRequest('trades','ETH-USDT',START,START+60000);page=NativePage('trades','ETH-USDT',START,req.end_ms,10)
        for data in ([trade(9,START),trade(9,START)],[trade(10,START)],[trade(8,START),trade(9,START)],
                     [trade(9,req.end_ms)],[trade(9,START),trade(8,START+1)]):
            with self.subTest(data=data),self.assertRaises(QualificationError):source_rows(req,page,data,observed_ms=req.end_ms)

    def test_equal_start_does_not_prove_all_start_ms_ids_paged(self):
        req=HistoryRequest('trades','ETH-USDT',START,START+60000);page=NativePage('trades','ETH-USDT',START,req.end_ms)
        self.assertFalse(source_rows(req,page,[trade(9,START)],observed_ms=req.end_ms)['strict_boundary'])
        self.assertTrue(source_rows(req,page,[trade(9,START-1)],observed_ms=req.end_ms)['strict_boundary'])


class TradesBridgeTests(unittest.TestCase):
    def test_strict_journal_policy_cannot_migrate_or_reopen_as_legacy(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'strict'
            with HistoryJournal(root,guard=lambda:None,strict_trade_boundary=True):pass
            with self.assertRaisesRegex(QualificationError,'REOPEN_MISMATCH'):
                HistoryJournal(root,guard=lambda:None)
            with HistoryJournal(root,guard=lambda:None,strict_trade_boundary=True):pass
            legacy=Path(folder)/'legacy'
            with HistoryJournal(legacy,guard=lambda:None):pass
            with self.assertRaisesRegex(QualificationError,'NO_LEGACY_JOURNAL_MIGRATION'):
                HistoryJournal(legacy,guard=lambda:None,strict_trade_boundary=True)

    def test_strict_policy_rejects_nontrade_window_and_live_policy_mutation(self):
        with tempfile.TemporaryDirectory() as folder:
            with HistoryJournal(folder,guard=lambda:None,strict_trade_boundary=True) as journal:
                with self.assertRaisesRegex(QualificationError,'ONLY_TRADES'):
                    journal.window(HistoryRequest('borrow','ETH',START,START+60000))
                self.assertEqual(journal.db.execute('SELECT count(*) FROM windows').fetchone()[0],0)
                # Generated fixture tamper only, never a production policy.
                (journal.root/'native-trade-boundary.json').write_bytes(b'{}')
                with self.assertRaisesRegex(QualificationError,'IMMUTABLE_NATIVE'):
                    journal.window(HistoryRequest('trades','ETH-USDT',START,START+60000))

    def test_empty_is_durable_unresolved_not_eof_or_acceptance(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            result=bridge.step();self.assertEqual(result['status'],'SOURCE_EMPTY_UNRESOLVED')
            self.assertFalse(result['accepted_frontier_advanced']);self.assertFalse(result['consumer_released'])
            self.assertEqual(bridge.step()['bridge_status'],'SOURCE_EMPTY_UNRESOLVED');self.assertEqual(len(model.calls),3)
            with self.assertRaisesRegex(QualificationError,'COMPLETED_NOT_EMPTY_OR_CAPPED'):bridge.audit_source()

    def test_original_raw_pending_crash_recovery_precedes_transport_and_keeps_observation(self):
        def fault(point):
            if point=='after_raw_fsync':raise RuntimeError('GENERATED_RAW_CRASH')
        with fixture(fault=fault) as (model,journal,request,bridge,box,factory):
            with self.assertRaisesRegex(RuntimeError,'RAW_CRASH'):bridge.step()
            path=journal.pending_path(bridge.binding);before=strict_json(path.read_bytes())
            journal.fault=lambda point:None;model.now+=2000
            again=TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,guard=lambda:None,charge=lambda *a:None)
            box['bridge']=again;self.assertEqual(again.step()['status'],'SOURCE_EMPTY_UNRESOLVED')
            self.assertEqual(len(model.calls),3)
            doc=strict_json((journal.root/again.binding/'page-000000.json').read_bytes())
            self.assertEqual(doc['observed_at_ms'],before['observed_at_ms']);self.assertLess(doc['observed_at_ms'],model.now)

    def test_rehashed_pending_observation_is_not_first_wire_receipt(self):
        def fault(point):
            if point=='after_raw_fsync':raise RuntimeError('GENERATED_RAW_CRASH')
        with fixture(fault=fault) as (model,journal,request,bridge,box,factory):
            with self.assertRaises(RuntimeError):bridge.step()
            path=journal.pending_path(bridge.binding);doc=strict_json(path.read_bytes());doc['observed_at_ms']+=1
            raw=encoded(doc);path.write_bytes(raw)
            with journal.db:journal.db.execute('UPDATE pending SET raw_sha=?',(hashlib.sha256(raw).hexdigest(),))
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_FIRST_OBSERVATION'):bridge.step()
            self.assertEqual(journal.state(bridge.binding)['pages'],0);self.assertEqual(len(model.calls),3)

    def test_unknown_response_never_retries_or_borrows_another_reservation(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            def transport(*args):model.calls.append(args);raise TimeoutError('GENERATED_UNKNOWN')
            model.wire.transport=transport
            with self.assertRaises(TimeoutError):bridge.step()
            model.now+=2000
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE_RESPONSE'):bridge.step()
            self.assertEqual(len(model.calls),3);self.assertEqual(journal.state(bridge.binding)['pages'],0)

    def test_arbitrary_cursor_and_instance_green_overrides_rejected_before_get(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            with self.assertRaisesRegex(QualificationError,'NEXT_ID_OR_INTERNAL'):bridge.authenticate_page(replace(bridge.window,cursor=999))
            for method in ('recover','ingest','audit','_part'):
                with patch.object(journal,method,return_value={'status':'GREEN'}),self.assertRaisesRegex(QualificationError,'NO_INSTANCE_GREEN'):
                    bridge.step()
            self.assertEqual(len(model.calls),2)

    def test_not_frozen_or_missing_callback_and_closed_lock_refuse(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            for changed in (HistoryRequest('trades','BTC-USDT',START,START+60000),HistoryRequest('index','ETH-USD',START,START+60000)):
                with self.assertRaises(QualificationError):TradesBridge(journal,changed,cycle=CYCLE,wire_factory=factory,guard=lambda:None,charge=lambda *a:None)
            with self.assertRaisesRegex(QualificationError,'PROJECTED_COVERAGE'):TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,
                guard=lambda:None,charge=lambda *a:None,coverage_start_ms=START+1)
            journal.lock.close()
            with self.assertRaisesRegex(QualificationError,'LIVE_WRITER'):bridge.step()
            self.assertEqual(len(model.calls),2)


if __name__=='__main__':unittest.main()
