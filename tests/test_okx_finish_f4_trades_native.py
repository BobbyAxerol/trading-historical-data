"""Matching native slot ONLY: generated source and temporary original journals.

No real provider/storage/publication/kernel/user/timer commissioning claim.
"""
from decimal import Decimal
import hashlib
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import HistoryJournal, encoded
from tools.okx_overnight.f_finish_f4_trades import TradesBridge
from tests.test_okx_finish_f4_trades import fixture, trade
from tests.test_okx_finish_f4_acceptance import START, CYCLE


class NativeTradesBridgeTests(unittest.TestCase):
    def test_two_native_id_pages_preserve_same_ms_trades_exact_profile_and_first_receipts(self):
        import pyarrow.parquet as pq
        with fixture() as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(10003,START+60000),trade(10002,START+60000)]))
            first=bridge.step();self.assertEqual(first['cursor'],'10002');self.assertEqual(first['written'],2)
            model.now+=2000
            model.body=encoded(dict(code='0',data=[trade(10001,START+60000),trade(10000,START-1)]))
            second=bridge.step();self.assertEqual(second['status'],'REQUEST_BOUNDARY_REACHED')
            before=len(model.calls);charges=model.shared.totals(model.now//86400000)
            result=bridge.audit_source();self.assertEqual(result['report']['unique_rows'],3)
            self.assertEqual([r['trade_id'] for r in result['rows']],['10001','10002','10003'])
            self.assertEqual(len(model.calls),before);self.assertEqual(model.shared.totals(model.now//86400000),charges)
            table=pq.ParquetFile(journal.root/bridge.binding/'page-000000.parquet').read(use_threads=False)
            self.assertEqual(table.schema.field('quantity').type.scale,18)
            self.assertEqual(table.to_pylist()[0]['price'],Decimal('3000.000000000000000001'))
            self.assertEqual(table.to_pylist()[0]['quantity'],Decimal('1e-18'))
            self.assertEqual(table.to_pylist()[0]['observed_at_ms'],result['report']['wire_receipts'][0]['observed_at_ms'])
            self.assertFalse(result['report']['consumer_released']);self.assertFalse(result['report']['source_history_complete'])
            self.assertEqual(len(model.calls),4)

    def test_original_typed_part_orphan_reused_without_refetch_or_new_observation(self):
        def fault(point):
            if point=='after_part_fsync':raise RuntimeError('GENERATED_PART_CRASH')
        with fixture(fault=fault) as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(10,START),trade(9,START-1)]))
            with self.assertRaisesRegex(RuntimeError,'PART_CRASH'):bridge.step()
            path=journal.root/bridge.binding/'page-000000.parquet';inode=path.stat().st_ino
            journal.fault=lambda point:None;model.now+=2000
            again=TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,guard=lambda:None,charge=lambda *a:None)
            box['bridge']=again;again.step();result=again.audit_source()
            self.assertEqual(result['report']['unique_rows'],1);self.assertEqual(path.stat().st_ino,inode)
            self.assertEqual(len(model.calls),3)

    def test_equal_boundary_and_page_cap_cannot_masquerade_as_acceptance(self):
        for stamp,status in ((START,'PAGE_COMMITTED_NOT_COMPLETE'),(START+1,'PAGE_COMMITTED_NOT_COMPLETE')):
            with self.subTest(stamp=stamp),fixture(max_pages=1) as (model,journal,request,bridge,box,factory):
                model.body=encoded(dict(code='0',data=[trade(10,stamp)]));self.assertEqual(bridge.step()['status'],status)
                before=len(model.calls);bridge.step();self.assertEqual(len(model.calls),before)
                with self.assertRaises(QualificationError):bridge.audit_source()
                self.assertEqual(len(model.calls),before)

    def test_rehashed_typed_value_mutation_is_not_accepted_by_exact_source_readback(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with fixture() as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(10,START),trade(9,START-1)]));bridge.step()
            path=journal.root/bridge.binding/'page-000000.parquet';table=pq.ParquetFile(path).read(use_threads=False)
            field=table.schema.get_field_index('price');values=table['price'].to_pylist();values[0]+=Decimal('.01')
            changed=table.set_column(field,table.schema.field(field),pa.array(values,type=table.schema.field(field).type))
            pq.write_table(changed,path,compression='zstd',row_group_size=4096)
            with journal.db:journal.db.execute('UPDATE pages SET part_sha=?',(hashlib.sha256(path.read_bytes()).hexdigest(),))
            before=len(model.calls)
            with self.assertRaisesRegex(QualificationError,'EXACT_TYPED_VALUES'):bridge.audit_source()
            self.assertEqual(len(model.calls),before)

    def test_unrepresentable_legacy_quantity_is_retained_and_never_rounded_or_committed(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(10,START,quantity='0.0000000000000000001'),trade(9,START-1)]))
            with self.assertRaisesRegex(QualificationError,'new exact precision profile'):bridge.step()
            self.assertTrue(journal.pending_path(bridge.binding).exists())
            self.assertEqual(journal.state(bridge.binding)['pages'],0);self.assertEqual(len(model.calls),3)

    def test_committed_revision_restores_shared_native_pause_after_original_cursor_crash(self):
        with fixture() as (model,journal,request,bridge,box,factory):
            old=HistoryJournal.window(journal,request,capture_id='old')
            HistoryJournal.ingest(journal,old,[trade(10,START),trade(9,START-1)],observed_ms=model.now)
            model.body=encoded(dict(code='0',data=[trade(10,START,price='3001'),trade(9,START-1)]))
            wire=bridge._wire(bridge.window);value=wire.get(*bridge.window.request())
            def fault(point):
                if point=='after_cursor_commit':raise RuntimeError('GENERATED_PROCESS_DIED_AFTER_CURSOR')
            journal.fault=fault
            # Model a process death before wrapper finally can run: use the
            # exact original commit entrypoint and the first actual wire rows.
            with self.assertRaisesRegex(RuntimeError,'PROCESS_DIED'):
                HistoryJournal.ingest(journal,bridge.binding,value['rows'],observed_ms=value['receipt']['observed_at_ms'])
            self.assertIsNone(wire.pauses.first(bridge.window.series(),now_ms=model.now))
            journal.fault=lambda point:None;model.now+=2000;before=len(model.calls)
            again=TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,guard=lambda:None,charge=lambda *a:None)
            box['bridge']=again
            with self.assertRaisesRegex(QualificationError,'REVISION_STOP_RESTORED'):again.step()
            pause=wire.pauses.first(bridge.window.series(),now_ms=model.now)
            self.assertEqual(pause['reason'],'NATIVE_SOURCE_REVISION');self.assertEqual(len(model.calls),before)
            self.assertTrue((wire.root/('f4-trade-revision-'+bridge.binding+'.json')).is_file())


if __name__=='__main__':unittest.main()
