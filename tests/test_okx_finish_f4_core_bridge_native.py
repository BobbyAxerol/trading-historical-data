"""Matching admitted native slot ONLY; generated transport/temp journals.

Native source/readback wiring is not full grid/current/public/worker/kernel/
actual provider/user/scheduled commissioning or a release certificate.
"""
from decimal import Decimal
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge
from tools.okx_overnight.n04_plan import REST_SCOPE
from tests.test_okx_finish_f4_acceptance import CYCLE,START
from tests.test_okx_finish_f4_core_bridge import fixture


def source(kind,identity):
    if kind=='funding':return dict(instId=identity,fundingTime=str(START),
        realizedRate='0.000000000000000000000001',fundingRate='0.0002')
    if kind=='borrow':return dict(ccy=identity,ts=str(START),rate='0.000000000000000000000001',lendingRate='0.001')
    result=[str(START),'3000','3002','2999','3001']
    if kind=='bars':result+=['0.0060349999999999996','0.0060349999999999996','0.01']
    return result+['1']


class NativeCoreBridgeTests(unittest.TestCase):
    def test_original_all_eleven_native_profiles_keep_first_wire_observation_and_exact_values(self):
        import pyarrow.parquet as pq
        for kind,identity in REST_SCOPE:
            with self.subTest(kind=kind,identity=identity),fixture(kind,identity) as (model,wire,journal,request,bridge,binding,get):
                model.body=json.dumps(dict(code='0',data=[source(kind,identity)])).encode()
                value=get();observed=value['receipt']['observed_at_ms'];model.now+=2000
                bridge.journal.ingest(binding,value['rows'],observed_ms=model.now)
                report=bridge.journal.audit(binding);self.assertEqual(report['written'],1)
                path=journal.root/binding/'page-000000.parquet';table=pq.ParquetFile(path).read(use_threads=False)
                row=table.to_pylist()[0];self.assertEqual(row['observed_at_ms'],observed)
                self.assertLess(observed,model.now);self.assertEqual(len(model.calls),3)
                if kind=='bars':
                    self.assertEqual(row['volume'],Decimal('0.0060349999999999996'))
                    self.assertEqual(table.schema.field('volume').type.scale,24)
                elif kind in {'borrow','funding'}:self.assertEqual(row['native_rate'],Decimal('1e-24'))
                else:self.assertEqual(table.schema.field('open').type.scale,18)

    def test_actual_orphan_typed_part_is_reused_after_crash_without_get_or_new_observation(self):
        def fault(point):
            if point=='after_part_fsync':raise RuntimeError('GENERATED_PART_CRASH')
        with fixture('bars','BETH-ETH',fault=fault) as (model,wire,journal,request,bridge,binding,get):
            model.body=json.dumps(dict(code='0',data=[source('bars','BETH-ETH')])).encode();value=get()
            with self.assertRaisesRegex(RuntimeError,'GENERATED_PART_CRASH'):
                bridge.journal.ingest(binding,value['rows'],observed_ms=model.now+2000)
            path=journal.root/binding/'page-000000.parquet';inode=path.stat().st_ino
            journal.fault=lambda point:None;model.now+=2000
            again=Bridge(journal,request,wire=wire,cycle=CYCLE,guard=lambda:None,charge=lambda *a:None)
            again.journal.window(request,capture_id=CYCLE);again.journal.recover(binding)
            self.assertEqual(again.journal.audit(binding)['written'],1)
            self.assertEqual(path.stat().st_ino,inode);self.assertEqual(len(model.calls),3)

    def test_rehashed_native_part_change_is_not_accepted_by_original_value_auditor(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            model.body=json.dumps(dict(code='0',data=[source('index','ETH-USD')])).encode();value=get()
            bridge.journal.ingest(binding,value['rows'],observed_ms=model.now)
            path=journal.root/binding/'page-000000.parquet';table=pq.ParquetFile(path).read(use_threads=False)
            field=table.schema.get_field_index('close');column=table['close'].to_pylist();column[0]+=Decimal('.01')
            changed=table.set_column(field,table.schema.field(field),pa.array(column,type=table.schema.field(field).type))
            pq.write_table(changed,path,compression='zstd',row_group_size=4096)
            with journal.db:journal.db.execute('UPDATE pages SET part_sha=?',(hashlib.sha256(path.read_bytes()).hexdigest(),))
            with self.assertRaises(QualificationError):bridge.journal.audit(binding)
            self.assertEqual(len(model.calls),3)


if __name__=='__main__':unittest.main()
