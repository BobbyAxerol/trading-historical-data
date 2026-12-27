"""Matching admitted native image ONLY; generated wire, original temp journals.

No provider capture, real users, published overlap, actual scheduled cycle or
commissioning is exercised. Source-preparation admission does NOT run these.
"""
from decimal import Decimal
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_operations import CycleLimits
from tools.okx_overnight import f_finish_f4_core_acceptance as a,n04_cycle
from tools.okx_overnight.n04_plan import REST_SCOPE
from tests.test_okx_finish_f4_acceptance import CYCLE
from tests.test_okx_finish_f4_core_bridge import fixture
from tests.test_okx_finish_f4_core_acceptance import source


def capture(kind,identity,model,bridge,request):
    minute=kind in {'bars','mark','index'}
    stamps=range(request.start_ms,request.end_ms,60000) if minute else (request.start_ms,)
    model.body=json.dumps(dict(code='0',data=[source(kind,identity,t) for t in reversed(list(stamps))])).encode()
    limits=CycleLimits(3,6*1024**2,model.now+60000)
    n04_cycle.stage(bridge.journal,request,cycle_id=CYCLE,limits=limits,wire=bridge.wire,
        guard=lambda:None,emit=lambda value:None,now_ms=lambda:model.now,sleep=lambda seconds:None)
    return limits


class NativeCoreAcceptanceTests(unittest.TestCase):
    def test_all_eleven_original_native_profiles_raw_current_and_first_wire_observation(self):
        for kind,identity in REST_SCOPE:
            with self.subTest(kind=kind,identity=identity),fixture(kind,identity) as (
                    model,wire,journal,request,bridge,binding,get):
                limits=capture(kind,identity,model,bridge,request);before=journal.db.total_changes
                value=bridge.audit_source(limits=limits)
                self.assertEqual(len(value['rows']),8 if kind in {'bars','mark','index'} else 1)
                self.assertEqual(journal.db.total_changes,before);self.assertEqual(len(model.calls),3)
                self.assertFalse(value['report']['physical_native_audit_required'])
                self.assertFalse(value['report']['actual_wire_receipt_join_required'])
                self.assertFalse(value['report']['consumer_released'])

    def test_legacy_audit_self_consistent_rehashed_typed_observation_is_rejected(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            limits=capture('index','ETH-USD',model,bridge,request)
            path=journal.root/binding/'page-000000.parquet'
            table=pq.ParquetFile(path).read(use_threads=False);i=table.schema.get_field_index('observed_at_ms')
            values=table['observed_at_ms'].to_pylist();values[0]+=1000
            table=table.set_column(i,table.schema.field(i),pa.array(values,type=pa.int64()))
            pq.write_table(table,path,compression='zstd',row_group_size=4096)
            with journal.db:journal.db.execute('UPDATE pages SET part_sha=?',(hashlib.sha256(path.read_bytes()).hexdigest(),))
            self.assertEqual(type(journal).audit(journal,binding)['written'],8)
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_RAW_OBSERVATION'):
                a.audit_core(bridge,limits=limits,guard=lambda:None,charge=lambda *v:None)
            self.assertEqual(len(model.calls),3)

    def test_rehashed_native_economic_change_cannot_become_source_acceptance(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with fixture('bars','BETH-ETH') as (model,wire,journal,request,bridge,binding,get):
            limits=capture('bars','BETH-ETH',model,bridge,request)
            path=journal.root/binding/'page-000000.parquet';table=pq.ParquetFile(path).read(use_threads=False)
            i=table.schema.get_field_index('close');values=table['close'].to_pylist();values[0]+=Decimal('.01')
            table=table.set_column(i,table.schema.field(i),pa.array(values,type=table.schema.field(i).type))
            pq.write_table(table,path,compression='zstd',row_group_size=4096)
            with journal.db:journal.db.execute('UPDATE pages SET part_sha=?',(hashlib.sha256(path.read_bytes()).hexdigest(),))
            with self.assertRaisesRegex(QualificationError,'EXACT_TYPED_VALUES'):
                a.audit_core(bridge,limits=limits,guard=lambda:None,charge=lambda *v:None)


if __name__=='__main__':unittest.main()
