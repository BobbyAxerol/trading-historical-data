"""Generated RFQ -> ORIGINAL typed Parquet, matching offline container only."""
from decimal import Decimal
import hashlib
import sys
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot import liquidity
from tests.test_okx_finish_f4_rfq import generated, package, body, START, DAY


def materialize(model):
    with patch.dict(sys.modules,{'liquidity':liquidity}):
        from collectors.okx.liquidity_pilot.liquidity_parquet import compact_once
    for _ in range(8):
        if not compact_once(model.store,model.guard,force=True):return
    raise AssertionError('generated <=4 dataset/day parts must drain within 8 calls')


class NativeRfqBridgeTests(unittest.TestCase):
    def test_original_writer_decimal128_all_legs_source_and_readonly_audit(self):
        with generated() as model:
            model.bridge.capture(model.window);materialize(model)
            before=model.store.db.total_changes;charged=model.meter._finite(model.now)
            report=model.bridge.audit_source(native=True)
            self.assertTrue(report['source_qualified_for_this_window'])
            self.assertEqual(report['typed_part_rows'],3)
            self.assertFalse(report['consumer_released']);self.assertFalse(report['source_history_complete'])
            self.assertEqual(before,model.store.db.total_changes)
            self.assertEqual(charged,model.meter._finite(model.now));self.assertEqual(len(model.calls),1)

    def test_overlap_anomaly_typed_and_preserved_never_complete_source_claim(self):
        with generated() as model:
            p=package(30,START+DAY);model.body=body(p);model.bridge.capture(model.window)
            model.body=body(p,package(29,START-1,eth=False));model.now+=1010
            model.bridge.capture(model.bridge.next_page());materialize(model)
            result=model.bridge.audit_source(native=True)
            self.assertEqual(result['rows'],4);self.assertEqual(result['typed_part_rows'],4)
            self.assertTrue(result['source_overlap_observed']);self.assertFalse(result['source_qualified_for_this_window'])

    def test_rehashed_typed_price_counterfeit_refused_not_accepted_by_metadata_hash(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with generated() as model:
            model.bridge.capture(model.window);materialize(model)
            relative,receipt=model.store.db.execute("SELECT path,receipt FROM parts WHERE path LIKE '%dataset=rfq_leg/%' LIMIT 1").fetchone()
            path=model.store.root/relative;table=pq.ParquetFile(path).read(use_threads=False)
            index=table.schema.get_field_index('price')
            table=table.set_column(index,table.schema.field(index),pa.array(
                [Decimal('999')]*len(table),type=pa.decimal128(38,18)))
            pq.write_table(table,path,compression='zstd')
            doc=liquidity.json.loads(receipt);raw=path.read_bytes()
            doc['sha256']=hashlib.sha256(raw).hexdigest();doc['bytes']=len(raw)
            liquidity.atomic(path.with_suffix('.receipt.json'),liquidity.encoded(doc))
            with model.store.db:model.store.db.execute('UPDATE parts SET sha=?,bytes=?,receipt=? WHERE path=?',
                (doc['sha256'],len(raw),liquidity.encoded(doc),relative))
            with self.assertRaises((QualificationError,ValueError)):model.bridge.audit_source(native=True)
            self.assertEqual(len(model.calls),1)


if __name__=='__main__':unittest.main()
