"""Generated actual Arrow parts; matching admitted native harness ONLY.

No network or real market/runtime data. These are not full F4 gate evidence.
"""
from decimal import Decimal
import hashlib
import sys
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot import liquidity
from collectors.okx.liquidity_pilot.liquidity import encoded, atomic
from tests.test_okx_finish_f4_nitro import generated


def materialize(model):
    # Preserve the ORIGINAL pilot's standalone import, without source changes.
    with patch.dict(sys.modules,{'liquidity':liquidity}):
        from collectors.okx.liquidity_pilot.liquidity_parquet import compact_once
    for _ in range(3):
        if not compact_once(model.store,model.guard,force=True):return
    raise AssertionError('generated two daily parts must drain in <=2 calls')


class NativeNitroBridgeTests(unittest.TestCase):
    def test_original_native_writer_all_typed_values_parts_and_first_receipts(self):
        with generated() as model:
            model.bridge.capture(model.window);materialize(model)
            before=model.store.db.total_changes;meter=model.meter._finite(model.now)
            report=model.bridge.audit_source(native=True)
            self.assertTrue(report['source_qualified_for_this_window'])
            self.assertTrue(report['original_first_observations_preserved'])
            self.assertEqual(report['typed_part_rows'],2)
            self.assertFalse(report['consumer_released']);self.assertFalse(report['source_history_complete'])
            self.assertEqual(len(model.calls),1);self.assertEqual(model.meter._finite(model.now),meter)
            self.assertEqual(model.store.db.total_changes,before)

    def test_rehashed_part_typed_value_counterfeit_fails_original_projection_checks(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with generated() as model:
            model.bridge.capture(model.window);materialize(model)
            relative,receipt=model.store.db.execute('SELECT path,receipt FROM parts ORDER BY path LIMIT 1').fetchone()
            path=model.store.root/relative;table=pq.ParquetFile(path).read(use_threads=False)
            index=table.schema.get_field_index('open')
            table=table.set_column(index,table.schema.field(index),pa.array([Decimal('9')],type=pa.decimal128(38,18)))
            pq.write_table(table,path,compression='zstd')
            document=liquidity.json.loads(receipt);raw=path.read_bytes()
            document['sha256']=hashlib.sha256(raw).hexdigest();document['bytes']=len(raw)
            atomic(path.with_suffix('.receipt.json'),encoded(document))
            with model.store.db:
                model.store.db.execute('UPDATE parts SET sha=?,bytes=?,receipt=? WHERE path=?',
                    (document['sha256'],len(raw),encoded(document),relative))
            with self.assertRaises((ValueError,QualificationError)):
                model.bridge.audit_source(native=True)
            self.assertEqual(len(model.calls),1)

    def test_original_fsynced_part_receipt_is_required_not_database_claim_alone(self):
        with generated() as model:
            model.bridge.capture(model.window);materialize(model)
            relative=model.store.db.execute('SELECT path FROM parts ORDER BY path LIMIT 1').fetchone()[0]
            atomic((model.store.root/relative).with_suffix('.receipt.json'),b'{}')
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_FSYNCED_PART_RECEIPT_BYTES'):
                model.bridge.audit_source(native=True)


if __name__=='__main__':unittest.main()
