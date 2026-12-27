"""Native Arrow24 regression: cosmetic LIST labels never mask real drift."""
from decimal import Decimal
import unittest
import pyarrow as pa
import pyarrow.parquet as pq
from tools.okx_overnight.f3_nested_codec import exact_roundtrip,codec_fixture

class CodecTests(unittest.TestCase):
    def table(self):
        schema=pa.schema([pa.field('bids',pa.list_(pa.struct([
            pa.field('price',pa.decimal128(38,18)),pa.field('quantity',pa.int64())])))],
            metadata={b'quantity_unit':b'CONTRACTS'})
        return pa.Table.from_pylist([{'bids':[{'price':Decimal('1.000000000000000001'),'quantity':2}]}],schema=schema)

    def test_actual_production_numeric_and_quote_fixture(self):
        self.assertEqual(codec_fixture()['tables'],2)

    def test_compliant_list_renaming_is_not_value_corruption(self):
        expected=self.table();sink=pa.BufferOutputStream();pq.write_table(expected,sink,compression='zstd')
        actual=pq.read_table(pa.BufferReader(sink.getvalue()),use_threads=False)
        self.assertFalse(actual.equals(expected,check_metadata=True))
        self.assertTrue(exact_roundtrip(expected,actual))

    def test_metadata_drift_is_rejected(self):
        value=self.table()
        with self.assertRaises(ValueError):exact_roundtrip(value,value.replace_schema_metadata({b'quantity_unit':b'BASE'}))

    def test_native_quantity_change_is_rejected(self):
        value=self.table();rows=value.to_pylist();rows[0]['bids'][0]['quantity']=3
        with self.assertRaises(ValueError):exact_roundtrip(value,pa.Table.from_pylist(rows,schema=value.schema))

    def test_decimal_last_digit_change_is_rejected(self):
        value=self.table();rows=value.to_pylist();rows[0]['bids'][0]['price']+=Decimal('0.000000000000000001')
        with self.assertRaises(ValueError):exact_roundtrip(value,pa.Table.from_pylist(rows,schema=value.schema))

    def test_top_level_name_change_is_rejected(self):
        value=self.table()
        with self.assertRaises(ValueError):exact_roundtrip(value,value.rename_columns(['asks']))

    def test_nullability_change_is_rejected(self):
        value=self.table();schema=pa.schema([pa.field('bids',value.schema[0].type,nullable=False)],metadata=value.schema.metadata)
        with self.assertRaises(ValueError):exact_roundtrip(value,value.cast(schema))

    def test_nested_struct_name_change_is_rejected(self):
        value=self.table();schema=pa.schema([('bids',pa.list_(pa.struct([
            ('price',pa.decimal128(38,18)),('size',pa.int64())])))],metadata=value.schema.metadata)
        altered=pa.Table.from_pylist([{'bids':[{'price':Decimal('1.000000000000000001'),'size':2}]}],schema=schema)
        with self.assertRaises(ValueError):exact_roundtrip(value,altered)

if __name__=='__main__':unittest.main()
