import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest, collect
from collectors.okx.history_storage import materialize, numeric_row, schema
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_history import CONTRACT, DATASET_ID, OkxBorrowRates, OkxHistoryUnavailable
from storage_manifest import write_release_manifest
from tests.test_storage_manifest import manifest
from tests.test_okx_core_history import Client


class HistoryStorageTests(unittest.TestCase):
    def stamp(self, value):
        return dt.datetime.fromtimestamp(value/1000, dt.timezone.utc).isoformat()

    def setup_storage(self, root):
        def borrow(stamp):
            return dict(ccy='ETH', ts=str(stamp), rate='0.050000000000000000001', lendingRate='0.04')
        client = Client([[borrow(90), borrow(50)], [borrow(40), borrow(10)]])
        collect(client, HistoryRequest('borrow', 'ETH', 10, 100), root/'source',
                observed_clock=lambda: 200, guard=lambda: None)
        result = materialize(root/'source', root/'parts', guard=lambda: None)
        parts = [dict(p, path=str(Path(p['path']).relative_to(root))) for p in result['parts']]
        bundle = dict(status='PASS', contract=CONTRACT, fixture_only=True,
                      series=[dict(kind='borrow', identity='ETH', start_ms=10, end_ms=100, parts=parts,
                                   rate_role='public_borrow', native_rate_basis='ANNUAL',
                                   product_scope='public_savings_borrow_reference')])
        atomic_json(root/'bundle.json', bundle)
        release = manifest(contracts=['hmd-loader-v1', CONTRACT])
        release['datasets'].append(dict(dataset_id=DATASET_ID, canonical_schema_version='okx-history-decimal-v1',
            partition_layout_version='immutable-pages-v1', supported_loader_contract_versions=[CONTRACT],
            source_report_reference='bundle.json', release_index_reference=dict(path='bundle.json', sha256=sha(root/'bundle.json'))))
        write_release_manifest(root, release)
        return result

    def request(self):
        return dict(currencies=['ETH'], start_date=self.stamp(10), end_date=self.stamp(100),
                    rate_role='public_borrow', native_rate_basis='annual',
                    product_scope='public_savings_borrow_reference', end_exclusive=True, check_val=True)

    def test_numeric_parquet_exact_readback_and_public_reader_half_open_sorted(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result = self.setup_storage(root)
            self.assertEqual(result['rows'], 4)
            frame = OkxBorrowRates(storage_root=root).load(**self.request())
            self.assertEqual(frame['event_ts_ms'].tolist(), [10, 40, 50, 90])
            self.assertTrue(all(v == Decimal('0.050000000000000000001') for v in frame['native_rate']))
            self.assertFalse(frame['capacity_observed'].any())

    def test_duckdb_decimal_projection_and_scalar_aggregate_are_supported(self):
        import duckdb
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result = self.setup_storage(root)
            with duckdb.connect() as connection:
                connection.execute("SET memory_limit='128MB'")
                connection.execute('SET threads=1')
                row = connection.execute('SELECT count(*), min(native_rate) FROM read_parquet(?)',
                                         [[p['path'] for p in result['parts']]]).fetchone()
            self.assertEqual(row, (4, Decimal('0.050000000000000000001')))

    def test_source_or_canonical_mutation_and_outside_coverage_reject(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result = self.setup_storage(root)
            with self.assertRaises(OkxHistoryUnavailable):
                OkxBorrowRates(storage_root=root).load(**dict(self.request(), start_date=self.stamp(9)))
            path = Path(result['parts'][0]['path'])
            path.write_bytes(path.read_bytes()+b'changed')
            with self.assertRaises(OkxHistoryUnavailable):
                OkxBorrowRates(storage_root=root).load(**self.request())

    def test_unit_profile_and_precision_never_silently_coerced(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.setup_storage(root)
            with self.assertRaises(OkxHistoryUnavailable):
                OkxBorrowRates(storage_root=root).load(**dict(self.request(), native_rate_basis='hourly'))
        with self.assertRaises(QualificationError):
            numeric_row(dict(native_rate='0.0000000000000000000000001'))

    def test_new_routes_do_not_require_quantbt_or_consumer_storage_write(self):
        import data_loader
        self.assertIs(data_loader.OkxBorrowRates, OkxBorrowRates)
        self.assertTrue(all(field.type.precision <= 38 for field in schema() if str(field.type).startswith('decimal')))

    def test_legacy_router_additive_identity_and_no_implicit_truncation(self):
        import data_loader
        request = self.request()
        sentinel = object()
        with patch.object(data_loader.OkxBorrowRates, 'load', return_value=sentinel) as load:
            self.assertIs(data_loader.load_data('okx_borrow_rates', **request), sentinel)
            self.assertEqual(load.call_args.kwargs, dict(request, snapshot_id=None, columns='full'))
        with self.assertRaises(ValueError):
            data_loader.load_data('okx_borrow_rates', **request, limit=1)

    def test_exact_file_readback_does_not_inject_hive_layout_fields(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'version=v1'/'expiry.parquet'
            path.parent.mkdir()
            original = pa.table({'fixing_index_price': pa.array([Decimal('2235.7612653382866148')],
                                                               type=pa.decimal128(38,18))})
            pq.write_table(original, path)
            with pq.ParquetFile(path) as reader:
                self.assertEqual(reader.read(), original)


if __name__ == '__main__':
    unittest.main()
