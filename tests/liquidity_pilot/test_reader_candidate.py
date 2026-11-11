"""Tiny offline codec/range fixtures, never a production release or capture."""
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'collectors/okx/liquidity_pilot'))
from liquidity import Store, base_row
from liquidity_parquet import compact_once, schema
from reader_candidate import CAPABILITY, DATASETS, PrivateLiquidityParquetReader, expected_schema


class CandidateReaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = Store(self.root, {'test': 'offline-only'})
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.store.db.close)
        self.reader = PrivateLiquidityParquetReader(self.root)

    def row(self, key, event, instrument='ETH-USDT', dataset='rfq_leg', raw='{}'):
        row = base_row(dataset, instrument, event, 1700000000000, key, '0'*64, 0)
        row.update(price='-0.000000000000000001', quantity='1.000000000000000001', raw_json=raw)
        return row

    def save(self, rows):
        self.store.commit(rows)
        while compact_once(self.store, lambda: None, force=True):
            pass

    def page(self, **kwargs):
        args = dict(dataset='rfq_leg', instrument='ETH-USDT', start_ms=100, end_ms=1000)
        args.update(kwargs)
        return self.reader.page(**args)

    def test_schema_matches_existing_frozen_writer(self):
        for dataset in DATASETS:
            self.assertTrue(expected_schema(dataset).equals(schema(dataset), check_metadata=True))

    def test_exact_decimal_signed_price_and_capability(self):
        self.save([self.row('a', 200)])
        p = self.page()
        value = p['table'].to_pylist()[0]
        self.assertEqual(value['price'], Decimal('-0.000000000000000001'))
        self.assertEqual(value['quantity'], Decimal('1.000000000000000001'))
        self.assertEqual(p['capability'], CAPABILITY)

    def test_chronological_not_backfill_ingest_order(self):
        self.save([self.row('z', 400), self.row('a', 200), self.row('b', 200)])
        rows, cursor = [], None
        while True:
            p = self.page(cursor=cursor, max_rows=1)
            rows.extend(p['table'].column('record_id').to_pylist())
            cursor = p['cursor']
            if cursor is None:
                break
        self.assertEqual(rows, ['a', 'b', 'z'])

    def test_half_open_range_and_explicit_instrument(self):
        self.save([self.row('first', 100), self.row('end', 1000), self.row('other', 200, 'ETH-USD-SWAP')])
        self.assertEqual(self.page()['table'].column('record_id').to_pylist(), ['first'])

    def test_cursor_bound_to_query(self):
        self.save([self.row('a', 200), self.row('b', 300)])
        p = self.page(max_rows=1)
        with self.assertRaises(ValueError):
            self.page(cursor=p['cursor'], end_ms=1100)
        with self.assertRaises(ValueError):
            self.page(cursor='W10=')

    def test_snapshot_excludes_new_older_backfill(self):
        self.save([self.row('a', 200), self.row('b', 400)])
        p = self.page(max_rows=1)
        self.save([self.row('late', 300)])
        second = self.page(cursor=p['cursor'])
        self.assertEqual(second['table'].column('record_id').to_pylist(), ['b'])
        self.assertEqual(self.page()['table'].column('record_id').to_pylist(), ['a', 'late', 'b'])

    def test_snapshot_excludes_late_materialization_of_old_row(self):
        self.save([self.row('a', 200), self.row('b', 400)])
        self.store.commit([self.row('pending', 300)])
        p = self.page(max_rows=1)
        while compact_once(self.store, lambda: None, force=True):
            pass
        second = self.page(cursor=p['cursor'])
        self.assertEqual(second['table'].column('record_id').to_pylist(), ['b'])

    def test_checksum_corruption_is_not_ignored(self):
        self.save([self.row('a', 200)])
        path = self.root/self.store.db.execute('SELECT path FROM parts').fetchone()[0]
        with path.open('r+b') as f:
            f.seek(20)
            byte = f.read(1)
            f.seek(20)
            f.write(bytes([byte[0] ^ 1]))
        with self.assertRaisesRegex(ValueError, 'SHA256'):
            self.page()

    def test_row_and_byte_bounds(self):
        for args in ({'max_rows': 0}, {'max_rows': True}, {'max_rows': 4097}, {'max_bytes': 0}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                self.page(**args)
        self.save([self.row('big', 200, raw='x'*300000)])
        with self.assertRaisesRegex(ValueError, 'source record'):
            self.page(max_bytes=256*1024)

    def test_candle_timeframe_explicit(self):
        row = self.row('bar', 200, dataset='nitro_candle')
        row['bar'] = '1m'
        self.save([row])
        with self.assertRaises(ValueError):
            self.page(dataset='nitro_candle')
        self.assertEqual(self.page(dataset='nitro_candle', bar='1m')['rows'], 1)
        self.assertEqual(self.page(dataset='nitro_candle', bar='1Dutc')['rows'], 0)

    def test_unsupported_sample_and_sql_dataset_refused(self):
        for dataset in ('nitro_sample_book_l5', "rfq_leg' OR 1=1"):
            with self.assertRaises(ValueError):
                self.page(dataset=dataset)

    def test_missing_root_never_created(self):
        p = self.root/'nonexistent'
        with self.assertRaises(FileNotFoundError):
            PrivateLiquidityParquetReader(p)
        self.assertFalse(p.exists())

    def test_reader_does_not_mutate_accounting(self):
        self.save([self.row('a', 200)])
        before = {p.name: p.read_bytes() for p in (self.root/'ledger.sqlite', self.root/'ledger.sqlite-wal') if p.exists()}
        self.page()
        after = {p.name: p.read_bytes() for p in (self.root/'ledger.sqlite', self.root/'ledger.sqlite-wal') if p.exists()}
        self.assertEqual(before, after)


if __name__ == '__main__':
    unittest.main()
