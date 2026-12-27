"""Synthetic public snapshots only; fixtures do not qualify production data."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from loaders.okx_venue import (CONTRACT, DAILY_ID, DAY, METRICS, METRICS_ID, OHLCV_ID,
    CryptoOKX1m, CryptoOKXSpot1m, CryptoOKXDelivery1m, OKXFuturesMetrics5m,
    OKXDailyMatrix, expected_schema)
from storage_manifest import StorageCompatibilityError, write_release_manifest


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def bar(stamp, symbol='ETH-USDT-SWAP', market='SWAP', *, expiry=None):
    base, quote = symbol.split('-')[:2]
    return dict(time=stamp, symbol=symbol, venue='OKX', market=market, interval='1m',
        base_currency=base, quote_currency=quote, source='synthetic_fixture_only',
        source_sha256='1'*64, known_time_basis='MODELED_CLOSED_BAR_NOT_OBSERVED_PUBLICATION',
        ingested_at=stamp+120_000, known_from_ms=stamp+60_000, expiry_ms=expiry,
        quality_flags=['SYNTHETIC_NOT_PRODUCTION'], open=Decimal('3000.1'), high=Decimal('3002'),
        low=Decimal('2999'), close=Decimal('3001.2'), volume=Decimal('2.25'),
        quote_volume=Decimal('6751.125'), volume_native=Decimal('225') if market != 'SPOT' else Decimal('2.25'),
        volume_ccy=Decimal('2.25'), volume_unit=base, quote_volume_unit=quote,
        volume_native_unit='CONTRACTS' if market != 'SPOT' else base,
        contract_type={'SPOT': 'SPOT', 'SWAP': 'PERPETUAL', 'FUTURES': 'DELIVERY'}[market],
        number_of_trades=None, taker_buy_base_volume=None, taker_buy_quote_volume=None)


class VenueReaderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def publish(self, series, *, dataset=OHLCV_ID, kind='bars', scale=24, membership=()):
        """Create accepted-looking SYNTHETIC metadata through the real gate."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        folder = self.root/'_primus_metadata/okx_venue'/dataset
        folder.mkdir(parents=True)
        index = folder/'index.sqlite'
        with sqlite3.connect(index) as db:
            db.executescript('''CREATE TABLE series(id INTEGER PRIMARY KEY,market TEXT,instrument TEXT,
                kind TEXT,interval TEXT,rows INTEGER,first_ms INTEGER,last_ms INTEGER,base TEXT,
                quote TEXT,expiry_ms INTEGER,source_complete INTEGER,source_disposition TEXT);
                CREATE UNIQUE INDEX series_identity ON series(market,instrument,kind,interval);
                CREATE TABLE parts(series_id INTEGER,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER,
                first_ms INTEGER,last_ms INTEGER);
                CREATE INDEX part_range ON parts(series_id,last_ms,first_ms);
                CREATE TABLE coverage(series_id INTEGER,start_ms INTEGER,end_ms INTEGER,
                expected INTEGER,observed INTEGER,missing INTEGER);
                CREATE TABLE universe(preset TEXT,effective_from_ms INTEGER,effective_to_ms INTEGER,
                instrument TEXT,ranking_day_ms INTEGER,proof_verified INTEGER);''')
            for number, groups in enumerate(series, 1):
                flat = [row for group in groups for row in group]
                first = flat[0]
                db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (number, first['market'], first['symbol'], kind, first['interval'], len(flat),
                     flat[0]['time'], flat[-1]['time'], first['base_currency'], first['quote_currency'],
                     first['expiry_ms'], 0, 'SYNTHETIC_PARTIAL_SOURCE_NOT_FULL_HISTORY'))
                for ordinal, rows in enumerate(groups):
                    relative = f'crypto/okx/{"metrics" if kind == "metrics" else "ohlcv"}/{dataset}/part-{number}-{ordinal}.parquet'
                    path = self.root/relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    pq.write_table(pa.Table.from_pylist(rows, schema=expected_schema(kind, scale)),
                                   path, compression='zstd', row_group_size=4096)
                    db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                        (number, relative, digest(path), path.stat().st_size, len(rows), rows[0]['time'], rows[-1]['time']))
                db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                           (number, flat[0]['time'], flat[-1]['time']+60_000, len(flat), len(flat), 0))
            db.executemany('INSERT INTO universe VALUES(?,?,?,?,?,?)', membership)
        report = dict(contract=CONTRACT, dataset_id=dataset, status='ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
            source_proof_verified=True, consumer_released=True, amount_scale=scale,
            quality={'synthetic_fixture_only': True, 'source_history_complete': False},
            index=dict(path=str(index.relative_to(self.root)), sha256=digest(index), bytes=index.stat().st_size))
        descriptor = folder/'release.json'
        descriptor.write_text(json.dumps(report))
        entry = dict(dataset_id=dataset, canonical_schema_version='synthetic-v1', partition_layout_version='v1',
            supported_loader_contract_versions=[CONTRACT], source_report_reference='synthetic-only',
            release_index_reference=dict(path=str(descriptor.relative_to(self.root)), sha256=digest(descriptor)))
        manifest = dict(schema_version=1, environment_id='synthetic-only', created_at='2026-11-13',
            source_inventory_reference='synthetic-only', status='pass', git=dict(commit='test', tag='test'),
            build={key: 'test' for key in ('collector_image', 'python_base_image', 'python', 'duckdb', 'pyarrow')},
            storage=dict(supported_loader_contract_versions=[CONTRACT], schema_migration_policy='fail',
                         incompatible_reader_policy='fail'), datasets=[entry])
        write_release_manifest(self.root, manifest)
        return descriptor, report

    def simple(self, **kwargs):
        self.publish([[[bar(0), bar(60_000)], [bar(120_000)]]], **kwargs)
        return CryptoOKX1m(storage_root=self.root)

    def test_unreleased_manifest_and_private_state_are_not_fallbacks(self):
        from storage_manifest import StorageManifestError
        (self.root/'state').mkdir()
        with self.assertRaises(StorageManifestError):
            CryptoOKX1m(storage_root=self.root)
        self.simple()
        with self.assertRaises(StorageCompatibilityError):
            OKXFuturesMetrics5m(storage_root=self.root)

    def test_product_default_discovery_is_isolated(self):
        self.publish([[[bar(0)]], [[bar(0, 'ETH-USDT', 'SPOT')]],
                      [[bar(0, 'ETH-USD-261225', 'FUTURES', expiry=DAY)]]])
        self.assertEqual(CryptoOKX1m(storage_root=self.root).symbols(), ['ETH-USDT-SWAP'])
        self.assertEqual(CryptoOKXSpot1m(storage_root=self.root).symbols(), ['ETH-USDT'])
        self.assertEqual(CryptoOKXDelivery1m(storage_root=self.root).symbols(), ['ETH-USD-261225'])
        with self.assertRaisesRegex(ValueError, 'product mismatch'):
            CryptoOKX1m(storage_root=self.root).coverage('ETHUSDT')

    def test_owned_exact_decimal_half_open_pages_and_cursor(self):
        reader = self.simple()
        query = dict(start_ms=0, end_ms=120_000, max_rows=1, max_bytes=65536)
        first = reader.page('ETH-USDT-SWAP', **query)
        second = reader.page('ETH-USDT-SWAP', **query, cursor=first['cursor'])
        self.assertEqual(first['table']['time'].to_pylist(), [0])
        self.assertEqual(second['table']['time'].to_pylist(), [60_000])
        self.assertEqual(first['table']['volume'][0].as_py(), Decimal('2.25'))
        self.assertIsNone(second['cursor'])
        self.assertLessEqual(first['bytes'], 65536)
        with self.assertRaisesRegex(ValueError, 'cursor'):
            reader.page('ETH-USDT-SWAP', **dict(query, end_ms=180_000), cursor=first['cursor'])
        with self.assertRaisesRegex(ValueError, 'cursor'):
            reader.page('ETH-USDT-SWAP', **query, columns=['time'], cursor=first['cursor'])

    def test_checksum_and_index_changes_fail_closed(self):
        reader = self.simple()
        path = next((self.root/'crypto').rglob('*.parquet'))
        path.write_bytes(path.read_bytes()+b'bad')
        with self.assertRaisesRegex(ValueError, 'SHA'):
            reader.page('ETH-USDT-SWAP', start_ms=0, end_ms=180_000)
        reader.index.write_bytes(reader.index.read_bytes()+b'changed')
        with self.assertRaisesRegex(ValueError, 'index changed'):
            reader.coverage('ETH-USDT-SWAP')

    def test_public_symlink_is_refused(self):
        reader = self.simple()
        part = next((self.root/'crypto').rglob('*.parquet'))
        actual = part.with_suffix('.retained')
        part.rename(actual)
        part.symlink_to(actual.name)
        with self.assertRaisesRegex(ValueError, 'symlink'):
            reader.page('ETH-USDT-SWAP', start_ms=0, end_ms=180_000)

    def test_pandas_call_style_dates_base_quote_volume_and_float_view(self):
        reader = self.simple()
        frame = reader.load('ETH-USDT-SWAP', start_date='1970-01-01', end_date='1970-01-01 00:01', columns='full')
        self.assertEqual(len(frame), 2)
        self.assertIsNone(frame.time.dt.tz)
        self.assertEqual(frame['volume'].tolist(), [2.25, 2.25])
        self.assertEqual(frame['quote_volume'].tolist(), [6751.125, 6751.125])
        self.assertEqual(frame['volume_native_unit'].tolist(), ['CONTRACTS']*2)
        self.assertIn('FLOAT_COMPATIBILITY', frame.attrs['numeric_view'])

    def test_resample_sums_base_and_quote_across_part_boundaries(self):
        reader = self.simple()
        result = reader.load_resampled('ETH-USDT-SWAP', timeframe='5m', columns='full')
        self.assertEqual(result['volume'].tolist(), [6.75])
        self.assertEqual(result['quote_volume'].tolist(), [20253.375])
        self.assertEqual(result['open'].tolist(), [3000.1])
        self.assertEqual(result['close'].tolist(), [3001.2])
        self.assertEqual(result['observed_bars'].tolist(), [3])
        self.assertEqual(result['quality_flags'][0], ['RESAMPLED_PARTIAL_OR_GAPPED_BUCKET'])
        self.assertEqual(len(reader.load_resampled('ETH-USDT-SWAP', timeframe='1min')), 3)

    def test_resample_merges_one_bucket_across_arrow_pages(self):
        reader = self.simple()
        original = reader.page
        def small(*args, **kwargs):
            kwargs['max_rows'] = 1
            return original(*args, **kwargs)
        with patch.object(reader, 'page', side_effect=small):
            result = reader.load_resampled('ETH-USDT-SWAP', '5m', columns='full')
        self.assertEqual(result['volume'].tolist(), [6.75])
        self.assertEqual(result['observed_bars'].tolist(), [3])

    def test_materialization_and_ambiguous_timeframe_refused(self):
        reader = self.simple()
        with self.assertRaisesRegex(ValueError, 'materialization cap'):
            reader.load('ETH-USDT-SWAP', max_rows=2)
        with self.assertRaises(ValueError):
            reader.load_resampled('ETH-USDT-SWAP', '1M')
        with self.assertRaises(ValueError):
            reader.page('ETH-USDT-SWAP', start_ms=True, end_ms=10)

    def test_unsupported_taker_fields_and_unit_drift_not_hidden_by_check_false(self):
        row = bar(0)
        row['volume'] = Decimal('225')
        self.publish([[[row]]])
        reader = CryptoOKX1m(storage_root=self.root)
        with self.assertRaisesRegex(ValueError, 'units'):
            reader.load('ETH-USDT-SWAP', check_val=False)

    def test_metrics_preserve_null_and_native_population(self):
        row = bar(0)
        row.update(interval='5m', metric_definition='OKX_NATIVE_NOT_BINANCE_POPULATION',
                   open_interest_unit='ETH', open_interest_value_unit='USD')
        row.update({key: None for key in METRICS})
        row.update(sum_open_interest=Decimal('123.456'), sum_open_interest_value=Decimal('300000'),
                   open_interest_contracts=Decimal('12345.6'), count_long_short_ratio=Decimal('1.05'))
        self.publish([[[row]]], dataset=METRICS_ID, kind='metrics')
        reader = OKXFuturesMetrics5m(storage_root=self.root)
        exact = reader.page('ETH-USDT-SWAP', start_ms=0, end_ms=300_000)['table']
        self.assertEqual(exact['sum_open_interest'][0].as_py(), Decimal('123.456'))
        self.assertIsNone(exact['sum_taker_long_short_vol_ratio'][0].as_py())
        frame = reader.load('ETH-USDT-SWAP')
        self.assertTrue(frame['sum_taker_long_short_vol_ratio'].isna().all())
        self.assertFalse(reader.coverage('ETH-USDT-SWAP')['source_history_complete'])

    def daily(self, *, proof=1, ranking=0):
        rows = [bar(DAY), bar(2*DAY)]
        for row in rows:
            row.update(interval='1Dutc', known_from_ms=row['time']+DAY, ingested_at=row['time']+2*DAY)
        membership = [('top25_usdt_swap_previous_close', DAY, 2*DAY, 'ETH-USDT-SWAP', ranking, proof),
                      ('top25_usdt_swap_previous_close', 2*DAY, 3*DAY, 'ETH-USDT-SWAP', DAY, proof)]
        self.publish([[rows]], dataset=DAILY_ID, scale=18, membership=membership)
        return OKXDailyMatrix(storage_root=self.root)

    def test_daily_six_features_matrix_and_causal_universe(self):
        reader = self.daily()
        frame = reader.load('quote_volume', universe='top25_usdt_swap_previous_close')
        self.assertEqual(frame['ETH-USDT-SWAP'].tolist(), [6751.125]*2)
        self.assertTrue(frame.attrs['historical_membership_claim'])
        self.assertEqual(set(reader.load_features(['close', 'quote_volume'])), {'close', 'quote_volume'})

    def test_current_membership_and_same_day_rank_fail_closed(self):
        reader = self.daily(proof=0)
        with self.assertRaisesRegex(ValueError, 'PIT'):
            reader.load('close', universe='top25_usdt_swap_previous_close')
        frame = reader.load('close', universe='top25_usdt_swap_previous_close', strict_pit=False)
        self.assertFalse(frame.attrs['historical_membership_claim'])

    def test_same_day_rank_is_not_causal_even_in_non_strict_mode(self):
        reader = self.daily(ranking=DAY)
        with self.assertRaisesRegex(ValueError, 'causal'):
            reader.load('close', universe='top25_usdt_swap_previous_close', strict_pit=False)

    def test_iter_batches_projection_and_exact_profile_are_bounded(self):
        reader = self.simple()
        batches = list(reader.iter_batches('ETH-USDT-SWAP', start_ms=0, end_ms=180_000,
            max_rows=1, max_bytes=65536, columns=['time', 'volume', 'quote_volume']))
        self.assertEqual([b.num_rows for b in batches], [1, 1, 1])
        self.assertEqual(batches[0].schema.names, ['time', 'volume', 'quote_volume'])
        self.assertEqual(str(batches[0].schema.field('volume').type), 'decimal128(38, 24)')

    def test_reader_source_has_no_collector_network_or_private_shortcut(self):
        import inspect
        import loaders.okx_venue as module
        source = inspect.getsource(module)
        self.assertNotIn('from collectors', source)
        self.assertNotIn('import requests', source)
        self.assertNotIn('os.getenv(\'DATA_ROOT\'', source)


if __name__ == '__main__':
    unittest.main()
