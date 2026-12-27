"""Synthetic canonical adapter regressions; never production acceptance."""
from decimal import Decimal
import hashlib
from pathlib import Path
import tempfile
import unittest

from collectors.okx.venue_journal import encoded
from loaders.okx_venue import DAILY_ID, METRICS_ID, OHLCV_ID
from tests.test_okx_venue_reader import bar
from tools.okx_overnight import night_n2_release_data as data


class ReleaseAdapter(unittest.TestCase):
    def test_bar_maps_only_dimensions_no_quantity_conversion(self):
        original = bar(0)
        original.pop('base_currency')
        actual = data.bar_projection(original)
        self.assertEqual(actual['base_currency'], 'ETH')
        self.assertEqual(actual['volume_native'], Decimal('225'))
        self.assertEqual(actual['volume'], Decimal('2.25'))
        data.validate_row(actual, 'bars')
        original['volume'] = original['volume_native']
        with self.assertRaisesRegex(ValueError, 'units'):
            data.validate_row(data.bar_projection(original), 'bars')

    def test_one_series_has_exact_public_profile_and_readback(self):
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); (root/data.prefix(OHLCV_ID)).mkdir(parents=True)
            db = data.create_index(root/data.prefix(OHLCV_ID)/'index.sqlite')
            self.addCleanup(db.close)
            rows = [data.bar_projection(bar(0)), data.bar_projection(bar(120000))]
            report, paths = data.write_series(root, db, OHLCV_ID, 1, rows, 'PARTIAL_TEST_ONLY',
                guard=lambda: None, charge=lambda count: None)
            self.assertEqual(report['internal_missing'], 1)
            self.assertEqual(pq.read_table(paths[0])['volume_native'].to_pylist(), [Decimal(225)]*2)
            self.assertEqual(db.execute('SELECT source_complete FROM series').fetchone(), (0,))

    def test_duplicate_or_product_mutation_is_fatal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); (root/data.prefix(OHLCV_ID)).mkdir(parents=True)
            db = data.create_index(root/data.prefix(OHLCV_ID)/'index.sqlite')
            self.addCleanup(db.close)
            with self.assertRaisesRegex(RuntimeError, 'UNIQUE_TIMES'):
                data.write_series(root, db, OHLCV_ID, 1, [bar(0), bar(0)], 'TEST',
                    guard=lambda: None, charge=lambda count: None)

    def test_native_metric_join_retains_hash_addressed_feature_lineage(self):
        # Fixture helper signatures vary by family; use the provider's exact
        # normalized OI/ratio API instead of hand-inventing population fields.
        from collectors.okx.venue_bars import Instrument, normalize_open_interest, normalize_ratio
        instrument = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')
        common = dict(period='5m', observed_ms=600000, source_sha256='1'*64)
        oi = normalize_open_interest(['300000', '10', '1', '3000'], instrument, **common)
        oi['series_kind'] = 'open_interest'
        ratio = normalize_ratio(['300000', '1.05'], instrument, kind='account_long_short', **common)
        ratio['series_kind'] = 'account_long_short'
        rows, lineage = data.metrics_projection([oi, ratio])
        self.assertEqual(len(rows), 1); row = rows[0]
        data.validate_row(row, 'metrics')
        self.assertEqual(row['sum_open_interest'], Decimal('1'))
        self.assertIsNone(row['sum_taker_long_short_vol_ratio'])
        self.assertEqual(row['count_long_short_ratio'], Decimal('1.05'))
        self.assertEqual(row['source_sha256'], hashlib.sha256(encoded(lineage[0]['lineage'])).hexdigest())
        self.assertEqual(lineage[0]['lineage']['feature_sources']['count_long_short_ratio']['source_sha256'], '1'*64)
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_METRIC'):
            data.metrics_projection([oi, oi])


if __name__ == '__main__': unittest.main()
