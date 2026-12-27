from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import MINUTE, Instrument
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_native_rest import MinuteRequest, NativeMinuteJournal

STAMP = 1688140800000


def request(start=STAMP, end=STAMP + 10 * MINUTE, listed_ms=None):
    return MinuteRequest('minute', asdict(Instrument('BTC-USDT-SWAP', 'SWAP', 'BTC', 'USDT',
        listed_ms=listed_ms)), start, end)


def row(stamp=STAMP):
    return [str(stamp), '30066.4', '30069', '30022.1', '30028.8', '22959', '229.59', '6897061.685', '1']


class NativeMinuteTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'journal'

    def tearDown(self):
        self.tmp.cleanup()

    def journal(self, **kwargs):
        return NativeMinuteJournal(self.root, guard=lambda: None, **kwargs)

    def ingest(self, journal, binding, rows):
        return journal.ingest(binding, encoded(dict(code='0', data=rows)), observed_ms=STAMP + 20 * MINUTE)

    def test_exact_whole_native_bar_parquet_source_and_units(self):
        import pyarrow.parquet as pq
        with self.journal() as journal:
            binding = journal.window(request())
            result = self.ingest(journal, binding, [row(STAMP + MINUTE), row()])
            self.assertEqual(result['written'], 2)
            self.assertEqual(journal.audit(binding)['rows'], 2)
            actual = pq.ParquetFile(next(self.root.rglob('*.parquet'))).read().to_pylist()[0]
            self.assertEqual(actual['open'], Decimal('30066.4'))
            self.assertEqual(actual['volume'], Decimal('229.59'))
            self.assertEqual(actual['volume_native'], Decimal('22959'))
            self.assertEqual(actual['quote_volume'], Decimal('6897061.685'))
            self.assertEqual(actual['series_kind'], 'minute')

    def test_full_three_hundred_row_native_page(self):
        with self.journal() as journal:
            binding = journal.window(request(end=STAMP + 301 * MINUTE))
            result = journal.ingest(binding, encoded(dict(code='0', data=[
                row(STAMP + i * MINUTE) for i in range(300)])), observed_ms=STAMP + 400 * MINUTE)
            self.assertEqual(result['written'], 300)
            self.assertEqual(journal.audit(binding)['rows'], 300)

    def test_pending_recovery_reuses_raw_after_crash_without_get(self):
        def fault(point):
            if point == 'after_part_fsync':
                raise RuntimeError('fixture crash')
        with self.journal(fault=fault) as journal:
            binding = journal.window(request())
            with self.assertRaises(RuntimeError):
                self.ingest(journal, binding, [row()])
            self.assertEqual(journal.state(binding)['pages'], 0)
            raw = journal.pending_path(binding).read_bytes()
        with self.journal() as journal:
            self.assertEqual(journal.recover(binding)['written'], 1)
            self.assertEqual(next(self.root.rglob('page-*.json')).read_bytes(), raw)
            self.assertEqual(journal.audit(binding)['rows'], 1)

    def test_empty_is_unresolved_not_full_history(self):
        with self.journal() as journal:
            binding = journal.window(request())
            self.assertEqual(self.ingest(journal, binding, [])['status'], 'SOURCE_EMPTY_UNRESOLVED')
            self.assertIsNone(journal.next_params(binding))

    def test_missing_native_volume_and_listing_conflicts_stop_before_cursor(self):
        for mode in ('missing', 'listed'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                with NativeMinuteJournal(Path(tmp) / 'journal', guard=lambda: None) as journal:
                    binding = journal.window(request(listed_ms=STAMP + MINUTE if mode == 'listed' else None))
                    native = row()
                    if mode == 'missing':
                        native[6] = 'None'
                    with self.assertRaises(QualificationError):
                        self.ingest(journal, binding, [native])
                    self.assertEqual(journal.state(binding)['pages'], 0)
                    self.assertIsNone(journal.state(binding)['cursor'])
                    self.assertTrue(journal.pending_path(binding).exists())

    def test_exact_overlap_dedupe_and_revision_use_existing_journal(self):
        with self.journal() as journal:
            first = journal.window(request())
            self.ingest(journal, first, [row()])
            second = journal.window(request(end=STAMP + 11 * MINUTE))
            unchanged = self.ingest(journal, second, [row()])
            self.assertEqual((unchanged['written'], unchanged['unchanged']), (0, 1))
            third = journal.window(request(end=STAMP + 12 * MINUTE))
            changed = row()
            changed[7] = '6897061.686'
            revision = self.ingest(journal, third, [changed])
            self.assertEqual((revision['written'], revision['revisions']), (1, 1))
            self.assertEqual(journal.db.execute('SELECT COUNT(*) FROM revisions').fetchone()[0], 1)

    def test_window_scope_cursor_and_daily_profile_cannot_mix(self):
        params = request().params()
        self.assertEqual(params, dict(instId='BTC-USDT-SWAP', bar='1m', limit='300',
            after=str(STAMP + 10 * MINUTE), before=str(STAMP - 1)))
        with self.assertRaises(QualificationError):
            request().params(STAMP)
        with self.journal() as journal:
            with self.assertRaises(QualificationError):
                journal.window(Request('daily', request().instrument, STAMP, STAMP + 10 * MINUTE))


if __name__ == '__main__':
    unittest.main()
