"""Source-only archive ledger fixtures; no worker activation or market audit."""
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.nonbook_batch import ARCHIVE_LEDGER_CACHE_KIB, encode_zip
from tests import test_okx_nonbook_batch as batch_fixture
from tests import test_okx_nonbook_archive as fixture

MIB = 1024**2


class ArchiveTransactionTests(unittest.TestCase):
    def test_exact_differential_with_revisions_across_private_shards(self):
        helper = fixture.NonbookArchiveTests()
        rows = [helper.trade(trade='9007199254740993', size='0.0060349999999999996'),
                helper.trade(trade='2'), helper.trade(trade='3'),
                helper.trade(trade='9007199254740993', price='2600'),
                helper.trade(trade='9007199254740993', size='0.0060349999999999996'),
                helper.trade(trade='2')]
        with tempfile.TemporaryDirectory() as tmp:
            _, new = batch_fixture.BatchedCodecTests().run_pair(Path(tmp), rows, group_rows=2, shard_rows=2,
                ledger_commit_mode='archive_eof')
        self.assertEqual(new['durable_part_commits'], 0)
        self.assertEqual(new['ledger_eof_commits'], 1)
        self.assertEqual(new['ledger_cache_kib'], ARCHIVE_LEDGER_CACHE_KIB)
        self.assertEqual(len(new['parts']), 3)
        self.assertEqual(new['conflicting_revision_rows'], 2)
        self.assertEqual(new['same_value_duplicate_rows'], 1)
        self.assertFalse(new['consumer_released'])

    def test_intermediate_shards_never_commit_events_or_publish_candidate(self):
        helper = fixture.NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); path, item = helper.source(root, [helper.trade(trade=str(i)) for i in range(7)])
            target = root/'new'; observations = []
            def observe(point):
                if point in {'after_part_before_archive_eof', 'before_archive_ledger_commit'}:
                    with sqlite3.connect(f'file:{target}/events.sqlite?mode=ro', uri=True) as db:
                        observations.append((point, db.execute('SELECT count(*) FROM events').fetchone()[0]))
                    self.assertFalse((target/'candidate.json').exists())
            report = encode_zip(path, item, target, fixture.TRADE,
                start_ms=fixture.STAMP, end_ms=fixture.STAMP+60000, observed_ms=fixture.OBSERVED,
                guard=lambda:None, output_cap=32*MIB, ledger_cap_bytes=4*MIB,
                group_rows=2, shard_rows=2, ledger_commit_mode='archive_eof', fault=observe)
            self.assertEqual(len(observations), 5)
            self.assertTrue(all(count == 0 for _, count in observations))
            with sqlite3.connect(target/'events.sqlite') as db:
                self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone()[0], 7)
            self.assertEqual(report['ledger_eof_commits'], 1)

    def test_crash_rolls_back_ledger_keeps_raw_and_shards_never_adopts_partial(self):
        helper = fixture.NonbookArchiveTests()
        for point in ('after_part_before_archive_eof', 'before_archive_ledger_commit',
                      'after_eof_before_file_commit'):
            with self.subTest(point=point), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp); path, item = helper.source(root, [helper.trade()])
                target = root/'new'
                def fail(actual):
                    if actual == point: raise RuntimeError('injected archive stop')
                kwargs = dict(start_ms=fixture.STAMP, end_ms=fixture.STAMP+60000,
                    observed_ms=fixture.OBSERVED, guard=lambda:None, output_cap=32*MIB,
                    ledger_cap_bytes=4*MIB, ledger_commit_mode='archive_eof')
                with self.assertRaisesRegex(RuntimeError, 'injected archive stop'):
                    encode_zip(path, item, target, fixture.TRADE, **kwargs, fault=fail)
                self.assertTrue(path.is_file()); self.assertTrue(list(target.glob('*.parquet')))
                self.assertFalse((target/'candidate.json').exists())
                with sqlite3.connect(target/'events.sqlite') as db:
                    self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone()[0],
                        int(point == 'after_eof_before_file_commit'))
                with self.assertRaisesRegex(ValueError, 'BATCH_IMMUTABLE_SOURCE_NEW_DESTINATION'):
                    encode_zip(path, item, target, fixture.TRADE, **kwargs)

    def test_unknown_transaction_mode_rejects_before_destination_creation(self):
        helper = fixture.NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); path, item = helper.source(root, [helper.trade()])
            for mode in ('OFF', 'archive', None):
                with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, 'BATCH_LEDGER_COMMIT_MODE'):
                    encode_zip(path, item, root/'new', fixture.TRADE,
                        start_ms=fixture.STAMP, end_ms=fixture.STAMP+60000,
                        observed_ms=fixture.OBSERVED, guard=lambda:None, output_cap=32*MIB,
                        ledger_cap_bytes=4*MIB, ledger_commit_mode=mode)
                self.assertFalse((root/'new').exists())

    def test_archive_transaction_preserves_other_native_products_and_zero_bars(self):
        helper = fixture.NonbookArchiveTests()
        for kind, scope, identity in [('SPOT','BETH-ETH','BETH-ETH'),
                ('OPTION','ETH-USD','ETH-USD-261225-2500-C'),
                ('SWAP','ETH-USD','ETH-USD-SWAP')]:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                batch_fixture.BatchedCodecTests().run_pair(Path(tmp), [helper.trade(identity=identity)],
                    kind=kind, scope=scope, ledger_commit_mode='archive_eof')
        with tempfile.TemporaryDirectory() as tmp:
            batch_fixture.BatchedCodecTests().run_pair(Path(tmp),
                [['ETH-USD-261225',str(fixture.STAMP),'2500','2502','2499','2501','0','1']],
                kind='FUTURES', scope='ETH-USD', profile=fixture.BAR,
                ledger_commit_mode='archive_eof')


if __name__ == '__main__': unittest.main()
