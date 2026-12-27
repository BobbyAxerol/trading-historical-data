"""Synthetic fixtures only; never audit the live T1 writer from this suite."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.history_snapshot import project_snapshot
from collectors.okx.numeric_archive import sha
from collectors.okx.nonbook_acceptance import prepare_release


class NonbookAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def artifact(self, name='one', stamps=(120000, 60000, 0), close='1.5'):
        request = HistoryRequest('bars', 'ETH-USDT', 0, 180000)
        with HistoryJournal(self.root/(name+'-journal'), guard=lambda: None) as journal:
            binding = journal.window(request)
            journal.ingest(binding, [[str(t), '1', '2', '0.5', close, '1', '1', '1', '1']
                                    for t in stamps], observed_ms=300000)
        target = self.root/name
        project_snapshot(self.root/(name+'-journal'), target, request, guard=lambda: None, group_rows=2)
        return dict(root=target, report_sha256=sha(target/'candidate.json'))

    def prepare(self, artifacts, **kw):
        return prepare_release(artifacts, self.root/'shadow', prefix='releases/test',
                               guard=lambda: None, **kw)

    def test_snapshot_reuse_exact_units_and_public_relative_locators(self):
        result = self.prepare([self.artifact()], expected=[dict(kind='bars', instrument='ETH-USDT',
                              bar='1m', start_ms=0, end_ms=180000)])
        self.assertEqual(result['rows'], 3)
        self.assertEqual(result['gap_buckets'], 0)
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['source_proof_verified'])
        index = self.root/'shadow'/result['index']['path']
        with sqlite3.connect(index) as db:
            part = db.execute('SELECT path FROM parts LIMIT 1').fetchone()[0]
            self.assertFalse(Path(part).is_absolute())
            self.assertEqual(db.execute('SELECT unit FROM series').fetchone()[0], 'ETH')
        self.assertEqual(result['public_index_granularity'], 'ONE_RECORD_PER_SORTED_SHARD_NOT_PER_EVENT')
        with sqlite3.connect(index) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM sqlite_master WHERE name='events'").fetchone()[0], 0)
        self.assertTrue((self.root/'shadow/reconciliation.sqlite').exists())

    def test_equal_duplicates_collapse_with_count_but_conflicts_stop(self):
        first, second = self.artifact(), self.artifact('two')
        result = self.prepare([first, second])
        self.assertEqual((result['rows'], result['same_value_duplicates']), (3, 3))
        third = self.artifact('three', close='1.6')
        with self.assertRaisesRegex(QualificationError, 'CONFLICTING_REVISION'):
            prepare_release([first, third], self.root/'conflict', prefix='r', guard=lambda: None)
        self.assertFalse((self.root/'conflict/r/candidate.json').exists())

    def test_gap_is_explicit_not_filled(self):
        result = self.prepare([self.artifact(stamps=(120000, 0))], expected=[
            dict(kind='bars', instrument='ETH-USDT', bar='1m', start_ms=0, end_ms=180000)])
        self.assertEqual(result['gap_buckets'], 1)
        self.assertFalse(result['expected_intervals_complete'])

    def test_wrong_pin_and_source_mutation_stop(self):
        artifact = self.artifact()
        with self.assertRaisesRegex(QualificationError, 'RECEIPT_PIN'):
            prepare_release([dict(artifact, report_sha256='0'*64)], self.root/'bad-pin',
                            prefix='r', guard=lambda: None)
        part = artifact['root']/'part-000000.parquet'
        part.write_bytes(part.read_bytes()+b'tampered')
        with self.assertRaisesRegex(QualificationError, 'PART_HASH'):
            self.prepare([artifact])

    def test_caps_and_path_escape_refuse(self):
        artifact = self.artifact()
        with self.assertRaisesRegex(QualificationError, 'PATH'):
            prepare_release([artifact], self.root/'bad', prefix='../escape', guard=lambda: None)
        with self.assertRaisesRegex(QualificationError, 'READ_CAP'):
            self.prepare([artifact], read_cap=1)

    def test_receipt_row_count_not_accepted_on_trust(self):
        artifact = self.artifact()
        report = artifact['root']/'candidate.json'
        body = json.loads(report.read_bytes());body['rows'] += 1
        report.write_text(json.dumps(body))
        artifact['report_sha256'] = sha(report)
        with self.assertRaisesRegex(QualificationError, 'ROW_COUNT'):
            self.prepare([artifact])

    def test_archive_same_time_large_trade_ids_sorted_and_duplicate_counted(self):
        from tests import test_okx_nonbook_archive as archive_fixture
        helper = archive_fixture.NonbookArchiveTests()
        root = self.root/'archive';root.mkdir()
        report, _, _ = helper.run_fixture(root, [helper.trade(trade='9007199254740994'),
            helper.trade(trade='9'), helper.trade(trade='9007199254740993'), helper.trade(trade='9')])
        result = self.prepare([dict(root=root/'candidate', report_sha256=sha(root/'candidate/candidate.json'))])
        import pyarrow.parquet as pq
        rows = []
        for part in sorted((self.root/'shadow/releases/test').glob('part-*.parquet')):
            with pq.ParquetFile(part) as reader:
                rows.extend(reader.read().to_pylist())
        self.assertEqual([r['trade_id'] for r in rows], ['9', '9007199254740993', '9007199254740994'])
        self.assertEqual(result['same_value_duplicates'], 1)
        self.assertEqual(result['expected_intervals'], 0)
        self.assertFalse(result['expected_intervals_complete'])
