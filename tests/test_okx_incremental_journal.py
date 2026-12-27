"""Real-codec small fixtures. Do NOT execute during active heavy capture."""
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.incremental_journal import IncrementalNonbookJournal


class IncrementalJournalTests(unittest.TestCase):
    def row(self):return ['0','1','2','0.5','1.5','0.0060349999999999996','0.0060349999999999996','0.01','1']

    def test_beth_exact_amount24_cursor_audit_and_no_legacy_default_change(self):
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'journal'
            with IncrementalNonbookJournal(root,guard=lambda:None) as journal:
                binding=journal.window(HistoryRequest('bars','BETH-ETH',0,60000),capture_id='c'*64)
                journal.ingest(binding,[self.row()],observed_ms=120000)
                report=journal.audit(binding);self.assertEqual(report['written'],1)
                self.assertEqual(journal.state(binding)['status'],'REQUEST_BOUNDARY_REACHED')
                path=root/binding/'page-000000.parquet'
                row=pq.read_table(path).to_pylist()[0]
                self.assertEqual(row['volume'],Decimal('0.0060349999999999996'))
                self.assertEqual(pq.ParquetFile(path).schema_arrow.field('volume').type.scale,24)
            self.assertFalse(hasattr(HistoryJournal,'numeric_profile'))

    def test_raw_fsync_crash_reuses_exact_parquet_and_same_original_profile(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'journal'
            def crash(stage):
                if stage=='after_part_fsync':raise RuntimeError('synthetic crash')
            with IncrementalNonbookJournal(root,guard=lambda:None,fault=crash) as journal:
                binding=journal.window(HistoryRequest('bars','BETH-ETH',0,60000),capture_id='c'*64)
                with self.assertRaises(RuntimeError):journal.ingest(binding,[self.row()],observed_ms=120000)
                inode=(root/binding/'page-000000.parquet').stat().st_ino
            with IncrementalNonbookJournal(root,guard=lambda:None) as journal:
                journal.recover(binding);self.assertEqual(journal.audit(binding)['written'],1)
                self.assertEqual((root/binding/'page-000000.parquet').stat().st_ino,inode)

    def test_old_journal_cannot_be_silently_opened_or_upgraded(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'journal';root.mkdir();(root/'journal.sqlite').touch()
            with self.assertRaisesRegex(QualificationError,'NO_IN_PLACE_LEGACY'):
                IncrementalNonbookJournal(root,guard=lambda:None)

    def test_scope_and_profile_tamper_fail_closed(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'journal'
            with IncrementalNonbookJournal(root,guard=lambda:None) as journal:
                with self.assertRaisesRegex(QualificationError,'SIX_NONBOOK'):
                    journal.window(HistoryRequest('trades','ETH-USDT',0,60000))
            (root/'numeric-profile.json').write_bytes(b'{}')
            with self.assertRaisesRegex(QualificationError,'IMMUTABLE_NONBOOK_JOURNAL_PROFILE'):
                IncrementalNonbookJournal(root,guard=lambda:None)
