"""Actual temporary native codec cases; must run in matching admitted image.

No provider IO/canonical files/publication. Passing these tests is not actual
host kernel/profile/source/user/commissioning evidence. Not a stdlib suite.
"""
from decimal import Decimal
from contextlib import ExitStack
import hashlib
import tempfile
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import RATIO_FIELDS
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
from collectors.okx.venue_journal import VenueJournal,schema
from collectors.okx.venue_native_rest import NativeMinuteJournal
from tools.okx_overnight import f_finish_f4_acceptance as a
from tests.test_okx_finish_f4_acceptance import CYCLE,START,DAY,fixture

DEADLINE=START+200*DAY


class NativeAcceptanceTests(unittest.TestCase):
    def prepared(self,root,kind='minute',*,contexts):
        window,state,records,current=fixture(kind,split=True)
        cls=NativeMinuteJournal if kind=='minute' else VenueJournalDailyV2 if kind=='daily' else VenueJournal
        journal=contexts.enter_context(cls(root,guard=lambda:None))
        binding=journal.window(window.request())
        for record in records:
            doc=a.strict_json(record['raw'])
            journal.ingest(binding,doc['response'].encode(),observed_ms=doc['observed_at_ms'])
        with journal.db:
            journal.db.execute('CREATE TABLE f4_window_cycles(binding TEXT PRIMARY KEY,cycle TEXT,deadline INTEGER,max_pages INTEGER)')
            journal.db.execute('CREATE TABLE f4_paused_series(series TEXT PRIMARY KEY,cycle TEXT,observed_ms INTEGER)')
            journal.db.execute('INSERT INTO f4_window_cycles VALUES(?,?,?,?)',(binding,CYCLE,DEADLINE,3))
        return journal,window

    def audit(self,journal,window):
        charges=[]
        value=a.audit_venue(journal,window,cycle=CYCLE,deadline_ms=DEADLINE,max_pages=3,
            guard=lambda:None,charge=lambda kind,size:charges.append((kind,size)))
        self.assertTrue(any(kind=='decode_bytes' and size>0 for kind,size in charges))
        self.assertTrue(all(type(size) is int and size>0 for kind,size in charges))
        return value

    def first_part(self,journal):
        row=journal.db.execute('SELECT * FROM pages WHERE part_path IS NOT NULL ORDER BY ordinal LIMIT 1').fetchone()
        return dict(row),journal.root/row['part_path']

    def replace_part(self,journal,page,path,table):
        import pyarrow.parquet as pq
        pq.write_table(table,path,compression='zstd',row_group_size=4096)
        with journal.db:journal.db.execute('UPDATE pages SET part_sha=? WHERE binding=? AND ordinal=?',
            (hashlib.sha256(path.read_bytes()).hexdigest(),page['binding'],page['ordinal']))

    def test_actual_original_parquet_values_current_grid_for_all_six_profiles(self):
        for kind in ('minute','daily','open_interest',*RATIO_FIELDS):
            # RATIO_FIELDS are request kinds, not public compatibility columns.
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
                journal,window=self.prepared(Path(directory).resolve(),kind,contexts=contexts);before=journal.db.total_changes
                value=self.audit(journal,window)
                self.assertFalse(value['report']['original_native_value_audit_required'])
                self.assertFalse(value['report']['consumer_released'])
                self.assertEqual(journal.db.total_changes,before)

    def test_rehashed_economic_part_change_still_fails_original_value_auditor(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),contexts=contexts);page,path=self.first_part(journal)
            table=pq.ParquetFile(path).read(use_threads=False);index=table.schema.get_field_index('close')
            values=table['close'].to_pylist();values[0]+=Decimal('.01')
            table=table.set_column(index,table.schema.field(index),pa.array(values,type=table.schema.field(index).type))
            self.replace_part(journal,page,path,table)
            # Instance-supplied green callbacks must not replace the exact
            # original class implementation used by the production adapter.
            journal.audit=lambda binding:dict(status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',rows=8)
            with self.assertRaisesRegex(QualificationError,'SOURCE_VALUE_MISMATCH'):self.audit(journal,window)

    def test_daily_amount24_cannot_be_relabelled_as_daily_v2_amount18(self):
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),'daily',contexts=contexts);page,path=self.first_part(journal)
            table=pq.ParquetFile(path).read(use_threads=False).cast(schema(),safe=True)
            self.replace_part(journal,page,path,table)
            with self.assertRaisesRegex(QualificationError,'PROFILE_AND_BOUNDED_FOOTER'):self.audit(journal,window)

    def test_rehashed_wrong_footer_rows_cannot_cause_unbounded_original_decode(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),contexts=contexts);page,path=self.first_part(journal)
            table=pq.ParquetFile(path).read(use_threads=False)
            self.replace_part(journal,page,path,pa.concat_tables([table,table]))
            with self.assertRaisesRegex(QualificationError,'PROFILE_AND_BOUNDED_FOOTER'):self.audit(journal,window)

    def test_current_locator_change_fails_without_publishing_or_repairing_it(self):
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),contexts=contexts)
            with journal.db:journal.db.execute('UPDATE current_events SET row_no=row_no+1')
            before=journal.db.total_changes
            with self.assertRaisesRegex(QualificationError,'ALL_CURRENT_KEYS'):self.audit(journal,window)
            self.assertEqual(journal.db.total_changes,before)

    def test_unknown_pending_or_paused_revision_blocks_full_window(self):
        for fault in ('pending','pause','clock'):
            with self.subTest(fault=fault),tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
                journal,window=self.prepared(Path(directory).resolve(),contexts=contexts)
                with journal.db:
                    if fault=='pending':journal.db.execute('INSERT INTO pending VALUES(?,?,?)',('0'*64,0,'1'*64))
                    if fault=='pause':journal.db.execute('INSERT INTO f4_paused_series VALUES(?,?,?)',('paused',CYCLE,START))
                    if fault=='clock':journal.db.execute('UPDATE f4_window_cycles SET deadline=deadline+1')
                with self.assertRaises(QualificationError):self.audit(journal,window)

    def test_physical_symlink_instead_of_original_part_refuses(self):
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),contexts=contexts);page,path=self.first_part(journal)
            retained=path.with_suffix('.retained');path.rename(retained);path.symlink_to(retained)
            with self.assertRaises((QualificationError,OSError)):self.audit(journal,window)

    def test_extra_sqlite_prefix_lookalike_table_is_not_an_internal_object(self):
        with tempfile.TemporaryDirectory() as directory,ExitStack() as contexts:
            journal,window=self.prepared(Path(directory).resolve(),contexts=contexts)
            with journal.db:journal.db.execute('CREATE TABLE sqliteXunexpected(value INTEGER)')
            with self.assertRaisesRegex(QualificationError,'EXACT_JOURNAL_AND_CONTROL_TABLES'):
                self.audit(journal,window)


if __name__=='__main__':unittest.main()
