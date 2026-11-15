"""Stdlib control/physical wrapper model; native footer/value calls MOCKED.

No actual Arrow/native/source/profile/commissioning claim. Original native
tests live separately and require the matching admitted container.
"""
from contextlib import contextmanager
import fcntl
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_acceptance as a
from tests.test_okx_finish_f4_acceptance import fixture,CYCLE,START,DAY


@contextmanager
def modeled(kind='minute'):
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve();window,state,records,current=fixture(kind,split=True)
        cls=a.NativeMinuteJournal if kind=='minute' else a.VenueJournalDailyV2 if kind=='daily' else a.VenueJournal
        # Deliberately no native constructor or codec. This tests orchestration
        # against actual temporary SQLite/path/stat mechanics, not its source.
        journal=object.__new__(cls);journal.root=root;journal.guard=lambda:None
        journal.db=sqlite3.connect(root/'journal.sqlite');journal.db.row_factory=sqlite3.Row
        journal.lock=(root/'writer.lock').open('w+b')
        try:
            for name,columns in {**a.TABLES,**a.EXTRA}.items():
                keys=a.PRIMARY_KEYS.get(name,())
                journal.db.execute('CREATE TABLE '+name+'('+','.join(columns)
                    +(',PRIMARY KEY('+','.join(keys)+')' if keys else '')+')')
            journal.db.execute('INSERT INTO windows VALUES(?,?,?,?,?,?)',tuple(state[k] for k in a.TABLES['windows']))
            for record in records:
                page=record['page'];folder=root/state['binding'];folder.mkdir(exist_ok=True)
                (root/page['raw_path']).write_bytes(record['raw'])
                if page['written']:
                    raw=b'FAKE_FOOTER_NOT_PARQUET';(root/page['part_path']).write_bytes(raw)
                    page['part_sha']=hashlib.sha256(raw).hexdigest()
                journal.db.execute('INSERT INTO pages VALUES('+','.join('?' for _ in a.TABLES['pages'])+')',
                    tuple(page[k] for k in a.TABLES['pages']))
            for row in current:journal.db.execute('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                tuple(row[k] for k in a.TABLES['current_events']))
            journal.db.execute('INSERT INTO f4_window_cycles VALUES(?,?,?,?)',(state['binding'],CYCLE,START+200*DAY,3))
            journal.db.commit();charges=[]
            with patch.object(a,'_footer',return_value=256) as footer,patch.object(cls,'audit',
                    return_value=dict(status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',rows=len(current))) as native:
                def run(**kwargs):return a.audit_venue(journal,window,cycle=CYCLE,deadline_ms=START+200*DAY,max_pages=3,
                    guard=lambda:None,charge=lambda kind,size:charges.append((kind,size)),**kwargs)
                yield journal,window,records,run,footer,native,charges
        finally:journal.close()


class PhysicalControlModelTests(unittest.TestCase):
    def test_control_wrapper_models_original_native_call_and_all_physical_witnesses(self):
        for kind in ('minute','daily','open_interest'):
            with self.subTest(kind=kind),modeled(kind) as (journal,window,records,run,footer,native,charges):
                before=journal.db.total_changes;value=run()
                native.assert_called_once_with(journal,value['report']['binding'])
                self.assertEqual(footer.call_count,len(records))
                self.assertEqual(len(value['report']['physical_files']),2*len(records))
                self.assertEqual(journal.db.total_changes,before);self.assertFalse(journal.db.in_transaction)
                self.assertFalse(value['report']['consumer_released']);self.assertTrue(charges)

    def test_unknown_schema_object_refuses_before_footer_or_native_call(self):
        with modeled() as (journal,window,records,run,footer,native,charges):
            journal.db.execute('CREATE TABLE unknown(x)');journal.db.commit()
            with self.assertRaisesRegex(QualificationError,'EXACT_JOURNAL_AND_CONTROL_TABLES'):run()
            footer.assert_not_called();native.assert_not_called();self.assertFalse(journal.db.in_transaction)

    def test_current_failure_or_original_native_failure_never_mutates_or_repairs_source(self):
        for fault in ('current','native'):
            with self.subTest(fault=fault),modeled() as (journal,window,records,run,footer,native,charges):
                if fault=='current':
                    journal.db.execute('UPDATE current_events SET row_no=row_no+1');journal.db.commit()
                else:native.side_effect=QualificationError('MODELED_NATIVE_FAILURE')
                before=journal.db.total_changes
                with self.assertRaises(QualificationError):run()
                self.assertEqual(journal.db.total_changes,before);self.assertFalse(journal.db.in_transaction)
                self.assertEqual(journal.db.execute('SELECT status FROM windows').fetchone()[0],'REQUEST_BOUNDARY_REACHED')

    def test_source_change_during_modeled_native_audit_fails_post_read_identity_checks(self):
        with modeled() as (journal,window,records,run,footer,native,charges):
            def change(*args):
                path=journal.root/records[0]['page']['raw_path'];path.write_bytes(path.read_bytes()+b'\n')
                return dict(status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',rows=8)
            native.side_effect=change
            with self.assertRaisesRegex(QualificationError,'PHYSICAL_SOURCE_CHANGED'):run()
            self.assertFalse(journal.db.in_transaction)

    def test_actual_lock_conflict_refuses_before_any_page_or_codec(self):
        with modeled() as (journal,window,records,run,footer,native,charges):
            with (journal.root/'writer.lock').open('r+b') as other:
                fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):run()
                footer.assert_not_called();native.assert_not_called();self.assertFalse(charges)
                self.assertFalse(journal.db.in_transaction)


if __name__=='__main__':unittest.main()
