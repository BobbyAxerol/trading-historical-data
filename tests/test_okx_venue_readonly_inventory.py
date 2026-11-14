"""Tiny generated SQLite fixtures, never the live V06 DB or scan authority."""
from dataclasses import asdict
import hashlib
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import _identity, audit_page
from collectors.okx.venue_readonly_inventory import (
    TABLES, audit_committed_windows, open_inventory,
)
from tests.test_okx_venue_page_acceptance import STAMP, fixture
from tests.test_okx_venue_window_acceptance import chain, state_for


DDL = '''
CREATE TABLE windows(binding TEXT PRIMARY KEY,request TEXT NOT NULL,series TEXT NOT NULL,
 cursor TEXT,pages INTEGER NOT NULL,status TEXT NOT NULL);
CREATE TABLE pages(binding TEXT,ordinal INTEGER,raw_path TEXT,raw_sha TEXT,
 part_path TEXT,part_sha TEXT,selected INTEGER,written INTEGER,unchanged INTEGER,
 revisions INTEGER,min_ms INTEGER,max_ms INTEGER,PRIMARY KEY(binding,ordinal));
CREATE TABLE current_events(series TEXT,event_key TEXT,digest TEXT,binding TEXT,
 page INTEGER,row_no INTEGER,PRIMARY KEY(series,event_key));
CREATE TABLE revisions(series TEXT,event_key TEXT,old_digest TEXT,new_digest TEXT,
 old_binding TEXT,old_page INTEGER,new_binding TEXT,new_page INTEGER,
 PRIMARY KEY(new_binding,new_page,event_key));
CREATE TABLE pending(binding TEXT PRIMARY KEY,ordinal INTEGER,raw_sha TEXT);
CREATE TABLE capture_scopes(binding TEXT PRIMARY KEY,capture_id TEXT,request_sha TEXT);
'''


def db_pin(root):
    path = root/'journal.sqlite'
    return dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                identity=list(_identity(path.stat(follow_symlinks=False))))


def create(root, *, parts=None, state=None, sql=None):
    parts = chain() if parts is None else parts
    state = state_for(parts) if state is None else state
    with sqlite3.connect(root/'journal.sqlite') as db:
        db.executescript(DDL)
        db.execute('INSERT INTO windows VALUES(?,?,?,?,?,?)',
            tuple(state[k] for k in TABLES['windows']))
        for part in parts:
            db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                tuple(part[2][k] for k in TABLES['pages']))
        if sql:
            db.executescript(sql)
    return parts, state, db_pin(root)


class InventoryTests(unittest.TestCase):
    def opened(self, root, pin, **kwargs):
        return open_inventory(root, pin, kind=kwargs.pop('kind', 'minute'),
            guard=kwargs.pop('guard', lambda: None),
            terminal_guard=kwargs.pop('terminal_guard', lambda: None),
            charge=kwargs.pop('charge', lambda kind, size: None), **kwargs)

    def test_exact_pinned_db_streams_windows_pages_without_source_writes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, pin = create(root)
            before = sorted(p.name for p in root.iterdir()); charged = []; terminals = []
            with self.opened(root, pin, charge=lambda k,n: charged.append((k,n)),
                    terminal_guard=lambda: terminals.append('fixture_only')) as inventory:
                windows = list(inventory.windows())
                self.assertEqual(windows, [(state, parts[0][3])])
                self.assertEqual(list(inventory.pages(*windows[0])), [p[2] for p in parts])
                self.assertEqual(list(inventory.pending()), [])
            self.assertEqual(sorted(p.name for p in root.iterdir()), before)
            self.assertEqual(db_pin(root), pin)
            self.assertEqual(sum(n for _,n in charged), pin['identity'][2])
            self.assertTrue(all(k == 'read_bytes' for k,_ in charged))
            self.assertEqual(len(terminals), 3)

    def test_suspended_window_stream_closes_before_source_db_without_unraisable(self):
        import gc
        unraisable = []
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _, _, pin = create(root)
            with patch('sys.unraisablehook', unraisable.append):
                with self.opened(root, pin) as inventory:
                    stream = inventory.windows(); next(stream)
                    self.assertEqual(len(inventory._cursors), 1)
                self.assertTrue(inventory._closed)
                self.assertEqual(len(inventory._cursors), 0)
                stream.close(); gc.collect()
            self.assertEqual(unraisable, [])
            self.assertEqual(db_pin(root), pin)

    def test_stream_cannot_resume_or_start_after_immutable_inventory_closes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _, _, pin = create(root)
            with self.opened(root, pin) as inventory:
                stream = inventory.windows(); next(stream)
            with self.assertRaisesRegex(QualificationError, 'STREAM_CLOSED'):
                next(stream)
            with self.assertRaisesRegex(QualificationError, 'STREAM_CLOSED'):
                next(inventory.windows())
            self.assertEqual(db_pin(root), pin)

    def test_actual_writer_refusal_happens_before_any_os_open(self):
        def refuse(): raise RuntimeError('EXACT_WRITER_LIVE')
        with patch('collectors.okx.venue_readonly_inventory.os.open') as opened:
            with self.assertRaisesRegex(RuntimeError, 'EXACT_WRITER_LIVE'):
                with self.opened('/not/opened', {}, terminal_guard=refuse): pass
            opened.assert_not_called()

    def test_read_budget_refusal_happens_before_pread_or_sqlite(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root)
            def refuse(*args): raise RuntimeError('READ_CAP_EXHAUSTED')
            with patch('collectors.okx.venue_readonly_inventory.os.pread') as read, \
                 patch('collectors.okx.venue_readonly_inventory.sqlite3.connect') as connect:
                with self.assertRaisesRegex(RuntimeError, 'READ_CAP_EXHAUSTED'):
                    with self.opened(root, pin, charge=refuse): pass
                read.assert_not_called(); connect.assert_not_called()

    def test_missing_or_rounded_nanosecond_pin_is_not_accepted(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root)
            for candidate in ({}, dict(pin, extra=True), dict(pin, sha256='a'),
                    dict(pin, identity=[float(n) for n in pin['identity']])):
                with self.subTest(candidate=candidate), self.assertRaises(QualificationError):
                    with self.opened(root, candidate): pass

    def test_wrong_identity_is_refused_before_hash_read(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root)
            pin['identity'][3] += 1
            with patch('collectors.okx.venue_readonly_inventory.os.pread') as read:
                with self.assertRaisesRegex(QualificationError, 'DB_CHANGED'):
                    with self.opened(root, pin): pass
                read.assert_not_called()

    def test_hash_mismatch_is_not_silently_adopted(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root); pin['sha256'] = 'f'*64
            with patch('collectors.okx.venue_readonly_inventory.sqlite3.connect') as connect:
                with self.assertRaisesRegex(QualificationError, 'DB_HASH'):
                    with self.opened(root, pin): pass
                connect.assert_not_called()

    def test_even_empty_wal_shm_or_rollback_journal_prevents_immutable_open(self):
        for suffix in ('-wal', '-shm', '-journal'):
            with self.subTest(suffix=suffix), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); _,_,pin = create(root)
                (root/('journal.sqlite'+suffix)).touch()
                with patch('collectors.okx.venue_readonly_inventory.sqlite3.connect') as connect:
                    with self.assertRaisesRegex(QualificationError, 'UNSETTLED_SIDECAR'):
                        with self.opened(root, pin): pass
                    connect.assert_not_called()

    def test_root_or_database_symlink_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder); root = base/'real'; root.mkdir(); _,_,pin = create(root)
            alias = base/'alias'; alias.symlink_to(root, target_is_directory=True)
            with self.assertRaisesRegex(QualificationError, 'PHYSICAL_ROOT'):
                with self.opened(alias, pin): pass
            (root/'journal.sqlite').rename(root/'original.sqlite')
            (root/'journal.sqlite').symlink_to(root/'original.sqlite')
            with self.assertRaises(OSError):
                with self.opened(root, pin): pass

    def test_fifo_does_not_block_or_enter_sqlite(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); os.mkfifo(root/'journal.sqlite')
            pin = dict(sha256='a'*64, identity=list(_identity((root/'journal.sqlite').stat())))
            pin['identity'][2] = 1
            with self.assertRaisesRegex(QualificationError, 'REGULAR_SAME_DEVICE'):
                with self.opened(root, pin): pass

    def test_sqlite_is_readonly_no_attach_temp_table_pragma_or_extension(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root)
            with self.opened(root, pin) as inventory:
                for sql in ("UPDATE windows SET status='EOF'", 'CREATE TEMP TABLE x(a)',
                        "ATTACH DATABASE ':memory:' AS other", 'PRAGMA journal_mode=WAL',
                        "SELECT load_extension('bad')"):
                    with self.subTest(sql=sql), self.assertRaises(sqlite3.DatabaseError):
                        inventory._db.execute(sql)
            self.assertEqual(db_pin(root), pin)

    def test_unknown_view_table_or_missing_column_is_not_accepted(self):
        for sql in ('CREATE VIEW trap AS SELECT * FROM windows;',
                'CREATE TABLE extra(a);', 'ALTER TABLE pages ADD COLUMN extra TEXT;',
                'DROP TABLE pending;'):
            with self.subTest(sql=sql), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); _,_,pin = create(root, sql=sql)
                with self.assertRaises(QualificationError):
                    with self.opened(root, pin): pass

    def test_missing_unique_event_key_cannot_hide_duplicate_current_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            sql = '''ALTER TABLE current_events RENAME TO old;
            CREATE TABLE current_events(series TEXT,event_key TEXT,digest TEXT,
             binding TEXT,page INTEGER,row_no INTEGER);
            DROP TABLE old;'''
            _,_,pin = create(root, sql=sql)
            with self.assertRaisesRegex(QualificationError, 'PRIMARY_KEY'):
                with self.opened(root, pin): pass

    def test_sidecar_created_during_terminal_recheck_stops_before_sqlite(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root); calls = []
            def terminal():
                calls.append(True)
                if len(calls) == 2: (root/'journal.sqlite-wal').touch()
            with patch('collectors.okx.venue_readonly_inventory.sqlite3.connect') as connect:
                with self.assertRaises(QualificationError):
                    with self.opened(root, pin, terminal_guard=terminal): pass
                connect.assert_not_called()

    def test_mid_context_root_swap_is_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder); root = base/'original'; root.mkdir(); _,_,pin = create(root)
            with self.assertRaisesRegex(QualificationError, 'ROOT_CHANGED'):
                with self.opened(root, pin) as inventory:
                    root.rename(base/'retained'); root.mkdir()
                    list(inventory.windows())

    def test_db_mutation_during_hash_is_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root); calls = []
            def mutate(kind, size):
                calls.append(size)
                with (root/'journal.sqlite').open('ab') as handle: handle.write(b'changed')
            with self.assertRaisesRegex(QualificationError, 'DB_CHANGED'):
                with self.opened(root, pin, charge=mutate): pass
            self.assertEqual(len(calls), 1)

    def test_guard_failure_during_iteration_propagates_without_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root); blocked = []
            def guard():
                if blocked: raise RuntimeError('SCAN_CAP_STOP')
            with self.assertRaisesRegex(RuntimeError, 'SCAN_CAP_STOP'):
                with self.opened(root, pin, guard=guard) as inventory:
                    blocked.append(True); list(inventory.windows())

    def test_sql_progress_guard_preserves_original_stop_instead_of_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _,_,pin = create(root); blocked = []
            def guard():
                if blocked: raise RuntimeError('SQL_PROCESS_READ_CAP_STOP')
            with self.assertRaisesRegex(RuntimeError, 'SQL_PROCESS_READ_CAP_STOP'):
                with self.opened(root, pin, guard=guard) as inventory:
                    blocked.append(True)
                    sources = ','.join('pages p'+str(i) for i in range(10))
                    inventory._db.execute('SELECT p0.ordinal FROM '+sources).fetchall()

    def test_request_or_series_binding_mismatch_refused(self):
        for key,value in (('request','{}'), ('series','["minute","BTC-USDT"]'),
                ('binding','f'*64), ('status','EOF'), ('pages',150001)):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); parts = chain(); state = state_for(parts); state[key] = value
                _,_,pin = create(root, parts=parts, state=state)
                with self.assertRaises((QualificationError, TypeError)):
                    with self.opened(root, pin) as inventory: list(inventory.windows())

    def test_page_request_cannot_be_substituted_and_header_is_checked(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, pin = create(root)
            _,_,_,other = fixture(kind='open_interest', records=[])
            with self.opened(root, pin) as inventory:
                with self.assertRaisesRegex(QualificationError, 'EXACT_PAGE_REQUEST'):
                    list(inventory.pages(state, other))
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute("UPDATE pages SET raw_path='../escape' WHERE ordinal=0")
            with self.opened(root, db_pin(root)) as inventory:
                with self.assertRaisesRegex(QualificationError, 'RAW_PATH_PIN'):
                    list(inventory.pages(state, parts[0][3]))

    def test_pending_rows_do_not_advance_window_or_become_committed(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts = chain()[:1]
            state = state_for(parts, status='PAGE_COMMITTED_NOT_COMPLETE')
            create(root, parts=parts, state=state)
            pending = (state['binding'], state['pages'], 'e'*64)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO pending VALUES(?,?,?)', pending)
            with self.opened(root, db_pin(root)) as inventory:
                self.assertEqual(tuple(next(inventory.pending()).values()), pending)
                self.assertEqual(next(inventory.windows())[0]['pages'], state['pages'])
                self.assertEqual(len(list(inventory.pages(state,parts[0][3]))), state['pages'])

    def test_current_event_lookup_is_exact_and_missing_is_not_fabricated(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, _ = create(root)
            values = (state['series'], str(STAMP), 'e'*64, state['binding'], 0, 0)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO current_events VALUES(?,?,?,?,?,?)', values)
            with self.opened(root, db_pin(root)) as inventory:
                value = inventory.current(state, parts[0][3], STAMP)
                self.assertEqual(tuple(value.values()), values)
                self.assertIsNone(inventory.current(state, parts[0][3], STAMP+60000))
                with self.assertRaisesRegex(QualificationError, 'CURRENT_REQUEST_KEY'):
                    inventory.current(state, parts[0][3], True)

    def test_invalid_current_event_pointer_is_not_a_valid_digest_proof(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, _ = create(root)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                    (state['series'], str(STAMP), 'e'*64, state['binding'], 0, 300))
            with self.opened(root, db_pin(root)) as inventory:
                with self.assertRaisesRegex(QualificationError, 'CURRENT_EVENT_POINTER'):
                    inventory.current(state, parts[0][3], STAMP)

    def test_stream_connection_reuses_window_and_page_audit_including_overlap(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, pin = create(root); forwarded = []; reports = []
            lookup = {part[2]['ordinal']: part for part in parts}
            with self.opened(root, pin) as inventory:
                result = audit_committed_windows(inventory,
                    audit=lambda page,request: audit_page(*lookup[page['ordinal']]),
                    consume=lambda state,request,rows: forwarded.extend(r['time'] for r in rows),
                    report=reports.append)
            self.assertEqual((result['windows'],result['pages'],result['written_rows']), (1,3,3))
            self.assertEqual(len(forwarded),4); self.assertEqual(len(reports),1)
            for key in ('current_events_reconciled','source_history_complete',
                        'data_accepted','consumer_released'):
                self.assertFalse(result[key])
            self.assertEqual(result['runtime_writes'],0); self.assertEqual(result['raw_deleted'],0)

    def test_missing_committed_page_does_not_become_full_window_pass(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state, _ = create(root)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('DELETE FROM pages WHERE ordinal=2')
            with self.opened(root, db_pin(root)) as inventory:
                with self.assertRaisesRegex(QualificationError, 'FINAL_CHECKPOINT'):
                    audit_committed_windows(inventory,
                        audit=lambda page,request: audit_page(*parts[page['ordinal']]),
                        consume=lambda *args:None, report=lambda result:self.fail('not a PASS'))

    def test_metric_inventory_uses_native_metric_request_not_minute_alias(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            part = fixture(kind='open_interest', records=[[str(STAMP),'10','.1','300']])
            parts, state, pin = create(root, parts=[part]); reports = []
            with self.opened(root, pin, kind='metrics') as inventory:
                result = audit_committed_windows(inventory,
                    audit=lambda page,request:audit_page(*part),
                    consume=lambda *args:None, report=reports.append)
            self.assertEqual(result['selected_source_rows'],1)
            self.assertIn('open_interest', reports[0]['series'])
            with self.opened(root, pin) as inventory:
                with self.assertRaises(QualificationError): list(inventory.windows())

    def test_zero_page_window_is_explicitly_unstarted_not_complete(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts = chain(); state = state_for(parts)
            state.update(pages=0,cursor=None,status='IN_PROGRESS')
            _,_,pin = create(root, parts=[],state=state); reports = []
            with self.opened(root, pin) as inventory:
                result = audit_committed_windows(inventory,
                    audit=lambda *args:self.fail('no page IO'),
                    consume=lambda *args:self.fail('no rows'), report=reports.append)
            self.assertEqual(reports[0]['status'],'EMPTY_WINDOW_STATE_NOT_ACCEPTED')
            self.assertFalse(result['data_accepted'])


if __name__ == '__main__':
    unittest.main()
