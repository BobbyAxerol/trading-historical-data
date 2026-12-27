"""Generated tiny DB only; no actual V06 scan, budget or publication grant."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_page_acceptance import audit_page
from collectors.okx.venue_readonly_inventory import audit_committed_windows, open_inventory
from tests.test_okx_venue_current_acceptance import current_rows
from tests.test_okx_venue_page_acceptance import STAMP
from tests.test_okx_venue_readonly_inventory import TABLES, create, db_pin
from tests.test_okx_venue_window_acceptance import chain, state_for


def seeded(root, *, partial=False):
    parts = chain()[:2] if partial else chain()
    state = state_for(parts, status='PAGE_COMMITTED_NOT_COMPLETE' if partial else 'REQUEST_BOUNDARY_REACHED')
    create(root, parts=parts, state=state)
    current = {}
    for part in parts:
        proof = audit_page(*part)
        values = current_rows(proof, part[2], part[3])
        for stamp in proof['written_source_times']: current[stamp] = values[stamp]
    with sqlite3.connect(root/'journal.sqlite') as db:
        db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
            (tuple(value[k] for k in TABLES['current_events']) for value in current.values()))
    return parts, state


class GlobalCommittedTests(unittest.TestCase):
    def opened(self, root, **kwargs):
        return open_inventory(root, db_pin(root), kind='minute',
            guard=kwargs.get('guard', lambda:None), terminal_guard=lambda:None,
            charge=lambda *args:None)

    def audit(self, inventory, parts, **kwargs):
        return audit_committed_windows(inventory, reconcile_current=True,
            audit=kwargs.get('audit', lambda page,request:audit_page(*parts[page['ordinal']])),
            consume=lambda *args:None, report=lambda _:None)

    def test_all_six_native_counts_reconcile_without_materializing_event_table(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, _ = seeded(root); before = db_pin(root)
            with self.opened(root) as inventory:
                queries = []; inventory._db.set_trace_callback(queries.append)
                result = self.audit(inventory, parts)
                self.assertEqual(sum('COUNT(*)' in q for q in queries), 6)
                self.assertEqual(sum('event_key IN (' in q for q in queries), 3)
            self.assertEqual(result['global_counts'], dict(windows=1, pages=3, revisions=0,
                pending=0, capture_scopes=0, current_events=3))
            self.assertTrue(result['global_current_cardinality_verified'])
            self.assertTrue(result['global_revision_table_empty'])
            self.assertTrue(result['current_events_reconciled'])
            self.assertEqual(result['page_current_rows_checked'], 4)
            self.assertEqual(result['unresolved_pending_rows'], 0)
            for key in ('data_accepted', 'source_history_complete', 'consumer_released'):
                self.assertFalse(result[key])
            self.assertEqual(db_pin(root), before)

    def test_extra_current_event_even_in_unknown_series_is_not_hidden_by_page_proofs(self):
        for series in ('unknown-series', '["minute","ETH-USDT-SWAP"]'):
            with self.subTest(series=series), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); parts, state = seeded(root)
                with sqlite3.connect(root/'journal.sqlite') as db:
                    db.execute('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                        (series, str(STAMP+60000), 'a'*64, state['binding'], 0, 0))
                with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                        'GLOBAL_COMMITTED_CARDINALITY'):
                    self.audit(inventory, parts)

    def test_orphan_page_with_no_window_is_detected_by_total_page_count(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state = seeded(root)
            orphan = dict(parts[0][2], binding='f'*64)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                    tuple(orphan[k] for k in TABLES['pages']))
            with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                    'GLOBAL_COMMITTED_CARDINALITY'):
                self.audit(inventory, parts)

    def test_hidden_revision_table_entry_blocks_before_payload_auditor(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state = seeded(root)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO revisions VALUES(?,?,?,?,?,?,?,?)',
                    (state['series'], str(STAMP), 'a'*64, 'b'*64, state['binding'], 0, 'f'*64, 0))
            with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                    'GLOBAL_REVISION_OR_CAPTURE_SCOPE'):
                self.audit(inventory, parts, audit=lambda *args:self.fail('no payload IO'))

    def test_capture_scope_rows_not_produced_by_native_journal_cannot_be_smuggled(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state = seeded(root)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO capture_scopes VALUES(?,?,?)', (state['binding'], None, 'e'*64))
            with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                    'GLOBAL_REVISION_OR_CAPTURE_SCOPE'):
                self.audit(inventory, parts, audit=lambda *args:self.fail('no payload IO'))

    def test_valid_pending_kept_unresolved_blocks_release_but_not_committed_consistency(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state = seeded(root, partial=True)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO pending VALUES(?,?,?)', (state['binding'], state['pages'], 'e'*64))
            before = db_pin(root)
            with self.opened(root) as inventory:
                result = self.audit(inventory, parts)
            self.assertTrue(result['current_events_reconciled'])
            self.assertTrue(result['pending_evidence_blocks_release'])
            self.assertEqual(result['unresolved_pending_rows'], 1)
            self.assertFalse(result['data_accepted']); self.assertFalse(result['consumer_released'])
            self.assertEqual(db_pin(root), before)

    def test_pending_in_terminal_window_cannot_be_a_legitimate_next_page(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, state = seeded(root)
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.execute('INSERT INTO pending VALUES(?,?,?)', (state['binding'], state['pages'], 'e'*64))
            with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                    'PENDING_TERMINAL_WINDOW'):
                self.audit(inventory, parts, audit=lambda *args:self.fail('no payload IO'))

    def test_pending_orphan_or_wrong_next_ordinal_blocks_before_payload_auditor(self):
        for bad_binding, ordinal, error in ((True, 3, 'ORPHAN_WINDOW'),
                (False, 2, 'NEXT_UNCOMMITTED_ORDINAL'), (False, 4, 'NEXT_UNCOMMITTED_ORDINAL')):
            with self.subTest(ordinal=ordinal, orphan=bad_binding), tempfile.TemporaryDirectory() as folder:
                root = Path(folder); parts, state = seeded(root)
                with sqlite3.connect(root/'journal.sqlite') as db:
                    db.execute('INSERT INTO pending VALUES(?,?,?)',
                        ('f'*64 if bad_binding else state['binding'], ordinal, 'e'*64))
                with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError, error):
                    self.audit(inventory, parts, audit=lambda *args:self.fail('no payload IO'))

    def test_native_count_is_only_admitted_sql_function(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); seeded(root)
            with self.opened(root) as inventory:
                self.assertEqual(inventory.counts()['current_events'], 3)
                for sql in ('SELECT sum(page) FROM current_events', 'SELECT random()',
                        'SELECT abs(-1)', 'SELECT sqlite_version()', "SELECT length('x')"):
                    with self.subTest(sql=sql), self.assertRaises(sqlite3.DatabaseError):
                        inventory._db.execute(sql).fetchone()

    def test_count_guard_failure_stops_before_sql_without_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); seeded(root); stopped = []
            def guard():
                if stopped: raise RuntimeError('ACTUAL_PROCESS_RCHAR_CAP')
            with self.assertRaisesRegex(RuntimeError, 'ACTUAL_PROCESS_RCHAR_CAP'):
                with self.opened(root, guard=guard) as inventory:
                    queries = []; inventory._db.set_trace_callback(queries.append)
                    stopped.append(True)
                    try: inventory.counts()
                    finally: self.assertEqual(queries, [])

    def test_structural_table_count_bound_does_not_become_a_new_scan_quota(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); seeded(root)
            with self.opened(root) as inventory, patch('collectors.okx.venue_readonly_inventory.MAX_PAGES', 2):
                with self.assertRaisesRegex(QualificationError, 'BOUNDED_GLOBAL_COUNT'):
                    inventory.counts()


if __name__ == '__main__':
    unittest.main()
