"""Tiny source/SQLite fixtures, never original V06 data or runtime authority."""
from dataclasses import asdict, replace
from decimal import Decimal
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import digest, encoded
from collectors.okx.venue_page_acceptance import audit_page
from collectors.okx.venue_current_acceptance import reconcile_page_current
from collectors.okx.venue_readonly_inventory import audit_committed_windows, open_inventory
from tests.test_okx_venue_page_acceptance import STAMP, fixture
from tests.test_okx_venue_readonly_inventory import create, db_pin
from tests.test_okx_venue_window_acceptance import chain

MINUTE = 60000


def current_rows(proof, page, request):
    written = {stamp: number for number, stamp in enumerate(proof['written_source_times'])}
    series = encoded([request.kind, request.instrument['inst_id']]).decode()
    return {row['time']: dict(series=series, event_key=str(row['time']), digest=digest(row),
        binding=page['binding'] if row['time'] in written else 'e'*64,
        page=page['ordinal'] if row['time'] in written else 0,
        row_no=written.get(row['time'], 0)) for row in proof['normalized_source_rows']}


class PageCurrentTests(unittest.TestCase):
    def checked(self, part=None, *, changed=None, lookup=None):
        part = fixture() if part is None else part
        proof = audit_page(*part); page, request = part[2:]
        values = current_rows(proof, page, request)
        if changed: changed(proof, values)
        return reconcile_page_current(page, request, proof,
            lookup=(lambda keys: values) if lookup is None else lookup)

    def test_sparse_writer_digest_and_exact_written_locator_not_physical_null_digest(self):
        part = fixture(); proof = audit_page(*part)
        self.assertNotEqual(digest(proof['normalized_source_rows'][0]), digest(part[1][0]))
        result = self.checked(part)
        self.assertEqual(result['written_locators_checked'], 1)
        self.assertTrue(result['page_current_events_reconciled'])
        for key in ('global_cardinality_verified', 'current_events_reconciled',
                    'data_accepted', 'source_history_complete', 'consumer_released'):
            self.assertFalse(result[key])

    def test_overlap_source_is_checked_even_when_no_part_was_written(self):
        result = self.checked(fixture(unchanged=1))
        self.assertEqual((result['selected_source_rows_checked'], result['unchanged_rows_checked'],
                          result['written_locators_checked']), (1, 1, 0))

    def test_all_page_keys_lookup_once_including_overlap(self):
        part = fixture(records=[[str(STAMP+i*MINUTE), '3', '4', '2', '3', '10', '1', '3', '1']
                                for i in (3, 2, 1)], unchanged=1)
        proof = audit_page(*part); calls = []
        def lookup(keys):
            calls.append(keys)
            return current_rows(proof, part[2], part[3])
        self.checked(part, lookup=lookup)
        self.assertEqual(calls, [[STAMP+i*MINUTE for i in (1, 2, 3)]])

    def test_missing_extra_or_noninteger_keys_cannot_be_accepted(self):
        for mutation in (lambda p,v:v.clear(), lambda p,v:v.update({STAMP:{}}),
                lambda p,v:v.update({str(STAMP+MINUTE):v.pop(STAMP+MINUTE)})):
            with self.subTest(mutation=mutation), self.assertRaisesRegex(QualificationError,
                    'MISSING_OR_EXTRA_SOURCE_KEY'):
                self.checked(changed=mutation)

    def test_native_digest_value_and_raw_json_changes_are_not_ignored(self):
        for field, value in (('close', Decimal('3002')), ('raw_json', '[]'),
                             ('known_from_ms', STAMP)):
            def mutation(proof, values):
                proof['normalized_source_rows'][0][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(QualificationError, 'NATIVE_DIGEST'):
                self.checked(changed=mutation)

    def test_physical_null_padded_digest_is_not_writer_digest(self):
        part = fixture()
        def mutation(proof, values):
            values[STAMP+MINUTE]['digest'] = digest(part[1][0])
        with self.assertRaisesRegex(QualificationError, 'NATIVE_DIGEST'):
            self.checked(part, changed=mutation)

    def test_only_the_original_writer_digest_exclusions_remain_excluded(self):
        def mutation(proof, values):
            proof['normalized_source_rows'][0].update(source_sha256='e'*64, ingested_at=STAMP)
        result = self.checked(changed=mutation)
        self.assertEqual(result['selected_source_rows_checked'], 1)

    def test_wrong_written_binding_page_or_row_number_is_refused(self):
        for field, value in (('binding', 'e'*64), ('page', 1), ('row_no', 1)):
            def mutation(proof, values): values[STAMP+MINUTE][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(QualificationError, 'LOCATOR_MISMATCH'):
                self.checked(changed=mutation)

    def test_unchanged_cannot_claim_same_or_future_page_in_same_window(self):
        for number in (0, 1):
            def mutation(proof, values):
                values[STAMP+MINUTE].update(binding=proof['binding'], page=number)
            with self.subTest(number=number), self.assertRaisesRegex(QualificationError,
                    'UNCHANGED_MUST_PREEXIST'):
                self.checked(fixture(unchanged=1), changed=mutation)

    def test_malformed_current_shape_types_series_key_or_digest_is_refused(self):
        for field, value in (('extra', None), ('series', 'other'), ('event_key', '0'),
                ('digest', 'f'*64), ('binding', '../escape'), ('page', True), ('page', 150000),
                ('row_no', True), ('row_no', 300)):
            def mutation(proof, values): values[STAMP+MINUTE][field] = value
            with self.subTest(field=field, value=value), self.assertRaisesRegex(QualificationError,
                    'NATIVE_DIGEST_OR_POINTER'):
                self.checked(changed=mutation)

    def test_revision_blocks_before_lookup_not_last_write_wins(self):
        def unexpected(keys): self.fail('revision must stop before lookup')
        with self.assertRaisesRegex(QualificationError, 'REVISION_BLOCKS'):
            self.checked(fixture(revisions=1), lookup=unexpected)

    def test_proof_count_or_binding_tampering_stops_before_lookup(self):
        for field, value in (('binding', 'f'*64), ('ordinal', 1), ('written_rows', 0),
                ('revision_rows', 1), ('status', 'GLOBAL_PASS'), ('ordinal', False),
                ('written_rows', True), ('revision_rows', False)):
            def mutation(proof, values): proof[field] = value
            with self.subTest(field=field), self.assertRaisesRegex(QualificationError, 'EXACT_PAGE_PROOF'):
                self.checked(changed=mutation, lookup=lambda _:self.fail('no query'))

    def test_duplicate_reordered_or_invented_written_keys_are_refused(self):
        for written in ([STAMP], [True], [], [STAMP+MINUTE, STAMP+MINUTE]):
            def mutation(proof, values): proof['written_source_times'] = written
            with self.subTest(written=written), self.assertRaises(QualificationError):
                self.checked(changed=mutation)

    def test_lookup_failure_propagates_once_without_retry(self):
        calls = []
        def stopped(keys): calls.append(keys); raise RuntimeError('ACTUAL_READ_CAP_STOP')
        with self.assertRaisesRegex(RuntimeError, 'ACTUAL_READ_CAP_STOP'):
            self.checked(lookup=stopped)
        self.assertEqual(len(calls), 1)

    def test_empty_page_is_not_eof_or_source_history_acceptance(self):
        result = self.checked(fixture(records=[]))
        self.assertEqual(result['selected_source_rows_checked'], 0)
        self.assertFalse(result['source_history_complete'])

    def test_native_metric_uses_sparse_native_quantity_digest(self):
        result = self.checked(fixture(kind='open_interest', records=[[str(STAMP), '10', '.1', '300']]))
        self.assertEqual(result['written_locators_checked'], 1)


class BatchInventoryTests(unittest.TestCase):
    def opened(self, root, *, kind='minute'):
        return open_inventory(root, db_pin(root), kind=kind, guard=lambda:None,
            terminal_guard=lambda:None, charge=lambda *args:None)

    def test_full_minute_or_metric_page_uses_one_query_and_one_request_parse(self):
        for kind, limit in (('minute', 300), ('open_interest', 100)):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as folder:
                part = fixture() if kind == 'minute' else fixture(kind=kind, records=[])
                request = replace(part[3], end_ms=STAMP+301*MINUTE)
                binding = hashlib.sha256(encoded(asdict(request))).hexdigest()
                state = dict(binding=binding, request=encoded(asdict(request)).decode(),
                    series=encoded([kind, request.instrument['inst_id']]).decode(),
                    cursor=None, pages=0, status='IN_PROGRESS')
                root = Path(folder); create(root, parts=[], state=state)
                keys = [STAMP+i*MINUTE for i in range(limit)]
                with sqlite3.connect(root/'journal.sqlite') as db:
                    db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                        ((state['series'], str(t), 'e'*64, binding, 0, i) for i,t in enumerate(keys)))
                before = db_pin(root)
                with self.opened(root, kind='minute' if kind == 'minute' else 'metrics') as inventory:
                    queries = []; inventory._db.set_trace_callback(queries.append)
                    from collectors.okx import venue_readonly_inventory as module
                    with patch.object(module, '_state', wraps=module._state) as parsed:
                        result = inventory.current_batch(state, request, keys)
                    self.assertEqual(parsed.call_count, 1)
                    self.assertEqual(set(result), set(keys))
                    self.assertEqual(len(queries), 1)
                    self.assertIn('event_key IN (', queries[0])
                    self.assertEqual(inventory.current_batch(state, request, []), {})
                    self.assertEqual(len(queries), 1)
                    for bad in (keys+[STAMP+limit*MINUTE], [keys[0], keys[0]], [True],
                                [STAMP-1], iter(keys), set(keys)):
                        with self.subTest(bad_type=type(bad)), self.assertRaises(QualificationError):
                            inventory.current_batch(state, request, bad)
                self.assertEqual(db_pin(root), before)

    def test_real_sqlite_chain_connection_checks_all_overlap_rows_one_page_at_a_time(self):
        parts = chain()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); _, state, _ = create(root, parts=parts)
            current = {}
            for part in parts:
                proof = audit_page(*part)
                values = current_rows(proof, part[2], part[3])
                for stamp in proof['written_source_times']: current[stamp] = values[stamp]
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                    (tuple(value.values()) for value in current.values()))
            before = db_pin(root); consumed = []; reports = []
            with self.opened(root) as inventory:
                queries = []; inventory._db.set_trace_callback(queries.append)
                result = audit_committed_windows(inventory, reconcile_current=True,
                    audit=lambda page,request:audit_page(*parts[page['ordinal']]),
                    consume=lambda state,request,rows:consumed.append([r['time'] for r in rows]),
                    report=reports.append)
                self.assertEqual(sum('FROM current_events' in q and 'event_key IN (' in q
                                     for q in queries), 3)
            self.assertEqual(result['page_current_rows_checked'], 4)
            self.assertTrue(result['page_current_reconciliation_enabled'])
            self.assertTrue(result['current_events_reconciled']); self.assertFalse(result['data_accepted'])
            self.assertEqual([len(rows) for rows in consumed], [1, 2, 1])
            self.assertEqual(db_pin(root), before)

    def test_missing_global_current_row_stops_before_forwarding_source(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, _, _ = create(root)
            with self.opened(root) as inventory, self.assertRaisesRegex(QualificationError,
                    'MISSING_OR_EXTRA_SOURCE_KEY'):
                audit_committed_windows(inventory, reconcile_current=True,
                    audit=lambda page,request:audit_page(*parts[page['ordinal']]),
                    consume=lambda *args:self.fail('missing current cannot be forwarded'),
                    report=lambda _:self.fail('not a PASS'))


if __name__ == '__main__':
    unittest.main()
