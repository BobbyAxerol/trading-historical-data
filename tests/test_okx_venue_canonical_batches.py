"""Tiny exact source fixtures; not codec, runtime or publication evidence."""
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import audit_page
from collectors.okx.venue_readonly_inventory import audit_committed_windows, open_inventory
from collectors.okx.venue_window_acceptance import audit_window
from tests.test_okx_venue_current_acceptance import current_rows
from tests.test_okx_venue_page_acceptance import STAMP, fixture
from tests.test_okx_venue_readonly_inventory import create, db_pin
from tests.test_okx_venue_window_acceptance import chain, state_for, values

MINUTE = 60000


def complete_chain():
    return [values(0, None, [4, 3]),
        values(1, str(STAMP+3*MINUTE), [3, 2, 1], unchanged=1),
        values(2, str(STAMP+MINUTE), [1, 0], unchanged=1)]


def result(parts, *, status='REQUEST_BOUNDARY_REACHED'):
    return audit_window(state_for(parts, status=status), parts[0][3],
        (p[2] for p in parts), audit=lambda page, request: audit_page(*parts[page['ordinal']]),
        consume=lambda rows: None, reconcile_grid=True)


def add(sink, part, *, mutate=None):
    proof = audit_page(*part)
    lookup = current_rows(proof, part[2], part[3])
    if mutate: mutate(proof, lookup)
    sink.add(part[2], proof, lookup=lambda times: lookup)
    return proof


class MinuteBatchTests(unittest.TestCase):
    def run_generated_inventory(self, *, corrupt=False):
        parts, batches = complete_chain(), []
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory);create(root, parts=parts, state=state_for(parts))
            locators = {}
            for part in parts:
                proof = audit_page(*part);values_by_time = current_rows(proof, part[2], part[3])
                locators.update({stamp: values_by_time[stamp] for stamp in proof['written_source_times']})
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                    (tuple(row.values()) for row in locators.values()))
                if corrupt:db.execute('UPDATE current_events SET digest=?', ('f'*64,))
            pin = db_pin(root);sink = MinuteBatches(parts[0][3], emit=batches.append, max_rows=2)
            closed = []
            with open_inventory(root, pin, kind='minute', guard=lambda: None,
                    terminal_guard=lambda: None, charge=lambda kind, count: None) as inventory:
                state, request = next(inventory.windows())
                def audited(page, bound):
                    proof = audit_page(*parts[page['ordinal']])
                    sink.add(page, proof, lookup=lambda times: inventory.current_batch(state, bound, times))
                    return proof
                report = audit_committed_windows(inventory, audit=audited,
                    consume=lambda state, request, rows: None,
                    report=lambda window: closed.append(sink.finish(window)),
                    reconcile_current=True, reconcile_coverage=True)
            self.assertEqual(db_pin(root), pin)
        return report, closed, batches

    def test_generated_readonly_sqlite_wires_original_global_auditor_and_batch_sink(self):
        report, closed, batches = self.run_generated_inventory()
        self.assertTrue(report['current_events_reconciled'])
        self.assertTrue(report['global_current_cardinality_verified'])
        self.assertEqual(report['requested_window_unique_grid_points'], 5)
        self.assertEqual(report['requested_window_missing_grid_points'], 0)
        self.assertEqual(closed[0]['emitted_rows'], 5)
        self.assertEqual(len(batches), 3)
        self.assertFalse(report['data_accepted']);self.assertFalse(closed[0]['consumer_released'])

    def test_generated_sqlite_current_drift_stops_before_first_batch(self):
        with self.assertRaisesRegex(QualificationError, 'NATIVE_DIGEST_OR_POINTER'):
            self.run_generated_inventory(corrupt=True)

    def test_exact_complete_chain_preserves_values_provenance_and_overlap_accounting(self):
        parts, batches = complete_chain(), []
        sink = MinuteBatches(parts[0][3], emit=batches.append, max_rows=2)
        expected = {}
        for part in parts:
            proof = add(sink, part)
            expected.update({row['time']: row for row in proof['normalized_source_rows']
                             if row['time'] in proof['written_source_times']})
        report = sink.finish(result(parts))
        output = [r for batch in batches for r in batch['rows']]
        self.assertEqual({r['time']: r for r in output}, expected)
        self.assertEqual(len(output), 5)
        self.assertEqual([len(b['rows']) for b in batches], [2, 2, 1])
        self.assertEqual((report['selected_rows_reconciled'], report['unchanged_rows_reconciled']), (7, 2))
        self.assertEqual(report['emitted_rows'], report['written_rows'])
        for row in output:
            self.assertEqual((row['volume'], row['volume_native'], row['quote_volume']),
                             (Decimal('1'), Decimal('10'), Decimal('3')))
        for batch in batches:
            stamps = [r['time'] for r in batch['rows']]
            self.assertEqual(stamps, sorted(set(stamps)))
            self.assertEqual(batch['first_ms'], stamps[0]);self.assertEqual(batch['last_ms'], stamps[-1])
        for key in ('data_accepted', 'consumer_released', 'source_history_complete',
                    'native_codec_validated', 'physical_source_proof_verified'):
            self.assertFalse(report[key])

    def test_row_bound_is_owned_per_batch_not_per_month(self):
        for limit in (1, 2, 4096):
            parts, batches = complete_chain(), []
            sink = MinuteBatches(parts[0][3], emit=batches.append, max_rows=limit)
            for part in parts: add(sink, part)
            report = sink.finish(result(parts))
            self.assertLessEqual(report['peak_retained_rows'], limit)
            self.assertTrue(all(len(b['rows']) <= limit for b in batches))

    def test_byte_bound_flushes_without_waiting_for_row_limit(self):
        parts, batches = complete_chain(), []
        row = audit_page(*parts[0])['normalized_source_rows'][0]
        cap = max(1024, len(encoded(row))*2-1)
        sink = MinuteBatches(parts[0][3], emit=batches.append, max_bytes=cap)
        for part in parts: add(sink, part)
        report = sink.finish(result(parts))
        self.assertEqual(report['emitted_rows'], 5)
        self.assertLessEqual(report['peak_encoded_row_bytes'], cap)
        self.assertTrue(all(b['encoded_row_bytes'] <= cap for b in batches))
        self.assertGreater(len(batches), 1)

    def test_oversize_single_row_is_sticky_before_emitting_page(self):
        parts, batches = complete_chain(), []
        sink = MinuteBatches(parts[0][3], emit=batches.append, max_bytes=1024)
        def mutate(proof, lookup):
            proof['normalized_source_rows'][0]['raw_json'] = 'x'*16384
            lookup.update(current_rows(proof, parts[0][2], parts[0][3]))
        with self.assertRaisesRegex(QualificationError, 'SINGLE_ROW_BYTE_CAP'):
            add(sink, parts[0], mutate=mutate)
        self.assertEqual(batches, [])
        with self.assertRaisesRegex(QualificationError, 'STICKY_FAILURE'): add(sink, parts[0])

    def test_original_current_lookup_checks_overlap_not_just_written_rows(self):
        parts = complete_chain();sink = MinuteBatches(parts[0][3], emit=lambda batch: None)
        add(sink, parts[0])
        def mutate(proof, lookup):lookup.pop(STAMP+3*MINUTE)
        with self.assertRaisesRegex(QualificationError, 'MISSING_OR_EXTRA_SOURCE_KEY'):
            add(sink, parts[1], mutate=mutate)

    def test_source_revision_is_not_last_write_wins(self):
        part = fixture(revisions=1)
        sink = MinuteBatches(part[3], emit=lambda batch: None)
        with self.assertRaisesRegex(QualificationError, 'REVISION_BLOCKS'): add(sink, part)

    def test_duplicate_page_cannot_be_appended_twice(self):
        parts = complete_chain();sink = MinuteBatches(parts[0][3], emit=lambda batch: None)
        add(sink, parts[0])
        with self.assertRaisesRegex(QualificationError, 'ORDINAL_CURSOR_CHAIN'): add(sink, parts[0])

    def test_wrong_request_cursor_is_not_sorted_away(self):
        parts = complete_chain();sink = MinuteBatches(parts[0][3], emit=lambda batch: None)
        add(sink, parts[0])
        with self.assertRaisesRegex(QualificationError, 'ORDINAL_CURSOR_CHAIN'):
            add(sink, parts[1], mutate=lambda proof, lookup: proof.update(source_cursor=str(STAMP+4*MINUTE)))

    def test_gapped_window_cannot_close_or_gain_publication(self):
        parts = chain();sink = MinuteBatches(parts[0][3], emit=lambda batch: None)
        for part in parts: add(sink, part)
        with self.assertRaisesRegex(QualificationError, 'GRID_NO_SYNTHETIC_FILL'):
            sink.finish(result(parts))

    def test_nonterminal_or_empty_window_is_not_full_coverage(self):
        for parts, status in ((complete_chain()[:1], 'PAGE_COMMITTED_NOT_COMPLETE'),
                ([values(0, None, [])], 'SOURCE_EMPTY_UNRESOLVED')):
            sink = MinuteBatches(parts[0][3], emit=lambda batch: None)
            for part in parts: add(sink, part)
            with self.assertRaisesRegex(QualificationError, 'COMPLETE_ORIGINAL_WINDOW'):
                sink.finish(result(parts, status=status))

    def test_sink_failure_is_not_retried_or_treated_as_flushed(self):
        parts, calls = complete_chain(), []
        def fail(batch):calls.append(batch);raise OSError('injected private sink failure')
        sink = MinuteBatches(parts[0][3], emit=fail, max_rows=1)
        with self.assertRaises(OSError): add(sink, parts[0])
        self.assertEqual(len(calls), 1);self.assertEqual(sink.emitted, 0)
        with self.assertRaisesRegex(QualificationError, 'STICKY_FAILURE'):
            sink.finish(result(parts))
        self.assertEqual(len(calls), 1)

    def test_private_owned_rows_do_not_alias_mutable_caller_proof(self):
        parts, batches = complete_chain(), []
        sink = MinuteBatches(parts[0][3], emit=batches.append)
        proof = add(sink, parts[0]);expected = deepcopy(proof['normalized_source_rows'])
        proof['normalized_source_rows'][0]['quality_flags'].append('caller mutation')
        for part in parts[1:]:add(sink, part)
        sink.finish(result(parts))
        out = {r['time']: r for b in batches for r in b['rows']}
        self.assertTrue(all(out[r['time']] == r for r in expected))

    def test_inputs_not_rewritten_and_closed_sink_not_reopened(self):
        parts, batches = complete_chain(), [];before = deepcopy(parts)
        sink = MinuteBatches(parts[0][3], emit=batches.append)
        for part in parts:add(sink, part)
        window = result(parts);copy = deepcopy(window);sink.finish(window)
        self.assertEqual(parts, before);self.assertEqual(window, copy)
        for action in (lambda: sink.finish(window), lambda: add(sink, parts[0])):
            with self.assertRaisesRegex(QualificationError, 'CLOSED_OR_STICKY'):action()

    def test_complete_window_counts_flags_and_grid_must_match_exactly(self):
        for change in ({'written_rows': True}, {'pages_audited': 9}, {'consumer_released': True},
                {'binding': 'd'*64}, {'final_cursor': '0'}, {'grid_coverage': {}}):
            parts = complete_chain();sink = MinuteBatches(parts[0][3], emit=lambda b: None)
            for part in parts:add(sink, part)
            window = result(parts);window.update(change)
            with self.subTest(change=change), self.assertRaises(QualificationError):sink.finish(window)

    def test_newest_first_owned_rows_required_after_current_checks(self):
        parts = complete_chain();sink = MinuteBatches(parts[0][3], emit=lambda b: None)
        add(sink, parts[0])
        # An unchanged repeated boundary falsely marked written still has
        # a synthetic matching current lookup; the batch order guard refuses it.
        part = values(1, str(STAMP+3*MINUTE), [3, 2, 1])
        with self.assertRaisesRegex(QualificationError, 'STRICTLY_OLDER'):add(sink, part)

    def test_exact_minute_type_and_both_hard_limits_required(self):
        request = complete_chain()[0][3]
        for kwargs in ({'max_rows': True}, {'max_rows': 4097}, {'max_bytes': 8*1024**2+1},
                {'max_bytes': 1}, {'emit': None}):
            options = dict(emit=lambda b: None);options.update(kwargs)
            with self.subTest(kwargs=kwargs), self.assertRaises(QualificationError):
                MinuteBatches(request, **options)
        with self.assertRaises(QualificationError):
            MinuteBatches(fixture(kind='open_interest')[3], emit=lambda b: None)


if __name__ == '__main__':
    unittest.main()
