"""Tiny generated two-journal integration; never actual V06 acceptance."""
from copy import deepcopy
from dataclasses import asdict, replace
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_capture_acceptance import (
    planned_requests, reconcile_original_capture, retained_windows,
)
from collectors.okx.venue_page_acceptance import audit_page, request_binding
from tests.test_okx_venue_page_acceptance import fixture, STAMP
from tests.test_okx_venue_current_acceptance import current_rows
from tests.test_okx_venue_readonly_inventory import create, db_pin
from tests.test_okx_venue_window_acceptance import chain, state_for


def task(request):
    return dict(symbol=request.instrument['inst_id'], start_ms=request.start_ms,
        end_ms=request.end_ms, request=asdict(request))


def summary(parts, state):
    return dict(binding=state['binding'], cursor=state['cursor'],
        series=state['series'], status=state['status'], pages=len(parts),
        rows=sum(p[2]['written'] for p in parts),
        revisions=sum(p[2]['revisions'] for p in parts),
        unchanged=sum(p[2]['unchanged'] for p in parts))


class CaptureAcceptanceTests(unittest.TestCase):
    def data(self):
        minute = chain()
        metric = [fixture(kind='open_interest', records=[[str(STAMP), '10', '.1', '300']])]
        parts = dict(minute=minute, metrics=metric)
        states = {kind: state_for(values) for kind, values in parts.items()}
        plan = dict(minute=dict(tasks=[task(minute[0][3])]),
            metrics=dict(tasks=[asdict(metric[0][3])]))
        capture = dict(status='CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE',
            tasks_total=2, consumer_released=False, source_history_complete=False,
            journal_summaries={kind: [summary(values, states[kind])]
                for kind, values in parts.items()})
        return parts, states, plan, capture

    def run_fixture(self, *, change=None, audit_change=None, witness_change=None):
        parts, states, plan, capture = self.data()
        with tempfile.TemporaryDirectory() as folder:
            roots, pins, lookup = {}, {}, {}
            for kind, values in parts.items():
                root = Path(folder)/kind; root.mkdir(); roots[kind] = root
                create(root, parts=values, state=states[kind]); current = {}
                for value in values:
                    proof = audit_page(*value)
                    checked = current_rows(proof, value[2], value[3])
                    for stamp in proof['written_source_times']:
                        current[stamp] = checked[stamp]
                    lookup[(kind, value[2]['ordinal'])] = value
                with sqlite3.connect(root/'journal.sqlite') as db:
                    db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                        (tuple(value.values()) for value in current.values()))
                pins[kind] = db_pin(root)
            if change: change(plan, capture, roots, pins)
            reports, witnesses, calls = [], [], []
            def audited(root, page, request, **kwargs):
                calls.append((root.name, page['ordinal']))
                proof = audit_page(*lookup[(root.name, page['ordinal'])])
                if audit_change: audit_change(proof)
                return proof
            def witnessed(value):
                witnesses.append(value)
                if witness_change: witness_change(value)
            result = reconcile_original_capture(roots, pins, plan, capture,
                guard=lambda: None, terminal_guard=lambda: None,
                charge=lambda kind, size: None, witness=witnessed, report=reports.append,
                page_auditor=audited)
            for kind, root in roots.items(): self.assertEqual(db_pin(root), pins[kind])
            return result, reports, witnesses, calls

    def test_real_generated_sqlite_both_journals_all_overlap_and_native_grids(self):
        result, reports, witnesses, calls = self.run_fixture()
        self.assertEqual(result['pages_audited'], 4)
        self.assertEqual(result['initialized_windows'], 2)
        self.assertEqual(result['uninitialized_tasks'], 0)
        self.assertEqual(len(reports), 2); self.assertEqual(len(witnesses), 4)
        self.assertEqual(len(set(calls)), 4)
        self.assertEqual(result['journals']['minute']['page_current_rows_checked'], 4)
        self.assertEqual(result['journals']['minute']['written_rows'], 3)
        self.assertEqual(result['journals']['metrics']['requested_window_unique_grid_points'], 1)
        self.assertTrue(all(r['current_events_reconciled'] for r in result['journals'].values()))
        for key in ('data_accepted', 'source_history_complete', 'consumer_released',
                    'compaction_performed', 'reader_benchmark_performed'):
            self.assertFalse(result[key])

    def test_uninitialized_planned_window_remains_missing_not_eof(self):
        def change(plan, capture, roots, pins):
            request = replace(chain()[0][3], start_ms=STAMP+60000)
            plan['minute']['tasks'].append(task(request)); capture['tasks_total'] += 1
        result, *_ = self.run_fixture(change=change)
        self.assertEqual(result['uninitialized_tasks'], 1)
        self.assertFalse(result['uninitialized_means_eof'])

    def test_current_table_or_digest_change_fails_not_a_plan_only_pass(self):
        def change(plan, capture, roots, pins):
            with sqlite3.connect(roots['minute']/'journal.sqlite') as db:
                db.execute("UPDATE current_events SET digest=?", ('e'*64,))
            pins['minute'] = db_pin(roots['minute'])
        with self.assertRaises(QualificationError): self.run_fixture(change=change)

    def test_mismatched_window_summary_refused_before_payload(self):
        def change(plan, capture, roots, pins):
            capture['journal_summaries']['minute'][0]['pages'] += 1
        with patch('collectors.okx.venue_capture_acceptance.audit_committed_windows') as scanned:
            with self.assertRaisesRegex(QualificationError, 'TERMINAL_SUMMARY_DRIFT'):
                self.run_fixture(change=change)
            scanned.assert_not_called()

    def test_foreign_plan_or_replaced_instrument_is_refused(self):
        for key in ('start_ms', 'end_ms'):
            def change(plan, capture, roots, pins):
                request = chain()[0][3]
                plan['minute']['tasks'][0] = task(replace(request, **{key:getattr(request,key)+60000}))
            with self.subTest(key=key), self.assertRaises(QualificationError):
                self.run_fixture(change=change)

    def test_wrong_terminal_counts_do_not_become_actual_audit_result(self):
        for key in ('rows', 'revisions', 'unchanged'):
            def change(plan, capture, roots, pins):
                capture['journal_summaries']['minute'][0][key] += 1
            with self.subTest(key=key), self.assertRaisesRegex(QualificationError, 'COUNTS_DRIFT'):
                self.run_fixture(change=change)

    def test_duplicate_planned_binding_or_task_request_disagreement_refused(self):
        _, _, original, _ = self.data()
        for change in (lambda p:p['minute']['tasks'].append(p['minute']['tasks'][0]),
                       lambda p:p['minute']['tasks'][0].update(symbol='BTC-USDT-SWAP')):
            plan = deepcopy(original); change(plan)
            with self.assertRaises(QualificationError): planned_requests(plan)

    def test_non_object_planned_task_refused_before_request_access(self):
        for kind in ('minute', 'metrics'):
            _, _, plan, _ = self.data()
            plan[kind]['tasks'] = [None]
            with self.subTest(kind=kind), self.assertRaisesRegex(
                    QualificationError, 'EXACT_PLANNED_TASK'):
                planned_requests(plan)

    def test_retained_summary_duplicates_unknown_or_wrong_journal_refused(self):
        _, _, plan, original = self.data(); requests = planned_requests(plan)
        for change in (lambda c:c['journal_summaries']['minute'].append(c['journal_summaries']['minute'][0]),
                       lambda c:c['journal_summaries']['minute'][0].update(binding='f'*64),
                       lambda c:c['journal_summaries']['metrics'].append(c['journal_summaries']['minute'][0])):
            capture = deepcopy(original); change(capture)
            with self.assertRaises(QualificationError): retained_windows(capture, requests)

    def test_wrong_total_released_or_history_complete_capture_refused(self):
        for key, value in [('tasks_total', 3), ('consumer_released', True),
                           ('source_history_complete', True), ('status', 'ACCEPTED')]:
            def change(plan, capture, roots, pins): capture[key] = value
            with self.subTest(key=key), self.assertRaisesRegex(QualificationError, 'TERMINAL_PLAN_BINDING'):
                self.run_fixture(change=change)

    def test_witness_or_budget_failure_propagates_without_retry(self):
        calls = []
        def refuse(value): calls.append(value); raise RuntimeError('EVIDENCE_CAP')
        with self.assertRaisesRegex(RuntimeError, 'EVIDENCE_CAP'):
            self.run_fixture(witness_change=refuse)
        self.assertEqual(len(calls), 1)

    def test_real_terminal_callback_refusal_precedes_original_inventory_open(self):
        def refuse(): raise RuntimeError('WRITER_RUNNING')
        with patch('collectors.okx.venue_capture_acceptance.open_inventory') as opened:
            with self.assertRaisesRegex(RuntimeError, 'WRITER_RUNNING'):
                reconcile_original_capture(dict(minute='/not/opened', metrics='/not/opened'),
                    dict(minute={}, metrics={}), {}, {}, guard=lambda: None,
                    terminal_guard=refuse, charge=lambda *a:None,
                    witness=lambda value:None, report=lambda value:None)
            opened.assert_not_called()
