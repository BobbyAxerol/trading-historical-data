"""Tiny generated grids/SQLite only, not actual V06 coverage certification."""
from dataclasses import asdict, replace
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_acceptance_preparation import audit_ordered_minutes
from collectors.okx.venue_bars import MINUTE, Instrument
from collectors.okx.venue_journal import Request
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_page_acceptance import audit_page
from collectors.okx.venue_readonly_inventory import audit_committed_windows, open_inventory
from collectors.okx.venue_window_acceptance import _DescendingGrid, audit_window
from tests.test_okx_venue_global_reconciliation import seeded
from tests.test_okx_venue_page_acceptance import STAMP, fixture
from tests.test_okx_venue_readonly_inventory import db_pin
from tests.test_okx_venue_window_acceptance import chain, state_for


def request(count=5, *, kind='minute'):
    inst = asdict(Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT'))
    cls = MinuteRequest if kind == 'minute' else Request
    step = MINUTE if kind == 'minute' else 5*MINUTE
    return cls(kind, inst, STAMP, STAMP+count*step)


def rows(*minutes):
    return [dict(time=STAMP+i*MINUTE) for i in minutes]


class GridTests(unittest.TestCase):
    def test_complete_descending_pages_count_overlap_without_sorting_whole_window(self):
        grid = _DescendingGrid(request())
        for page in (rows(3,4), rows(2,3), rows(0,1,2)):
            grid.feed(page)
        result = grid.finish('REQUEST_BOUNDARY_REACHED')
        self.assertEqual((result['selected_rows_seen'], result['unique_grid_points'],
            result['adjacent_page_overlap_rows'], result['missing_grid_points']), (7,5,2,0))
        self.assertTrue(result['requested_grid_complete'])
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=0, leading=0, internal=0, trailing=0))
        for key in ('historical_listing_proof_verified', 'source_history_complete',
                    'data_accepted', 'consumer_released'):
            self.assertFalse(result[key])

    def test_leading_internal_and_tail_gaps_match_existing_ascending_checker(self):
        grid = _DescendingGrid(request())
        grid.feed(rows(3)); grid.feed(rows(1))
        result = grid.finish('REQUEST_BOUNDARY_REACHED')
        native = fixture(records=[[str(STAMP+i*MINUTE),'3','4','2','3','10','1','3','1']
                                  for i in (1,3)])
        proof = audit_page(*native)
        previous = audit_ordered_minutes(proof['normalized_source_rows'],
            Instrument(**native[3].instrument), start_ms=STAMP, end_ms=STAMP+5*MINUTE,
            source_disposition='REQUEST_BOUNDARY_REACHED')
        self.assertEqual(result['missing_grid_points'], previous['missing_minutes'])
        self.assertEqual(result['unique_grid_points'], previous['unique_minutes'])
        self.assertEqual(result['gap_runs'], 3)
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=0, leading=1, internal=1, trailing=1))
        self.assertEqual(result['gap_shape_runs'], result['gap_shape_points'])
        self.assertFalse(result['requested_grid_complete'])

    def test_metrics_keep_native_five_minute_not_minute_grid(self):
        for kind in ('open_interest', 'account_long_short', 'top_account_long_short',
                     'top_position_long_short'):
            with self.subTest(kind=kind):
                grid = _DescendingGrid(request(3, kind=kind))
                grid.feed(rows(10)); grid.feed(rows(0,5))
                result = grid.finish('REQUEST_BOUNDARY_REACHED')
                self.assertEqual(result['step_ms'], 5*MINUTE)
                self.assertEqual(result['unique_grid_points'], 3)
                self.assertTrue(result['requested_grid_complete'])

    def test_metric_request_and_rows_must_align_to_native_grid(self):
        bad = replace(request(2, kind='open_interest'), start_ms=STAMP+MINUTE)
        with self.assertRaisesRegex(QualificationError, 'ALIGNED_REQUEST'):
            _DescendingGrid(bad)
        with self.assertRaisesRegex(QualificationError, 'EXACT_GRID'):
            _DescendingGrid(request(2, kind='open_interest')).feed(rows(1))

    def test_expiry_clips_effective_window_not_requested_history(self):
        inst = asdict(Instrument('ETH-USD-261101', 'FUTURES', 'ETH', 'USD', STAMP+3*MINUTE))
        grid = _DescendingGrid(replace(request(), instrument=inst))
        grid.feed(rows(0,1,2)); result = grid.finish('REQUEST_BOUNDARY_REACHED')
        self.assertEqual(result['expected_grid_points'], 3)
        self.assertTrue(result['effective_grid_complete'])
        self.assertFalse(result['requested_grid_complete'])

    def test_half_open_and_expiry_boundary_rows_are_refused(self):
        for minute in (-1, 5):
            with self.subTest(minute=minute), self.assertRaisesRegex(QualificationError, 'EXACT_GRID'):
                _DescendingGrid(request()).feed(rows(minute))

    def test_empty_partial_and_unstarted_remain_unresolved_even_if_grid_happens_full(self):
        for disposition in ('SOURCE_EMPTY_UNRESOLVED', 'PAGE_COMMITTED_NOT_COMPLETE', 'IN_PROGRESS'):
            with self.subTest(disposition=disposition):
                grid = _DescendingGrid(request(1)); grid.feed(rows(0))
                self.assertFalse(grid.finish(disposition)['requested_grid_complete'])
        grid = _DescendingGrid(request(5)); grid.feed([])
        result = grid.finish('SOURCE_EMPTY_UNRESOLVED')
        self.assertEqual(result['missing_grid_points'], 5)
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=5, leading=0, internal=0, trailing=0))
        self.assertEqual(result['gap_shape_runs'],
            dict(whole_window=1, leading=0, internal=0, trailing=0))
        self.assertFalse(result['effective_grid_complete'])

    def test_gap_witnesses_bounded_not_history_sized(self):
        grid = _DescendingGrid(request(40))
        for minute in range(39,-1,-2): grid.feed(rows(minute))
        result = grid.finish('REQUEST_BOUNDARY_REACHED')
        self.assertEqual(result['missing_grid_points'], 20)
        self.assertEqual(result['gap_runs'], 20)
        self.assertEqual(len(result['gap_witnesses']), 8)
        self.assertTrue(result['gap_witnesses_capped'])
        # Shape totals retain ALL gaps, not just the eight physical witnesses.
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=0, leading=1, internal=19, trailing=0))
        self.assertEqual(result['gap_shape_runs'], result['gap_shape_points'])

    def test_all_small_sparse_grids_have_exact_cardinality_with_page_overlap(self):
        for mask in range(64):
            chosen = [i for i in range(6) if mask & (1 << i)]
            grid = _DescendingGrid(request(6))
            for stamp in reversed(chosen):
                grid.feed(rows(stamp)); grid.feed(rows(stamp))
            result = grid.finish('REQUEST_BOUNDARY_REACHED')
            self.assertEqual(result['unique_grid_points'], len(chosen))
            self.assertEqual(result['missing_grid_points'], 6-len(chosen))
            self.assertEqual(result['adjacent_page_overlap_rows'], len(chosen))
            self.assertEqual(result['requested_grid_complete'], mask == 63)
            # Independent small ascending oracle; production keeps no time set.
            missing = [i for i in range(6) if i not in chosen]
            expected_points = dict(whole_window=0, leading=0, internal=0, trailing=0)
            expected_runs = expected_points.copy()
            starts = [i for i in missing if i-1 not in missing]
            for first in starts:
                stop = first+1
                while stop in missing: stop += 1
                shape = ('whole_window' if first == 0 and stop == 6 else
                    'leading' if first == 0 else 'trailing' if stop == 6 else 'internal')
                expected_points[shape] += stop-first
                expected_runs[shape] += 1
            self.assertEqual(result['gap_shape_points'], expected_points)
            self.assertEqual(result['gap_shape_runs'], expected_runs)

    def test_gap_shape_points_use_native_metrics_grid_not_minute_duration(self):
        grid = _DescendingGrid(request(3, kind='open_interest'))
        grid.feed(rows(5))
        result = grid.finish('SOURCE_EMPTY_UNRESOLVED')
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=0, leading=1, internal=0, trailing=1))
        self.assertFalse(result['requested_grid_complete'])

    def test_trailing_gap_uses_effective_expiry_without_inventing_post_expiry_rows(self):
        inst = asdict(Instrument('ETH-USD-261101', 'FUTURES', 'ETH', 'USD', STAMP+3*MINUTE))
        grid = _DescendingGrid(replace(request(), instrument=inst))
        grid.feed(rows(1))
        result = grid.finish('REQUEST_BOUNDARY_REACHED')
        self.assertEqual(result['expected_grid_points'], 3)
        self.assertEqual(result['gap_shape_points'],
            dict(whole_window=0, leading=1, internal=0, trailing=1))
        self.assertFalse(result['historical_listing_proof_verified'])
        self.assertFalse(result['requested_grid_complete'])

    def test_boolean_float_missing_duplicate_and_unsorted_keys_refused(self):
        for page in ([{'time':True}], [{'time':float(STAMP)}], [{}], rows(1,1), rows(2,1)):
            with self.subTest(page=page), self.assertRaises(QualificationError):
                _DescendingGrid(request()).feed(page)

    def test_cannot_revisit_newer_keys_across_pages(self):
        grid = _DescendingGrid(request()); grid.feed(rows(2,3))
        with self.assertRaisesRegex(QualificationError, 'NEWEST_FIRST'):
            grid.feed(rows(1,3))

    def test_page_bounds_are_300_minutes_or_100_metrics_not_unlimited(self):
        for count, kind, size in ((301,'minute',301), (101,'open_interest',101)):
            with self.subTest(kind=kind), self.assertRaisesRegex(QualificationError, 'BOUNDED_PAGE'):
                _DescendingGrid(request(count,kind=kind)).feed([{}]*size)
        for count, kind, step in ((300,'minute',1),(100,'open_interest',5)):
            grid = _DescendingGrid(request(count,kind=kind))
            grid.feed(rows(*range(0,count*step,step)))
            self.assertTrue(grid.finish('REQUEST_BOUNDARY_REACHED')['requested_grid_complete'])

    def test_opt_in_window_connection_consumes_original_pages_once(self):
        parts = chain(); calls = []; forwarded = []
        def checked(page, req):
            calls.append(page['ordinal']); return audit_page(*parts[page['ordinal']])
        result = audit_window(state_for(parts), parts[0][3], (p[2] for p in parts),
            audit=checked, consume=lambda batch:forwarded.extend(r['time'] for r in batch),
            reconcile_grid=True)
        self.assertEqual(calls, [0,1,2])
        self.assertEqual(len(forwarded), 4)
        self.assertEqual(result['grid_coverage']['unique_grid_points'], 3)
        self.assertEqual(result['grid_coverage']['missing_grid_points'], 2)
        self.assertFalse(result['grid_coverage']['requested_grid_complete'])
        self.assertFalse(result['data_accepted'])

    def test_zero_page_state_counts_whole_requested_gap_without_auditor_call(self):
        part = fixture(); state = state_for([part]); state.update(pages=0,cursor=None,status='IN_PROGRESS')
        result = audit_window(state, part[3], (), audit=lambda *args:self.fail('no IO'),
            consume=lambda *args:self.fail('no rows'), reconcile_grid=True)
        self.assertEqual(result['grid_coverage']['missing_grid_points'], 5)
        self.assertFalse(result['grid_coverage']['requested_grid_complete'])

    def test_native_metric_page_integrates_with_existing_exact_projection(self):
        part = fixture(kind='open_interest', records=[[str(STAMP),'10','.1','300']])
        result = audit_window(state_for([part]), part[3], [part[2]],
            audit=lambda *args:audit_page(*part), consume=lambda _:None, reconcile_grid=True)
        self.assertTrue(result['grid_coverage']['requested_grid_complete'])
        self.assertEqual(result['grid_coverage']['expected_grid_points'], 1)

    def test_default_window_api_does_not_add_new_certificate(self):
        parts = chain()
        result = audit_window(state_for(parts), parts[0][3], (p[2] for p in parts),
            audit=lambda p,r:audit_page(*parts[p['ordinal']]), consume=lambda _:None)
        self.assertNotIn('grid_coverage', result)

    def test_inventory_counts_gaps_in_same_audit_without_an_extra_select_or_payload_pass(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); parts,_=seeded(root); before=db_pin(root); reports=[]; calls=[]
            with open_inventory(root,before,kind='minute',guard=lambda:None,
                    terminal_guard=lambda:None,charge=lambda *args:None) as inv:
                queries=[]; inv._db.set_trace_callback(queries.append)
                def checked(page, req):
                    calls.append(page['ordinal']); return audit_page(*parts[page['ordinal']])
                result = audit_committed_windows(inv, audit=checked, consume=lambda *args:None,
                    report=reports.append, reconcile_current=True, reconcile_coverage=True)
                self.assertEqual(sum('COUNT(*)' in q for q in queries), 6)
                self.assertEqual(sum('event_key IN (' in q for q in queries), 3)
            self.assertEqual(calls, [0,1,2])
            self.assertEqual(result['requested_window_unique_grid_points'], 3)
            self.assertEqual(result['requested_window_missing_grid_points'], 2)
            self.assertEqual(result['requested_windows_with_complete_grid'], 0)
            # The original seeded chain contains minutes 0, 2 and 3 of [0,5).
            self.assertEqual(result['requested_window_gap_shape_points'],
                dict(whole_window=0, leading=0, internal=1, trailing=1))
            self.assertEqual(result['requested_window_gap_shape_runs'],
                result['requested_window_gap_shape_points'])
            self.assertFalse(result['data_accepted']); self.assertFalse(result['consumer_released'])
            self.assertEqual(reports[0]['grid_coverage']['missing_grid_points'], 2)
            self.assertEqual(db_pin(root), before)

    def test_inventory_default_does_not_claim_gap_shapes_without_grid_audit(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); parts, _ = seeded(root)
            with open_inventory(root, db_pin(root), kind='minute', guard=lambda:None,
                    terminal_guard=lambda:None, charge=lambda *args:None) as inv:
                result = audit_committed_windows(inv,
                    audit=lambda page, req:audit_page(*parts[page['ordinal']]),
                    consume=lambda *args:None, report=lambda _:None)
            self.assertIsNone(result['requested_window_gap_shape_points'])
            self.assertIsNone(result['requested_window_gap_shape_runs'])
            self.assertFalse(result['data_accepted'])

    def test_inventory_requires_current_reconciliation_before_coverage(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); seeded(root)
            with open_inventory(root,db_pin(root),kind='minute',guard=lambda:None,
                    terminal_guard=lambda:None,charge=lambda *args:None) as inv:
                with self.assertRaisesRegex(QualificationError, 'EXPLICIT_STREAM_CONNECTION'):
                    audit_committed_windows(inv, audit=lambda *args:self.fail('no payload'),
                        consume=lambda *args:None,report=lambda _:None,reconcile_coverage=True)

    def test_full_time_grid_never_bypasses_changed_source_digest(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); parts,_=seeded(root)
            with open_inventory(root,db_pin(root),kind='minute',guard=lambda:None,
                    terminal_guard=lambda:None,charge=lambda *args:None) as inv:
                def changed(page, req):
                    proof=audit_page(*parts[page['ordinal']])
                    proof['normalized_source_rows'][0]['raw_json']='[]'
                    return proof
                with self.assertRaisesRegex(QualificationError, 'NATIVE_DIGEST_OR_POINTER'):
                    audit_committed_windows(inv,audit=changed,consume=lambda *args:None,
                        report=lambda _:None,reconcile_current=True,reconcile_coverage=True)

    def test_foreign_option_type_refused_before_any_payload(self):
        parts=chain()
        for option in (1,None,'yes'):
            with self.subTest(option=option), self.assertRaisesRegex(QualificationError, 'EXPLICIT_OPTION'):
                audit_window(state_for(parts),parts[0][3],(),audit=lambda *args:self.fail('no payload'),
                    consume=lambda _:None,reconcile_grid=option)


if __name__ == '__main__':
    unittest.main()
