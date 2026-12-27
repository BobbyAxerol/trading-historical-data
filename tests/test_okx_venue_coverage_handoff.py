"""Tiny generated metadata only; never actual source or reader acceptance."""
from copy import deepcopy
from dataclasses import asdict
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_capture_acceptance import planned_requests
from collectors.okx.venue_coverage_handoff import review_retained_coverage
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_page_acceptance import request_binding
from collectors.okx.venue_window_acceptance import _DescendingGrid

START = 1793491200000


def fixture(*, missing=(), empty=False, partial=False, delivery=False):
    inst = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')
    if delivery:
        inst = Instrument('ETH-USD-261101', 'FUTURES', 'ETH', 'USD', START+5*MINUTE)
    requests = [MinuteRequest('minute', asdict(inst), START+i*5*MINUTE,
                             START+(i+1)*5*MINUTE) for i in range(2)]
    metric_inst = asdict(Instrument('BTC-USDT-SWAP', 'SWAP', 'BTC', 'USDT'))
    requests.append(Request('open_interest', metric_inst, START, START+10*MINUTE))
    plan = dict(minute=dict(tasks=[dict(symbol=r.instrument['inst_id'], start_ms=r.start_ms,
        end_ms=r.end_ms, request=asdict(r)) for r in requests[:2]]),
        metrics=dict(tasks=[asdict(requests[2])]))
    capture = dict(status='CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE', tasks_total=3,
        consumer_released=False, source_history_complete=False, quarantines={},
        journal_summaries=dict(minute=[], metrics=[]))
    reports = []
    for index, req in enumerate(requests):
        if index in missing: continue
        binding, _ = request_binding(req)
        kind = 'minute' if req.kind == 'minute' else 'metrics'
        grid = _DescendingGrid(req)
        stamps = list(range(grid.start, grid.end, grid.step))
        if empty: stamps = []
        if partial and stamps: stamps = stamps[1:]
        grid.feed([dict(time=t) for t in stamps])
        status = ('PAGE_COMMITTED_NOT_COMPLETE' if partial else
                  'REQUEST_BOUNDARY_REACHED' if stamps else 'SOURCE_EMPTY_UNRESOLVED')
        coverage = grid.finish(status)
        series = encoded([req.kind, req.instrument['inst_id']]).decode()
        cursor = str(stamps[0]) if stamps else None
        saved = dict(binding=binding, series=series, pages=1, rows=len(stamps),
            revisions=0, unchanged=0, cursor=cursor, status=status)
        capture['journal_summaries'][kind].append(saved)
        reports.append(dict(binding=binding, series=series, kind=kind,
            status='WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE', pages_audited=1,
            selected_source_rows=len(stamps), written_rows=len(stamps), unchanged_rows=0,
            revision_rows=0, final_cursor=cursor, source_disposition=status,
            cursor_chain_verified=True, request_boundary_reached=status=='REQUEST_BOUNDARY_REACHED',
            revision_blocks_clean_candidate=False, source_history_complete=False,
            data_accepted=False, consumer_released=False, grid_coverage=coverage))
    planned = planned_requests(plan); seen = {r['binding'] for r in reports}
    audit = dict(status='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE',
        data_accepted=False, consumer_released=False, source_history_complete=False,
        compaction_performed=False, reader_benchmark_performed=False,
        planned_tasks=3, initialized_windows=len(seen), uninitialized_tasks=3-len(seen),
        uninitialized_bindings=sorted(set(planned)-seen), pages_audited=len(reports),
        unresolved_pending_rows=0, journals={})
    for kind in ('minute', 'metrics'):
        rows = [r for r in reports if r['kind'] == kind]
        audit['journals'][kind] = dict(global_current_cardinality_verified=True,
            current_events_reconciled=True, global_revision_table_empty=True,
            windows=len(rows), pages=len(rows), written_rows=sum(r['written_rows'] for r in rows),
            selected_source_rows=sum(r['selected_source_rows'] for r in rows), revision_rows=0,
            requested_window_unique_grid_points=sum(r['grid_coverage']['unique_grid_points'] for r in rows),
            requested_window_missing_grid_points=sum(r['grid_coverage']['missing_grid_points'] for r in rows))
    return plan, capture, audit, reports


class CoverageHandoffTests(unittest.TestCase):
    def review(self, values=None):
        emitted = []
        result = review_retained_coverage(*(fixture() if values is None else values), emit=emitted.append)
        return result, emitted

    def test_clean_grid_nominates_preparation_never_release_or_lifecycle(self):
        result, emitted = self.review()
        self.assertEqual(sum(g['canonical_preparation_windows'] for g in result['series']), 3)
        self.assertTrue(all(r['status']=='CANONICAL_PREPARATION_REVIEW_ONLY' for r in emitted))
        for key in ('source_history_complete','data_accepted','consumer_released',
                    'runtime_authorized','physical_source_proof_verified'):
            self.assertIs(result[key], False)
        self.assertEqual((result['provider_gets'], result['runtime_writes'], result['raw_deleted']), (0,0,0))

    def test_no_input_mutation_or_eager_report_collection(self):
        values = fixture(); before = deepcopy(values); calls = []
        def stream():
            for report in values[3]:
                calls.append(report['binding']); yield report
        review_retained_coverage(*values[:3], stream())
        self.assertEqual(len(calls),3); self.assertEqual(values,before)

    def test_foreign_duplicate_and_missing_reports_refused(self):
        for mode in ('foreign','duplicate','missing'):
            values=fixture(); reports=values[3]
            if mode=='foreign': reports[0]['binding']='a'*64
            if mode=='duplicate': reports.append(reports[0])
            if mode=='missing': reports.pop()
            with self.subTest(mode=mode),self.assertRaises(QualificationError): self.review(values)

    def test_capture_cursor_or_counts_drift_refused(self):
        for key, value in (('cursor','1'),('rows',8),('pages',2),('unchanged',1)):
            values=fixture(); values[1]['journal_summaries']['minute'][0][key]=value
            with self.subTest(key=key),self.assertRaisesRegex(QualificationError,'CAPTURE_DRIFT'):
                self.review(values)

    def test_native_grid_and_integer_cardinality_cannot_be_forged(self):
        for key,value in (('step_ms',MINUTE*5),('requested_start_ms',START+MINUTE),
                          ('unique_grid_points',True),('missing_grid_points',0.0),
                          ('selected_rows_seen',99),('expected_grid_points',6)):
            values=fixture(); values[3][0]['grid_coverage'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError): self.review(values)

    def test_boolean_completeness_claims_must_match_original_source(self):
        for key,value in (('effective_grid_complete',False),('requested_grid_complete',1),
                          ('historical_listing_proof_verified',True)):
            values=fixture(); values[3][0]['grid_coverage'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError): self.review(values)

    def test_whole_series_quarantine_keeps_even_later_complete_windows_masked(self):
        values=fixture(); report=values[3][0]
        values[1]['quarantines']={'symbol:ETH-USDT-SWAP':dict(binding=report['binding'],
            symbol='ETH-USDT-SWAP',journal='minute',reason='OKX_PRE_LISTING_ROW')}
        result, emitted=self.review(values)
        minute=next(g for g in result['series'] if g['kind']=='minute')
        self.assertEqual((minute['canonical_preparation_windows'],minute['unresolved_windows']), (0,2))
        self.assertTrue(all('RETAINED_QUARANTINE_NO_MASK_REMOVAL' in r['blockers']
            for r in emitted if 'ETH-USDT-SWAP' in r['series']))
        self.assertEqual(next(g for g in result['series'] if g['kind']=='open_interest')
                         ['canonical_preparation_windows'],1)

    def test_binding_only_pagination_quarantine_is_not_expanded_to_other_windows(self):
        values=fixture(); binding=values[3][0]['binding']
        values[1]['quarantines']={'binding:'+binding:dict(binding=binding,
            symbol='ETH-USDT-SWAP',journal='minute',reason='VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS')}
        result,_=self.review(values)
        self.assertEqual(next(g for g in result['series'] if g['kind']=='minute')
                         ['canonical_preparation_windows'],1)

    def test_unknown_delivery_listing_stays_blocked_even_with_complete_grid(self):
        result, _=self.review(fixture(delivery=True))
        delivery=next(g for g in result['series'] if g['market']=='FUTURES')
        self.assertEqual(delivery['canonical_preparation_windows'],0)
        self.assertEqual(delivery['reasons']['DATED_CONTRACT_LISTING_UNKNOWN'],2)

    def test_metrics_keep_five_minute_points_not_minute_interpolation(self):
        result,_=self.review()
        metric=next(g for g in result['series'] if g['kind']=='open_interest')
        self.assertEqual(metric['retained_rows'],2)
        self.assertEqual(metric['complete_requested_grid_windows'],1)

    def test_empty_source_not_eof_or_complete(self):
        result,emitted=self.review(fixture(empty=True))
        self.assertEqual(sum(g['canonical_preparation_windows'] for g in result['series']),0)
        self.assertTrue(all('ORIGINAL_REQUEST_NOT_COMPLETE' in row['blockers'] for row in emitted))

    def test_nonterminal_checkpoint_does_not_drain_pending(self):
        values=fixture(partial=True);values[2]['unresolved_pending_rows']=3
        result,emitted=self.review(values)
        self.assertEqual(result['unresolved_pending_rows'],3)
        self.assertTrue(all('NONTERMINAL_CHECKPOINT_PENDING_RECOVERY_REQUIRED' in r['blockers']
                            for r in emitted))

    def test_uninitialized_request_is_emitted_separately_not_hidden_by_minmax(self):
        result,emitted=self.review(fixture(missing=(1,)))
        self.assertEqual((result['planned_windows'],result['initialized_windows'],
                          result['uninitialized_windows']), (3,2,1))
        self.assertEqual(sum('NOT_INITIALIZED_NOT_EOF' in r['blockers'] for r in emitted),1)

    def test_aggregate_and_current_reconciliation_must_match(self):
        for key,value in (('pages',3),('written_rows',9),('requested_window_unique_grid_points',11),
                          ('current_events_reconciled',False),('global_revision_table_empty',False)):
            values=fixture();values[2]['journals']['minute'][key]=value
            with self.subTest(key=key),self.assertRaisesRegex(QualificationError,'AGGREGATES'):
                self.review(values)

    def test_audit_cannot_omit_an_uninitialized_task(self):
        values=fixture(missing=(1,));values[2]['uninitialized_bindings']=[]
        with self.assertRaisesRegex(QualificationError,'PLAN_AUDIT_TOTALS'):self.review(values)

    def test_unknown_or_boolean_pending_accounting_is_not_zero(self):
        for value in (None, True, -1, 0.0):
            values=fixture();values[2]['unresolved_pending_rows']=value
            with self.subTest(value=value),self.assertRaises(QualificationError):self.review(values)

    def test_original_report_is_not_allowed_to_claim_a_consumer_release(self):
        values=fixture();values[3][0]['consumer_released']=True
        with self.assertRaisesRegex(QualificationError,'ORIGINAL_REPORT'):self.review(values)

    def test_sink_failure_propagates_once_without_retry(self):
        calls=[]
        def sink(row):calls.append(row);raise RuntimeError('finite sink stop')
        with self.assertRaisesRegex(RuntimeError,'finite sink stop'):
            review_retained_coverage(*fixture(),emit=sink)
        self.assertEqual(len(calls),1)

    def test_foreign_quarantine_or_identity_is_rejected(self):
        values=fixture();binding=values[3][0]['binding']
        values[1]['quarantines']={'symbol:BTC-USDT-SWAP':dict(binding=binding,
            symbol='BTC-USDT-SWAP',journal='minute',reason='OKX_PRE_LISTING_ROW')}
        with self.assertRaisesRegex(QualificationError,'QUARANTINE_IDENTITY'):self.review(values)

    def test_wrong_journal_cannot_be_relabelled(self):
        values=fixture();values[3][0]['kind']='metrics'
        with self.assertRaisesRegex(QualificationError,'JOURNAL_KIND'):self.review(values)
