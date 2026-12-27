"""Tiny generated window fixtures; no private journal or Arrow imports."""
from dataclasses import asdict
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import MINUTE
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import audit_page
from collectors.okx.venue_window_acceptance import audit_window
from tests.test_okx_venue_page_acceptance import STAMP, fixture


def values(ordinal, cursor, minutes, *, unchanged=0, revisions=0):
    records=[[str(STAMP+i*MINUTE),'3','4','2','3','10','1','3','1'] for i in minutes]
    raw,rows,page,request=fixture(records=records,revisions=revisions)
    doc=json.loads(raw);doc['cursor']=cursor;raw=encoded(doc)
    if unchanged:
        rows=rows[:-unchanged]
    prefix=page['binding']+'/page-'+format(ordinal,'06d')
    page.update(ordinal=ordinal,raw_path=prefix+'.json',raw_sha=hashlib.sha256(raw).hexdigest(),
        part_path=prefix+'.parquet' if rows else None,part_sha='b'*64 if rows else None,
        written=len(rows),unchanged=unchanged)
    return raw,rows,page,request


def chain():
    return [values(0,None,[3]), values(1,str(STAMP+3*MINUTE),[3,2],unchanged=1),
        values(2,str(STAMP+2*MINUTE),[0])]


def state_for(parts, *, status='REQUEST_BOUNDARY_REACHED'):
    request=parts[0][3]
    proof=audit_page(*parts[-1]);cursor=proof['next_cursor']
    return dict(binding=parts[0][2]['binding'],request=encoded(asdict(request)).decode(),
        series=encoded([request.kind,request.instrument['inst_id']]).decode(),
        cursor=str(cursor) if cursor is not None else None,pages=len(parts),status=status)


class WindowTests(unittest.TestCase):
    def run_chain(self, parts=None, *, state=None, audit=None, consume=lambda rows:None):
        parts=chain() if parts is None else parts
        lookup={item[2]['ordinal']:item for item in parts}
        return audit_window(state_for(parts) if state is None else state,parts[0][3],
            (item[2] for item in parts),
            audit=(lambda page,request:audit_page(*lookup[page['ordinal']])) if audit is None else audit,
            consume=consume)

    def test_exact_cursor_chain_forwards_unchanged_source_without_coverage_claim(self):
        forwarded=[]
        result=self.run_chain(consume=lambda rows:forwarded.extend(r['time'] for r in rows))
        self.assertEqual(result['pages_audited'],3)
        self.assertEqual((result['source_rows'],result['written_rows'],result['unchanged_rows']),(4,3,1))
        self.assertEqual(forwarded.count(STAMP+3*MINUTE),2)
        self.assertTrue(result['cursor_chain_verified']);self.assertTrue(result['request_boundary_reached'])
        for key in ('current_events_reconciled','cross_file_coverage_verified',
                'source_history_complete','data_accepted','consumer_released','direct_io'):
            self.assertFalse(result[key],key)

    def test_partial_chain_remains_partial_not_full_history(self):
        parts=chain()[:1];state=state_for(parts,status='PAGE_COMMITTED_NOT_COMPLETE')
        result=self.run_chain(parts,state=state)
        self.assertFalse(result['request_boundary_reached']);self.assertFalse(result['data_accepted'])

    def test_source_empty_preserves_cursor_and_unresolved_status(self):
        parts=[chain()[0],values(1,str(STAMP+3*MINUTE),[])]
        result=self.run_chain(parts,state=state_for(parts,status='SOURCE_EMPTY_UNRESOLVED'))
        self.assertEqual(result['source_disposition'],'SOURCE_EMPTY_UNRESOLVED')
        self.assertEqual(result['final_cursor'],str(STAMP+3*MINUTE))
        self.assertFalse(result['request_boundary_reached'])

    def test_zero_page_window_never_claims_payload_acceptance(self):
        parts=chain();state=state_for(parts);state.update(pages=0,cursor=None,status='IN_PROGRESS')
        def unexpected(*args):raise AssertionError('empty window must not invoke IO callback')
        result=audit_window(state,parts[0][3],iter(()),audit=unexpected,consume=unexpected)
        self.assertEqual(result['status'],'EMPTY_WINDOW_STATE_NOT_ACCEPTED')
        self.assertFalse(result['cursor_chain_verified'])

    def test_page_ordinal_gap_is_refused_before_auditing_next_file(self):
        parts=chain();parts[1][2]['ordinal']=2;calls=[]
        def audited(page,request):calls.append(page['ordinal']);return audit_page(*parts[0])
        with self.assertRaises(QualificationError):
            self.run_chain(parts,audit=audited)
        self.assertEqual(calls,[0])

    def test_duplicate_or_reversed_page_is_not_silently_sorted(self):
        original=chain();state=state_for(original)
        for parts in ([original[0],original[0]],list(reversed(original))):
            with self.subTest(ordinals=[p[2]['ordinal'] for p in parts]),self.assertRaises(QualificationError):
                self.run_chain(parts,state=state)

    def test_missing_committed_page_blocks_final_checkpoint(self):
        parts=chain();state=state_for(parts)
        with self.assertRaisesRegex(QualificationError,'FINAL_CHECKPOINT'):
            self.run_chain(parts[:2],state=state)

    def test_extra_page_is_not_audited_past_admitted_count(self):
        parts=chain();state=state_for(parts[:2],status='PAGE_COMMITTED_NOT_COMPLETE');calls=[]
        def audited(page,request):calls.append(page['ordinal']);return audit_page(*parts[page['ordinal']])
        with self.assertRaisesRegex(QualificationError,'EXTRA_OR_POST_TERMINAL'):
            self.run_chain(parts,state=state,audit=audited)
        self.assertEqual(calls,[0,1])

    def test_locally_valid_but_skipped_source_cursor_blocks_chain(self):
        parts=chain();parts[1]=values(1,str(STAMP+4*MINUTE),[3,2],unchanged=1)
        audit_page(*parts[1])  # each file can pass alone; the window must still fail
        with self.assertRaisesRegex(QualificationError,'RAW_CURSOR_CHAIN'):
            self.run_chain(parts)

    def test_final_cursor_or_status_cannot_disagree_with_journal(self):
        for change in ({'cursor':str(STAMP+MINUTE)},{'status':'PAGE_COMMITTED_NOT_COMPLETE'}):
            parts=chain();state=state_for(parts);state.update(change)
            with self.subTest(change=change),self.assertRaisesRegex(QualificationError,'FINAL_CHECKPOINT'):
                self.run_chain(parts,state=state)

    def test_no_page_after_boundary_or_empty_terminal(self):
        for first in (values(0,None,[0]),values(0,None,[])):
            parts=[first,values(1,str(STAMP+MINUTE),[0])];calls=[]
            def audited(page,request):calls.append(page['ordinal']);return audit_page(*first)
            with self.subTest(empty=not first[1]),self.assertRaisesRegex(QualificationError,'POST_TERMINAL'):
                self.run_chain(parts,audit=audited)
            self.assertEqual(calls,[0])

    def test_request_series_or_binding_tampering_is_rejected_before_io(self):
        for key,value in (('binding','f'*64),('series','["minute","BTC-USDT"]'),('request','{}')):
            parts=chain();state=state_for(parts);state[key]=value
            with self.subTest(key=key),self.assertRaisesRegex(QualificationError,'REQUEST_SERIES_BINDING'):
                self.run_chain(parts,state=state,audit=lambda *args:self.fail('IO must not start'))

    def test_invalid_checkpoint_types_and_missing_fields_rejected(self):
        for change in ({'pages':True},{'cursor':123},{'status':'EOF'},{'pages':150001}):
            parts=chain();state=state_for(parts);state.update(change)
            with self.subTest(change=change),self.assertRaisesRegex(QualificationError,'CHECKPOINT_STATE'):
                self.run_chain(parts,state=state)
        parts=chain();state=state_for(parts);del state['cursor']
        with self.assertRaisesRegex(QualificationError,'REQUEST_SERIES_BINDING'):
            self.run_chain(parts,state=state)

    def test_mismatched_page_proof_counts_or_disposition_is_rejected(self):
        for change in ({'normalized_source_rows':[]},{'written_rows':0},
                {'unchanged_rows_require_global_reconciliation':1},{'revision_rows':1},
                {'source_disposition':'REQUEST_BOUNDARY_REACHED'}):
            parts=chain()
            def audited(page,request):
                proof=audit_page(*parts[page['ordinal']]);proof.update(change);return proof
            with self.subTest(change=change),self.assertRaises(QualificationError):
                self.run_chain(parts,audit=audited)

    def test_revision_is_preserved_as_blocker_not_overwritten(self):
        parts=[values(0,None,[0],revisions=1)]
        result=self.run_chain(parts)
        self.assertEqual(result['revision_rows'],1);self.assertTrue(result['revision_blocks_clean_candidate'])
        self.assertFalse(result['data_accepted'])

    def test_native_metric_chain_is_not_forced_through_minute_loader(self):
        part=fixture(kind='open_interest',records=[[str(STAMP),'10','.1','300']])
        result=self.run_chain([part])
        self.assertEqual(result['selected_source_rows'],1)
        self.assertIn('open_interest',result['series'])

    def test_page_iterator_is_consumed_lazily_and_sink_runs_before_next_page(self):
        parts=chain();yielded=[];consumed=[]
        def pages():
            for part in parts:
                self.assertEqual(len(yielded),len(consumed))
                yielded.append(part[2]['ordinal']);yield part[2]
        def consume(rows):consumed.append(len(rows));self.assertLessEqual(len(rows),300)
        result=audit_window(state_for(parts),parts[0][3],pages(),
            audit=lambda page,request:audit_page(*parts[page['ordinal']]),consume=consume)
        self.assertEqual((yielded,consumed),([0,1,2],[1,2,1]));self.assertEqual(result['pages_audited'],3)

    def test_auditor_or_sink_failure_propagates_without_retry(self):
        parts=chain();calls=[]
        def failed(*args):calls.append('once');raise RuntimeError('FINITE_GATE_STOP')
        with self.assertRaisesRegex(RuntimeError,'FINITE_GATE_STOP'):
            self.run_chain(parts,audit=failed)
        self.assertEqual(calls,['once']);calls.clear()
        with self.assertRaisesRegex(RuntimeError,'FINITE_GATE_STOP'):
            self.run_chain(parts,consume=failed)
        self.assertEqual(calls,['once'])


if __name__=='__main__':unittest.main()
