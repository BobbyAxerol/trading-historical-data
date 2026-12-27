"""Generated stdlib oracle/real selector fixtures, not original-data acceptance."""
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx import native_selection_acceptance as audit
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_options import HistoricalOptionChain
from tests import test_okx_h07_expiry_selection_boundaries as fixtures

REFERENCE, BOOK = 'a'*64,'b'*64


class NativePolicyAcceptanceTests(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        self.root=Path(directory.name)
        self.f=fixtures.H07ExpirySelectionTests().fixture(self.root)
        self.start=self.f[3]['start_ms'];self.end=self.start+6*audit.MINUTE
        self.calls=[];self.guards=[]
        self.original_select=HistoricalOptionChain.select_asof

    def rows(self,prices=None):
        prices=prices or ['100']*6
        return [dict(venue='OKX',instrument='ETH-USD',series_kind='index',bar='1m',price_role='INDEX',
            event_ts_ms=self.start+(i-1)*audit.MINUTE,known_from_ms=self.start+i*audit.MINUTE,
            **{name:Decimal(value) for name in ('open','high','low','close')})
            for i,value in enumerate(prices)]

    def probe(self,**request):
        import datetime as dt
        self.calls.append(request)
        at=int(dt.datetime.fromisoformat(request['as_of']).timestamp()*1000)
        row=self.input_rows[(at-self.start)//audit.MINUTE]
        ref=audit.reference_row(row,at)
        value=dict(venue='OKX',instrument='ETH-USD',role='INDEX',event_ms=ref.event_ms,
            known_ms=ref.known_ms,price=ref.price,availability=audit.AVAILABILITY)
        with patch('loaders.okx_selection.resolve',return_value=(self.f[0],REFERENCE)), \
                patch('loaders.okx_selection.resolve_bundle',return_value=(self.f[1],BOOK)), \
                patch('loaders.okx_selection.OkxMarketHistory.index_asof',return_value=value):
            return self.original_select(HistoricalOptionChain(storage_root=self.root),**request)

    def run_day(self,rows=None,probe=None,**changes):
        self.input_rows=self.rows() if rows is None else rows
        args=dict(day_reference=self.f[5],book=self.f[1],start_ms=self.start,end_ms=self.end,
            reference_pin=REFERENCE,book_pin=BOOK,probe=self.probe if probe is None else probe,
            guard=lambda:self.guards.append(1))
        args.update(changes)
        return audit.audit_native_day(self.f[3],iter(self.input_rows),**args)

    def held(self,name=None):
        self.input_rows=self.rows();start=self.start+5*audit.MINUTE
        instrument=name or self.f[2][-1]
        result=self.probe(venue='OKX',underlying='ETH',settlement_scope='coin',as_of=audit.stamp(start),
            held_instruments=[instrument],hold_end=audit.stamp(self.end))
        return result,dict(instrument=instrument,start_ms=start,end_ms=self.end,
            reference_pin=REFERENCE,book_pin=BOOK)

    def test_all_windows_and_four_real_selector_calls_with_inclusive_boundaries(self):
        result=self.run_day()
        self.assertEqual(result['reference_minutes'],6)
        self.assertEqual(result['causal_windows'],2)
        self.assertEqual([r['selected'] for r in result['reader_comparisons']],[0,2,2,2])
        self.assertEqual(len(self.calls),4);self.assertGreater(len(self.guards),6)
        for key in ('actual_user_or_pinned_input_attested','all_instant_reader_calls_compared',
                'payload_rehashed','full_h07_accepted','consumer_released','historical_listing_proof'):
            self.assertFalse(result[key])

    def test_reference_only_transition_exit_and_reentry_reuse_existing_window_planner(self):
        result=self.run_day(self.rows(['100','100','150','100','100','100']))
        self.assertEqual(result['causal_windows'],4)
        self.assertEqual([r['selected'] for r in result['reader_comparisons']],[0,2,2,2])
        baseline=self.run_day(self.rows())
        self.assertNotEqual(result['window_digest_sha256'],baseline['window_digest_sha256'])

    def test_exact_count_missing_duplicate_reversed_and_extra_minutes_reject(self):
        rows=self.rows()
        for changed in (rows[:-1],rows+[rows[-1]],[rows[1],rows[0],*rows[2:]],
                [rows[0],rows[0],*rows[2:]]):
            with self.subTest(rows=len(changed)),self.assertRaises(ValueError):self.run_day(changed)

    def test_wrong_role_identity_future_known_float_and_invalid_ohlc_reject(self):
        for fields in (dict(venue='BINANCE'),dict(instrument='ETH-USDT'),dict(series_kind='mark'),
                dict(bar='1Dutc'),dict(price_role='MARK'),dict(known_from_ms=self.start+60000),
                dict(close=100.0),dict(close=Decimal('NaN')),dict(high=Decimal('99'))):
            rows=self.rows();rows[0].update(fields)
            with self.subTest(fields=fields),self.assertRaises(ValueError):self.run_day(rows)

    def test_wrong_day_profile_reference_or_bundle_binding_rejects(self):
        original=deepcopy(self.f[3])
        for fields in (dict(status='DRAFT'),dict(profile={}),dict(logical_readback='SAMPLE_ONLY'),
                dict(end_ms=self.start+audit.DAY-1)):
            self.f[3].clear();self.f[3].update(original);self.f[3].update(fields)
            with self.subTest(fields=fields),self.assertRaises(QualificationError):self.run_day()
        self.f[3].clear();self.f[3].update(original)
        with self.assertRaises(QualificationError):self.run_day(day_reference=dict(self.f[5],sha256='bad'))
        with self.assertRaises(QualificationError):self.run_day(book={'instruments':{}})

    def test_no_hidden_dte_right_or_top_n_filter(self):
        name='ETH-USD-301227-100-P'
        self.f[3]['members'][name]=deepcopy(self.f[3]['members'][self.f[2][0]])
        atomic_json(self.f[4],self.f[3]);self.f[5]['sha256']=sha(self.f[4])
        self.f[1]['instruments'][name]=dict(segments=[self.f[5]])
        result=self.run_day()
        self.assertEqual([r['selected'] for r in result['reader_comparisons']],[0,3,3,3])

    def test_late_only_expiry_presence_retained_but_not_entry_eligible(self):
        expiry=fixtures.H07ExpirySelectionTests.expiry
        self.f[3]['members'][self.f[2][0]].update(first_ms=expiry+1,last_ms=expiry+20)
        atomic_json(self.f[4],self.f[3]);self.f[5]['sha256']=sha(self.f[4])
        result=self.run_day()
        self.assertEqual(result['members_without_preexpiry_presence'],1)
        self.assertEqual(result['causal_windows'],1)

    def test_sampled_reader_pin_membership_identity_order_and_reference_drift_reject(self):
        def changed_probe(change):
            def call(**request):
                result=self.probe(**request);change(result);return result
            return call
        for change in (lambda r:r.update(book_snapshot_id='c'*64),
                lambda r:r.update(automatic_executable_full_chain=True),
                lambda r:r['reference'].update(known_ms=r['as_of_ms']+1),
                lambda r:r['instruments'].reverse(),lambda r:r['instruments'].clear(),
                lambda r:[row.update(reference_known_ms=r['as_of_ms']+1) for row in r['instruments']]):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                self.run_day(probe=changed_probe(change))

    def test_guard_failure_stops_before_any_probe_and_preserves_fixture(self):
        before=self.f[4].read_bytes()
        def stop():raise RuntimeError('FINITE_CAP')
        with self.assertRaisesRegex(RuntimeError,'FINITE_CAP'):self.run_day(guard=stop)
        self.assertEqual(self.calls,[]);self.assertEqual(self.f[4].read_bytes(),before)

    def test_held_outside_band_pin_is_not_executable_or_forced_close(self):
        result,request=self.held();report=audit.audit_held_result(result,**request)
        self.assertFalse(report['entry_eligible']);self.assertTrue(report['held_pin'])
        self.assertFalse(report['forced_close']);self.assertFalse(report['full_h07_accepted'])

    def test_held_inside_band_stays_pinned_and_is_entry_eligible(self):
        result,request=self.held(self.f[2][0]);report=audit.audit_held_result(result,**request)
        self.assertTrue(report['entry_eligible']);self.assertTrue(report['held_pin'])

    def test_held_drop_freshness_fabrication_wrong_identity_or_day_count_reject(self):
        result,request=self.held();name=request['instrument']
        for change in (lambda r:r['instruments'].clear(),
                lambda r:[row.update(strike='999') for row in r['instruments'] if row['instrument']==name],
                lambda r:r['held_coverage'][name].update(source_days=2),
                lambda r:r['held_coverage'][name].update(quote_freshness_through_interval_proven=True),
                lambda r:r['held_coverage'][name].update(payload_rehashed=True)):
            changed=deepcopy(result);change(changed)
            with self.assertRaises(QualificationError):audit.audit_held_result(changed,**request)

    def test_unbounded_interval_missing_pin_or_cross_expiry_is_rejected(self):
        with self.assertRaises(QualificationError):self.run_day(start_ms=self.start+1)
        with self.assertRaises(QualificationError):self.run_day(reference_pin='wrong')
        result,request=self.held()
        request['end_ms']=fixtures.H07ExpirySelectionTests.expiry+1
        with self.assertRaisesRegex(QualificationError,'EXPIRY'):audit.audit_held_result(result,**request)

    def test_public_adapter_uses_pinned_reader_ranges_and_no_book_payload(self):
        self.input_rows=self.rows()
        self.f[0]['reference_policy']=dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
            availability=audit.AVAILABILITY)
        class Batch:
            num_rows=6
            def get_total_buffer_size(self):return 2048
            def to_pylist(inner):return self.input_rows
        with patch('loaders.okx_history.resolve',return_value=(self.f[0],REFERENCE)), \
                patch('loaders.okx_derivative_books.resolve_bundle',return_value=(self.f[1],BOOK)), \
                patch('loaders.okx_history.OkxMarketHistory.iter_batches',return_value=iter([Batch()])) as reader, \
                patch.object(HistoricalOptionChain,'select_asof',side_effect=self.probe), \
                patch('loaders.okx_derivative_books.explicit_quotes_asof') as payload:
            report=audit.audit_released_day(self.root,start_ms=self.start,end_ms=self.end,
                reference_pin=REFERENCE,book_pin=BOOK,guard=lambda:self.guards.append(1))
        self.assertEqual(reader.call_args.kwargs['start_date'],audit.stamp(self.start-audit.MINUTE))
        self.assertEqual(reader.call_args.kwargs['end_date'],audit.stamp(self.end-audit.MINUTE))
        self.assertEqual(reader.call_args.kwargs['snapshot_id'],REFERENCE)
        self.assertEqual(report['reference_minutes'],6)
        self.assertFalse(payload.called);self.assertFalse(report['book_payload_route_used'])
        self.assertFalse(report['actual_user_or_pinned_input_attested'])

    def test_public_adapter_rejects_cross_day_or_unaccepted_model_before_scan(self):
        with self.assertRaises(QualificationError):audit.audit_released_day(self.root,
            start_ms=self.start,end_ms=self.start+audit.DAY+audit.MINUTE,
            reference_pin=REFERENCE,book_pin=BOOK,guard=lambda:None)
        with patch('loaders.okx_history.resolve',return_value=(self.f[0],REFERENCE)), \
                patch('loaders.okx_derivative_books.resolve_bundle',return_value=(self.f[1],BOOK)), \
                patch('loaders.okx_history.OkxMarketHistory.iter_batches') as read:
            with self.assertRaisesRegex(QualificationError,'MODEL_NOT_ACCEPTED'):
                audit.audit_released_day(self.root,start_ms=self.start,end_ms=self.end,
                    reference_pin=REFERENCE,book_pin=BOOK,guard=lambda:None)
        self.assertFalse(read.called)


if __name__=='__main__':unittest.main()
