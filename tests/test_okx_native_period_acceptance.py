"""Bounded period/held/payload protocol fixtures, not actual-user acceptance."""
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx import native_period_acceptance as p
from loaders.okx_archive import OkxArchiveError
from loaders.okx_derivative_books import derivative_identity,quote_row

REF,BOOK='a'*64,'b'*64
START=1791158400000


def day_result(**request):
    return dict(start_ms=request['start_ms'],end_ms=request['end_ms'],reference_minutes=1440,
        reader_comparisons=[{}]*4,members=736,causal_windows=438,reference_snapshot_id=REF,
        member_days_in_current_partition=736,
        book_snapshot_id=BOOK,full_h07_accepted=False,consumer_released=False,book_payload_route_used=False,
        cross_day_presence_oracle=True)


class PeriodTests(unittest.TestCase):
    def call(self,**changes):
        args=dict(start_ms=START,end_ms=START+30*p.DAY,reference_pin=REF,book_pin=BOOK,
            guard=lambda:None,emit=lambda report:None);args.update(changes)
        return p.audit_released_period(Path('/fixture'),**args)

    def test_all30days43200minutes120views_and_streamed_emit(self):
        emitted=[]
        with patch.object(p,'audit_released_presence_day',side_effect=lambda root,**q:day_result(**q)) as day:
            result=self.call(emit=emitted.append)
        self.assertEqual(day.call_count,30);self.assertEqual(len(emitted),30)
        self.assertEqual((result['reference_minutes'],result['actual_reader_views']),(43200,120))
        self.assertEqual(result['member_days'],30*736)
        self.assertFalse(result['full_h07_accepted']);self.assertFalse(result['actual_two_user_gate'])

    def test_truncated_shifted_unbounded_or_missing_pin_refuses_before_read(self):
        with patch.object(p,'audit_released_presence_day') as day:
            for changes in (dict(end_ms=START+29*p.DAY),dict(end_ms=START+31*p.DAY),
                    dict(start_ms=START+1),dict(reference_pin='bad')):
                with self.assertRaises(ValueError):self.call(**changes)
            day.assert_not_called()

    def test_changed_day_pin_missing_minutes_and_invented_acceptance_stop(self):
        for changed in (dict(reference_minutes=1439),dict(reference_snapshot_id='c'*64),
                dict(full_h07_accepted=True),dict(book_payload_route_used=True),dict(start_ms=START+1),
                dict(cross_day_presence_oracle=False)):
            with self.subTest(changed=changed),patch.object(p,'audit_released_presence_day',
                    side_effect=lambda root,**q:dict(day_result(**q),**changed)) as day:
                with self.assertRaises(ValueError):self.call()
                self.assertEqual(day.call_count,1)

    def test_emit_stop_does_not_advance_to_another_day(self):
        def stop(_):raise RuntimeError('NO_BUDGET')
        with patch.object(p,'audit_released_presence_day',side_effect=lambda root,**q:day_result(**q)) as day:
            with self.assertRaisesRegex(RuntimeError,'NO_BUDGET'):self.call(emit=stop)
            self.assertEqual(day.call_count,1)


class HeldSampleTests(unittest.TestCase):
    def call(self,*,future=False):
        at=START+12*3600000;end=START+26*3600000
        ids=['ETH-USD-261127-100-C','ETH-USD-261127-150-P']
        ref=dict(path='indexes/ETH-USD-optionchain-2026-10-05.json',sha256='d'*64)
        member=dict(status='PASS',first_ms=START+1,snapshots=[dict(ts_ms=START+1)])
        doc=dict(members={name:deepcopy(member) for name in ids})
        if future:doc['members'][ids[1]]['snapshots']=[dict(ts_ms=at+1)]
        book=dict(instruments={name:dict(segments=[ref]) for name in ids})
        reference=dict(venue='OKX',instrument='ETH-USD',role='INDEX',event_ms=at-1,known_ms=at,
            price='100',availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION')
        selected=[dict(derivative_identity(name),held_pin=True,entry_eligible=i==0,
            identity_basis='PAST_ARCHIVE_PRESENCE_AND_NATIVE_ID_NOT_HISTORICAL_FACTOR_VINTAGE',
            reference_event_ms=at-1,reference_known_ms=at) for i,name in enumerate(ids)]
        result=dict(status='NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION',
            policy='atm20_native_identity',as_of_ms=at,reference_snapshot_id=REF,book_snapshot_id=BOOK,
            historical_factor_vintages=False,economic_conversion=False,automatic_executable_full_chain=False,
            book_payload_bytes_read=0,reference=reference,instruments=selected,
            held_coverage={name:dict(status='QUALIFIED_NATIVE_REPLAY_INVENTORY_PREFLIGHT',
                start_ms=at,end_ms=end,source_days=2,payload_rehashed=False,
                quote_freshness_through_interval_proven=False,venue_sequence_continuity=False,
                integrity_and_freshness_checked_at_payload_read=True) for name in ids})
        with patch('loaders.okx_derivative_books.resolve_bundle',return_value=(book,BOOK)), \
                patch('loaders.okx_replay._pinned_json',return_value=(None,doc)), \
                patch('loaders.okx_history.OkxMarketHistory.index_asof',return_value=reference), \
                patch('loaders.okx_options.HistoricalOptionChain.select_asof',return_value=result) as select:
            report,chosen=p.held_case(Path('/fixture'),day_ms=START,reference_pin=REF,
                book_pin=BOOK,guard=lambda:None)
        return report,chosen,select

    def test_inside_and_outside_hold_crosses_midnight_without_fake_quote_claim(self):
        report,chosen,select=self.call()
        self.assertEqual(set(chosen),{'inside','outside'})
        self.assertEqual([proof['entry_eligible'] for proof in report['proofs']],[True,False])
        self.assertEqual([proof['source_days'] for proof in report['proofs']],[2,2])
        self.assertEqual(select.call_args.kwargs['held_instruments'],report['instruments'])
        self.assertFalse(report['full_h07_accepted'])

    def test_future_bootstrap_does_not_become_available_held_source(self):
        with self.assertRaisesRegex(ValueError,'REAL_INSIDE_AND_OUTSIDE'):self.call(future=True)


class ReplayProtocolTests(unittest.TestCase):
    name='ETH-USD-261127-100-C'
    def call(self,*,corrupt_resume=False,wrong_rejection=False,wrong_quote=False):
        start=START+12*3600000;end=start+1
        rows=[dict(instrument=self.name,event_ts_ms=start,member_ordinal=0,row_offset=i,
            bids=[dict(price=100000000,quantity=1000000000+i,order_count=1)],
            asks=[dict(price=110000000,quantity=2000000000,order_count=2)]) for i in range(3)]
        metadata={b'quantity_unit':b'CONTRACTS',b'price_ccy':b'ETH',b'economic_conversion':b'false',
            b'source_time_semantics':b'ARCHIVE_PUSH_TIME'}
        class Batch:
            def __init__(self,items):self.items=items;self.num_rows=len(items);self.schema=SimpleNamespace(metadata=metadata)
            def get_total_buffer_size(self):return 1024
            def to_pylist(self):return self.items
        class Replay:
            continuation='opaque'
            def __init__(self,items):self.items=items
            def __enter__(self):return self
            def __exit__(self,*_):pass
            def iter_batches(self,*,max_rows):
                for i in range(0,len(self.items),max_rows):yield Batch(self.items[i:i+max_rows])
        def open_replay(**request):
            if request['end_date']!=p.stamp(end):
                raise OkxArchiveError('hash changed' if wrong_rejection else 'invalid derivative continuation')
            items=deepcopy(rows[1:] if request.get('after') else rows)
            if request.get('after') and corrupt_resume:items[0]['row_offset']=99
            return Replay(items)
        levels=lambda key:[tuple(r[k] for k in ('price','quantity','order_count')) for r in rows[-1][key]]
        quote=quote_row(self.name,start,levels('bids'),levels('asks'),snapshot_id=BOOK)
        if wrong_quote:quote['bid_price']=Decimal('.2')
        frame=SimpleNamespace(iloc=[SimpleNamespace(to_dict=lambda:quote)])
        class Frame:
            iloc=frame.iloc
            def __len__(self):return 1
        with patch('loaders.okx_replay.HistoricalOrderBook.open_replay',side_effect=open_replay), \
                patch('loaders.okx_options.HistoricalOptionChain.load_asof',return_value=Frame()):
            return p.replay_witness(Path('/fixture'),instrument=self.name,start_ms=start,end_ms=end,
                book_pin=BOOK,guard=lambda:None)

    def test_exact_same_ms_cancel_resume_and_native_bbo(self):
        result=self.call();self.assertEqual((result['rows'],result['resumed_rows']),(3,2))
        self.assertTrue(result['cursor_exact']);self.assertTrue(result['observed_bbo_matches'])
        self.assertFalse(result['economic_conversion']);self.assertFalse(result['actual_two_user_gate'])

    def test_corrupt_resume_rejects(self):
        with self.assertRaisesRegex(ValueError,'ORDER_AND_STATE'):self.call(corrupt_resume=True)

    def test_unrelated_hash_failure_is_not_cursor_binding_proof(self):
        with self.assertRaisesRegex(ValueError,'REJECTION_MUST_BE_QUERY_BINDING'):self.call(wrong_rejection=True)

    def test_observed_quote_must_equal_last_source_state(self):
        with self.assertRaisesRegex(ValueError,'QUOTE_MATCHES'):self.call(wrong_quote=True)


if __name__=='__main__':unittest.main()
