"""Independent two-day causality regressions, not market/user certification."""
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx import native_presence_acceptance as p
from loaders.okx_derivative_books import derivative_identity, native_profile
from loaders.okx_selection import IDENTITY_BASIS, POLICY

START=1791158400000; REF='a'*64; BOOK='b'*64


class PresenceTests(unittest.TestCase):
    names=('ETH-USD-261127-80-C','ETH-USD-261127-120-P','ETH-USD-261127-150-C')

    def oracle(self):
        return p.NativePresenceOracle(reference_pin=REF,book_pin=BOOK,guard=lambda:None)

    def day(self,day,*,names=None,offset=2,snapshot=True):
        names=self.names if names is None else names
        ref=dict(path='indexes/ETH-USD-optionchain-'+p.stamp(day)[:10]+'.json',sha256='c'*64)
        doc=dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS',profile=native_profile(),
            logical_readback='PASS',start_ms=day,end_ms=day+p.DAY,
            members={name:dict(status='PASS',first_ms=day+offset,last_ms=day+p.DAY-1,
                snapshots=[dict(ts_ms=day+offset)] if snapshot else []) for name in names})
        book=dict(instruments={name:dict(segments=[ref]) for name in names})
        return doc,ref,book

    def observe(self,oracle,day,**changes):
        doc,ref,book=self.day(day,**changes);oracle.observe(doc,day_reference=ref,book=book)
        return doc,ref,book

    def rows(self,day):
        return [dict(venue='OKX',instrument='ETH-USD',series_kind='index',bar='1m',price_role='INDEX',
            event_ts_ms=day+(i-1)*p.MINUTE,known_from_ms=day+i*p.MINUTE,
            **{k:Decimal('100') for k in ('open','high','low','close')}) for i in range(6)]

    def probe(self,day,*,known_at_start,observed_today=None):
        def call(**request):
            from datetime import datetime
            at=int(datetime.fromisoformat(request['as_of']).timestamp()*1000)
            known=at//p.MINUTE*p.MINUTE
            names=known_at_start if at==day else self.names[:2]
            rows=[dict(derivative_identity(name),entry_eligible=True,held_pin=False,
                identity_basis=IDENTITY_BASIS,reference_event_ms=known-1,reference_known_ms=known,
                observed_in_day_from_ms=(day+2 if observed_today is None else observed_today.get(name)))
                for name in names]
            rows.sort(key=lambda r:(r['nominal_expiry_ms'],Decimal(r['strike']),r['option_right']))
            return dict(status='NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION',policy=POLICY,
                as_of_ms=at,reference_snapshot_id=REF,book_snapshot_id=BOOK,historical_factor_vintages=False,
                economic_conversion=False,automatic_executable_full_chain=False,book_payload_bytes_read=0,
                reference=dict(venue='OKX',instrument='ETH-USD',role='INDEX',event_ms=known-1,
                    known_ms=known,price='100',availability=p.AVAILABILITY),instruments=rows,held_coverage={})
        return call

    def check(self,oracle,day,**probe):
        return oracle.check_day(self.rows(day),start_ms=day,end_ms=day+6*p.MINUTE,
            probe=self.probe(day,**probe))

    def test_first_day_future_presence_not_backdated(self):
        oracle=self.oracle();self.observe(oracle,START)
        report=self.check(oracle,START,known_at_start=[])
        self.assertEqual([v['selected'] for v in report['reader_comparisons']],[0,2,2,2])
        self.assertTrue(report['cross_day_presence_oracle']);self.assertFalse(report['full_h07_accepted'])

    def test_prior_known_ids_survive_today_first_message_plus2ms(self):
        oracle=self.oracle();self.observe(oracle,START);self.observe(oracle,START+p.DAY)
        report=self.check(oracle,START+p.DAY,known_at_start=self.names[:2])
        self.assertEqual([v['selected'] for v in report['reader_comparisons']],[2,2,2,2])

    def test_current_public_midnight_empty_behavior_is_rejected(self):
        oracle=self.oracle();self.observe(oracle,START);self.observe(oracle,START+p.DAY)
        with self.assertRaisesRegex(ValueError,'CAUSAL_PREFIX_MEMBERSHIP_DRIFT; expected=2 actual=0'):
            self.check(oracle,START+p.DAY,known_at_start=[])

    def test_yesterday_only_id_not_removed_by_future_survivorship(self):
        oracle=self.oracle();self.observe(oracle,START)
        self.observe(oracle,START+p.DAY,names=self.names[1:])
        observed={self.names[0]:None,self.names[1]:START+p.DAY+2}
        result=self.check(oracle,START+p.DAY,known_at_start=self.names[:2],observed_today=observed)
        self.assertEqual(result['member_days_in_current_partition'],2)
        with self.assertRaisesRegex(ValueError,'HELD_DAY_GAP'):
            oracle.held_preflight(instrument=self.names[0],start_ms=START+p.DAY,end_ms=START+p.DAY+1)

    def test_past_bootstrap_from_previous_partition_can_qualify_inventory(self):
        oracle=self.oracle();self.observe(oracle,START);self.observe(oracle,START+p.DAY)
        result=oracle.held_preflight(instrument=self.names[-1],start_ms=START+p.DAY,end_ms=START+p.DAY+1)
        self.assertEqual(result['bootstrap_preroll_days'],1);self.assertEqual(result['source_days'],1)
        self.assertFalse(result['forced_close']);self.assertFalse(result['quote_freshness_proven'])

    def test_no_past_bootstrap_does_not_become_future_seed(self):
        oracle=self.oracle();self.observe(oracle,START,snapshot=False);self.observe(oracle,START+p.DAY)
        with self.assertRaisesRegex(ValueError,'NO_PAST_BOOTSTRAP'):
            oracle.held_preflight(instrument=self.names[0],start_ms=START+p.DAY,end_ms=START+p.DAY+1)

    def test_missing_intermediate_member_day_blocks_old_seed(self):
        oracle=self.oracle();self.observe(oracle,START)
        self.observe(oracle,START+p.DAY,names=self.names[1:])
        self.observe(oracle,START+2*p.DAY,snapshot=False)
        with self.assertRaisesRegex(ValueError,'HELD_DAY_GAP'):
            oracle.held_preflight(instrument=self.names[0],start_ms=START+2*p.DAY,end_ms=START+2*p.DAY+1)

    def test_cross_expiry_and_future_unknown_ids_rejected(self):
        oracle=self.oracle();self.observe(oracle,START)
        for name,a,b in ((self.names[0],START,START+1),('ETH-USD-261005-100-C',START+1,START+2)):
            with self.assertRaisesRegex(ValueError,'UNKNOWN_FUTURE_OR_EXPIRED'):
                oracle.held_preflight(instrument=name,start_ms=a,end_ms=b)

    def test_corrupt_day_binding_bounds_or_snapshot_does_not_advance(self):
        for kind in ('day','ref','binding','float','snapshot'):
            oracle=self.oracle();doc,ref,book=self.day(START)
            if kind=='day':doc['end_ms']-=1
            if kind=='ref':ref['sha256']='bad'
            if kind=='binding':book['instruments'].clear()
            if kind=='float':doc['members'][self.names[0]]['first_ms']=float(START)
            if kind=='snapshot':doc['members'][self.names[0]]['snapshots']=[dict(ts_ms=START)]
            with self.subTest(kind=kind),self.assertRaises(ValueError):oracle.observe(doc,day_reference=ref,book=book)
            self.assertEqual(oracle.days,[]);self.assertEqual(oracle.members,{})

    def test_no_day_gap_or_duplicate_checkpoint_advance(self):
        oracle=self.oracle();self.observe(oracle,START)
        for day in (START,START+2*p.DAY):
            with self.assertRaisesRegex(ValueError,'ADJACENT_PRESENCE_DAYS'):self.observe(oracle,day)
        self.assertEqual(oracle.days,[START])

    def test_boundaries_both_rights_long_expiry_and_outside_held_preserved(self):
        oracle=self.oracle();self.observe(oracle,START);self.observe(oracle,START+p.DAY)
        self.check(oracle,START+p.DAY,known_at_start=self.names[:2])
        self.assertIn(self.names[-1],oracle.members)
        result=oracle.held_preflight(instrument=self.names[-1],start_ms=START+p.DAY,end_ms=START+p.DAY+1)
        self.assertFalse(result['forced_close']);self.assertFalse(result['payload_rehashed'])

    def test_reference_extra_gap_future_known_rejected_before_callback(self):
        oracle=self.oracle();self.observe(oracle,START)
        variants=[self.rows(START)[:-1],self.rows(START)+[self.rows(START)[-1]]]
        future=self.rows(START);future[0]['known_from_ms']+=1;variants.append(future)
        for rows in variants:
            calls=[]
            with self.assertRaises(ValueError):
                oracle.check_day(rows,start_ms=START,end_ms=START+6*p.MINUTE,probe=lambda **q:calls.append(q))
            self.assertEqual(calls,[])

    def adapter(self,*,compare,policy_change=None):
        oracle=self.oracle();doc,ref,book=self.day(START)
        core=dict(native_selection=dict(policy=POLICY,identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False,book_snapshot_sha256=BOOK),
            reference_policy=dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
                availability=p.AVAILABILITY))
        if policy_change:core['native_selection'].update(policy_change)
        batch=SimpleNamespace(num_rows=6,get_total_buffer_size=lambda:2048,
            to_pylist=lambda:self.rows(START))
        with patch('loaders.okx_history.resolve',return_value=(core,REF)), \
                patch('loaders.okx_derivative_books.resolve_bundle',return_value=(book,BOOK)), \
                patch('loaders.okx_replay._pinned_json',return_value=(None,doc)) as read, \
                patch('loaders.okx_history.OkxMarketHistory') as market, \
                patch('loaders.okx_options.HistoricalOptionChain') as chain:
            market.return_value.iter_batches.return_value=[batch]
            chain.return_value.select_asof.side_effect=self.probe(START,known_at_start=[])
            result=p.audit_released_presence_day(Path('/public-fixture'),oracle=oracle,
                start_ms=START,end_ms=START+6*p.MINUTE,reference_pin=REF,book_pin=BOOK,
                guard=lambda:None,compare=compare)
        return result,read,market,chain

    def test_ingest_only_adapter_never_calls_reference_or_selector(self):
        result,read,market,chain=self.adapter(compare=False)
        self.assertEqual(result['reader_views_compared'],0);self.assertFalse(result['full_h07_accepted'])
        read.assert_called_once();market.assert_not_called();chain.assert_not_called()

    def test_public_adapter_exact_reference_range_and_bounded_batch(self):
        result,read,market,chain=self.adapter(compare=True)
        self.assertTrue(result['cross_day_presence_oracle']);self.assertFalse(result['book_payload_route_used'])
        request=market.return_value.iter_batches.call_args.kwargs
        self.assertEqual((request['start_date'],request['end_date']),
            (p.stamp(START-p.MINUTE),p.stamp(START+5*p.MINUTE)))
        self.assertEqual(request['target_bytes'],65536);self.assertTrue(request['end_exclusive'])
        self.assertEqual(chain.return_value.select_asof.call_count,4)

    def test_adapter_unaccepted_native_policy_cannot_promote_presence(self):
        for fields in (dict(policy='other'),dict(historical_factor_vintages=True),
                dict(identity_basis='CURRENT_REGISTRY'),dict(book_snapshot_sha256='d'*64)):
            with self.subTest(fields=fields),self.assertRaisesRegex(ValueError,'PUBLIC_REFERENCE_POLICY'):
                self.adapter(compare=False,policy_change=fields)


if __name__=='__main__':unittest.main()
