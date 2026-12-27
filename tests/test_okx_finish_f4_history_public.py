"""Pure bounded overlap contracts. NO SDK/native/network/actual data proof."""
from copy import deepcopy
from decimal import Decimal
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest,normalize
from collectors.okx.history_storage import numeric_row
from collectors.okx.liquidity_pilot.liquidity import rfq_rows,encoded
from tools.okx_overnight import f_finish_f4_history_public as p
from tests.test_okx_finish_f4_rfq import package,START,DAY


def core(stamp,kind='borrow',identity='ETH'):
    request=HistoryRequest(kind,identity,10,200)
    source=dict(ccy=identity,ts=str(stamp),rate='0.050000000000000000000001',lendingRate='0.04')
    return normalize(source,request,observed_ms=300,source_sha256='a'*64)


def typed(row,number):return dict(row_id=number,payload_json=encoded(row).decode())


class PublicHistoryContractTests(unittest.TestCase):
    def test_exact_decimals_causal_units_original_acquisition_preserved_new_tail_only(self):
        request=HistoryRequest('borrow','ETH',10,200)
        old=[numeric_row(core(50)),numeric_row(core(90))]
        new=[core(50),core(90),core(110)]
        for r in new:r.update(observed_at_ms=400,source_sha256='b'*64,raw_json='new observation page')
        report=p.reconcile_core(request,new,old,old_end_ms=100)
        self.assertEqual([r['event_ts_ms'] for r in report['new_rows']],[110])
        self.assertEqual(report['new_rows'][0]['native_rate'],Decimal('0.050000000000000000000001'))
        self.assertTrue(report['old_acquisition_preserved']);self.assertFalse(report['accepted_frontier_advanced'])

    def test_missing_added_duplicate_old_keys_or_changed_values_units_known_time_block(self):
        for change in ('missing','added','duplicate','native_rate','native_rate_basis','known_from_ms','capacity_observed'):
            with self.subTest(change=change):
                new=[core(50),core(90),core(110)];old=[numeric_row(core(50)),numeric_row(core(90))]
                if change=='missing':new.pop(0)
                elif change=='added':new.insert(0,core(40))
                elif change=='duplicate':new.append(new[0])
                elif change=='native_rate':new[0][change]='0.050000000000000000000002'
                elif change=='native_rate_basis':new[0][change]='PER_HOUR'
                elif change=='known_from_ms':new[0][change]+=1
                else:new[0][change]=True
                with self.assertRaises(QualificationError):p.reconcile_core(HistoryRequest('borrow','ETH',10,200),new,old,old_end_ms=100)

    def test_failed_a1_or_unreleased_btc_profile_cannot_enter_core_reader(self):
        for kind,identity in (('bars','ETH-USDT'),('mark','ETH-USD-SWAP'),('index','BTC-USD')):
            with self.subTest(kind=kind),self.assertRaises(QualificationError):p.filters(dict(kind=kind,identity=identity))
        self.assertEqual(p.filters(dict(kind='funding',identity='ETH-USD-SWAP',series_kind='settlement')),dict(series_kind='settlement'))

    def test_bounded_encoder_supports_exact_nested_native_values_not_float_nan_or_big_buffer(self):
        p._bounded([dict(flag=False,price=Decimal('-0.000000000000000001'),levels=[dict(quantity=Decimal('1'))])],1)
        for value in (1.1,Decimal('NaN'),b'bytes'):
            with self.subTest(value=str(value)),self.assertRaises(QualificationError):p._bounded([dict(value=value)],1)
        with self.assertRaises(QualificationError):p._bounded([dict(raw_json='x'*(16*p.MIB))],1)

    def test_liquidity_delta_preserves_old_ids_mixed_legs_and_same_ms_new_ids(self):
        old=rfq_rows([package(30,START+DAY)],START+3*DAY,'a'*64)
        new=deepcopy(old)+rfq_rows([package(31,START+DAY)],START+3*DAY,'b'*64)
        for r in new:r.update(received_ts_ms=r['received_ts_ms']+1000,source_row=1)
        public=[typed(r,10+i) for i,r in enumerate(old)]
        report=p.reconcile_liquidity(new,public)
        self.assertEqual([r['old_row_id'] for r in report['duplicate_old_keys_preserved']],[10,11,12])
        self.assertEqual(len(report['new_rows']),3);self.assertEqual(report['new_rows'][-1]['instrument'],'BTC-USDT-SWAP')
        self.assertTrue(report['caller_must_not_union_duplicate_overlap']);self.assertFalse(report['consumer_released'])

    def test_liquidity_missing_package_leg_or_changed_parent_raw_or_value_cannot_publish(self):
        for change in ('missing','orphan','raw_json','price','row_id','duplicate'):
            with self.subTest(change=change):
                old=rfq_rows([package(30,START+DAY)],START+3*DAY,'a'*64);new=deepcopy(old)
                public=[typed(r,10+i) for i,r in enumerate(old)]
                if change=='missing':new.pop()
                elif change=='orphan':public.pop(0)
                elif change=='raw_json':new[1]['raw_json']='{}'
                elif change=='price':new[1]['price']='3001'
                elif change=='row_id':public[1]['row_id']=10
                else:public.append(public[0])
                with self.assertRaises((QualificationError,ValueError)):p.reconcile_liquidity(new,public)

    def test_public_legs_in_sdk_instrument_order_reassemble_without_splitting_package(self):
        rows=rfq_rows([package(30,START+DAY),package(31,START+DAY)],START+3*DAY,'a'*64)
        shuffled=sorted(rows,key=lambda r:(r['dataset'],r['instrument'],r['record_id']))
        p.complete_packages(shuffled)
        with self.assertRaises(QualificationError):p.complete_packages(shuffled[:-1])

    def test_liquidity_overlap_cannot_drop_old_key_or_hide_source_revision(self):
        rows=rfq_rows([package(30,START+DAY)],START+3*DAY,'a'*64)
        other=rfq_rows([package(31,START+DAY)],START+3*DAY,'a'*64)
        with self.assertRaisesRegex(QualificationError,'MISSING_OLD_SOURCE_KEYS'):
            p.reconcile_liquidity(other,[typed(r,10+i) for i,r in enumerate(rows)])


if __name__=='__main__':unittest.main()
