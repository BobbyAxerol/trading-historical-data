"""Pure tail/certificate MODELS; never claims actual SDK/Parquet execution."""
from decimal import Decimal
from dataclasses import replace
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_public as p
from tests.test_okx_finish_f4_venue_group import run_model
from tools.okx_overnight.f_finish_f4_venue import next_window


def data(kind='minute'):
    kinds=(kind,) if kind in {'minute','daily'} else ('open_interest','account_long_short','top_account_long_short','top_position_long_short')
    windows,value,_=run_model(kinds)
    rows=value['rows'];inst=windows[0].frontier.instrument
    series=(1,len(rows),rows[0]['time'],rows[-1]['time'],inst.base,inst.quote,inst.expiry_ms,0,'MODEL_NOT_HISTORY_PROOF')
    start,end,step=p._range(kind,series)
    return inst,series,[row for row in rows if start<=row['time']<end]


def certificate(kind='minute',*,mutate=None,**changes):
    inst,series,rows=data(kind)
    if mutate:mutate(rows)
    args=dict(snapshot='a'*64,index=dict(path='public-index.sqlite',sha256='b'*64,bytes=4096),
        witness=dict(modeled_physical_only=True));args.update(changes)
    return p._certificate(kind,inst,series,rows,**args)


class PublicTailModels(unittest.TestCase):
    def test_last_indexed_time_is_only_a_query_candidate_never_full_history(self):
        inst,series,rows=data();start,end,step=p._range('minute',series)
        self.assertEqual((end-start)//step,5)
        frontier,body=certificate();self.assertEqual(frontier.covered_from_ms,start)
        self.assertEqual(frontier.certified_end_ms,end);self.assertFalse(body['full_history_certified'])
        self.assertTrue(body['scope_lifecycle_predecessor_authentication_still_required'])

    def test_missing_duplicate_unsorted_or_wrong_native_tail_row_refuses(self):
        for fault in ('missing','duplicate','order','symbol','interval','base'):
            def mutate(rows):
                if fault=='missing':rows.pop()
                elif fault=='duplicate':rows[-1]=rows[0]
                elif fault=='order':rows.reverse()
                elif fault=='symbol':rows[0]['symbol']='BTC-USDT-SWAP'
                elif fault=='interval':rows[0]['interval']='5m'
                else:rows[0]['base_currency']='BTC'
            with self.subTest(fault=fault),self.assertRaises((QualificationError,ValueError)):certificate(mutate=mutate)

    def test_all_four_metrics_share_tail_but_bind_their_individual_native_kind(self):
        values=[certificate(kind) for kind in ('open_interest','account_long_short','top_account_long_short','top_position_long_short')]
        self.assertEqual(len({(f.covered_from_ms,f.certified_end_ms) for f,body in values}),1)
        self.assertEqual(len({f.certificate_sha256 for f,body in values}),4)

    def test_missing_supported_native_metric_is_not_zero_filled_or_certified(self):
        for field in p.METRIC_FIELDS:
            with self.subTest(field=field),self.assertRaisesRegex(QualificationError,'EVERY_SUPPORTED_FEATURE'):
                certificate('open_interest',mutate=lambda rows:rows[0].__setitem__(field,None))

    def test_daily_tail_is_one_closed_day_not_minute_profile(self):
        frontier,body=certificate('daily')
        self.assertEqual(body['rows'],1);self.assertEqual(frontier.certified_end_ms-frontier.covered_from_ms,p.DAY)
        with self.assertRaises((QualificationError,ValueError)):
            certificate('daily',mutate=lambda rows:rows[0].__setitem__('interval','1m'))

    def test_snapshot_index_economic_row_and_physical_witness_are_all_bound(self):
        first,_=certificate()
        others=[certificate(snapshot='e'*64),certificate(index=dict(path='public-index.sqlite',sha256='e'*64,bytes=4096)),
            certificate(witness=dict(modeled_physical_only=True,changed=True)),
            certificate(mutate=lambda rows:rows[0].__setitem__('close',rows[0]['close']+Decimal('.01')))]
        self.assertTrue(all(frontier.certificate_sha256!=first.certificate_sha256 for frontier,body in others))

    def test_bad_indexed_clock_count_or_grid_refuses_before_native_io(self):
        inst,series,rows=data()
        for key,value in ((0,False),(1,0),(1,1),(1,999999),(2,0),(3,True),(3,series[3]+1)):
            changed=list(series);changed[key]=value
            with self.subTest(key=key,value=value),self.assertRaises(QualificationError):p._range('minute',changed)

    def test_guard_failure_precedes_any_manifest_or_native_reader_io(self):
        inst,series,rows=data()
        with tempfile.TemporaryDirectory() as folder,patch.object(p,'pinned') as read,patch.object(p,'_reader') as reader:
            def stop():raise QualificationError('GENERATED_SCOPE_STOP')
            with self.assertRaisesRegex(QualificationError,'SCOPE_STOP'):
                p.probe(Path(folder).resolve(),'minute',inst,manifest_sha256='a'*64,guard=stop,charge=lambda *a:None)
            self.assertFalse(read.called);self.assertFalse(reader.called)

    def test_four_feature_frozen_overlap_reuses_one_modeled_public_read_and_all_certificates(self):
        inst,series,rows=data('open_interest');witness=dict(modeled_physical_only=True)
        args=dict(snapshot='a'*64,index=dict(path='public-index.sqlite',sha256='b'*64,bytes=4096),witness=witness)
        certificates=[p._certificate(kind,inst,series,rows,**args) for kind in
            ('open_interest','account_long_short','top_account_long_short','top_position_long_short')]
        windows=tuple(next_window(frontier,now_ms=frontier.certified_end_ms+20*5*p.MINUTE,count=8)
            for frontier,proof in certificates)
        model=dict(rows=rows,certificate=certificates[0][1],physical=witness)
        with patch.object(p,'probe',return_value=model) as query:
            result=p.overlap('/MODEL',windows,manifest_sha256='c'*64,guard=lambda:None,charge=lambda *a:None)
            self.assertEqual(query.call_count,1);self.assertEqual(len(result['certificates']),4)
            self.assertEqual(result['rows'],rows);self.assertFalse(result['report']['consumer_released'])

    def test_overlapping_window_cannot_adopt_new_current_certificate(self):
        inst,series,rows=data();frontier,body=certificate();witness=dict(modeled_physical_only=True)
        window=next_window(frontier,now_ms=frontier.certified_end_ms+20*p.MINUTE,count=8)
        for fault in ('certificate','snapshot'):
            changed=replace(window,frontier=replace(window.frontier,**{
                'certificate_sha256' if fault=='certificate' else 'snapshot_sha256':'e'*64}))
            with patch.object(p,'probe',return_value=dict(rows=rows,certificate=body,physical=witness)):
                with self.subTest(fault=fault),self.assertRaisesRegex(QualificationError,'NO_LATEST_REPIN'):
                    p.overlap('/MODEL',(changed,),manifest_sha256='c'*64,guard=lambda:None,charge=lambda *a:None)


if __name__=='__main__':unittest.main()
