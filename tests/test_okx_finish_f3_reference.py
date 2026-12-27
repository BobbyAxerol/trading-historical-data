"""Generated exact-grid callbacks; not native payload, worker or user evidence."""
from copy import deepcopy
from decimal import Decimal
import unittest

from collectors.okx.catalog import QualificationError
from loaders.okx_history import OkxHistoryUnavailable
from tests.test_okx_finish_f3_inventory import core
from tools.okx_overnight import f_finish_f3_reference as p


class ReferenceTests(unittest.TestCase):
    def row(self,stamp):
        return dict(venue='OKX',instrument='ETH-USD',series_kind='index',bar='1m',price_role='INDEX',
            event_ts_ms=stamp,known_from_ms=stamp+p.MINUTE,
            **{key:Decimal('100.000000000000000001') for key in ('open','high','low','close')})

    def batches(self,start,end):
        yield dict(rows=[self.row(stamp) for stamp in range(start,end,p.MINUTE)],owned_bytes=1024)

    def probe(self,at):
        opening=(at//p.MINUTE-1)*p.MINUTE
        if not any(v['start_ms']<=opening<v['end_ms'] for v in core()['series']):
            raise OkxHistoryUnavailable('OUTSIDE_ACCEPTED_CORE_HISTORY_COVERAGE; no silent interval stitch')
        return dict(venue='OKX',instrument='ETH-USD',role='INDEX',snapshot_id=p.CORE,
            bar_open_ms=opening,event_ms=opening+p.MINUTE-1,known_ms=opening+p.MINUTE,
            price='100.000000000000000001',availability=p.AVAILABILITY,publication_lag_ms=0)

    def run_audit(self,**changed):
        args=dict(batches=self.batches,probe=self.probe,guard=lambda:None);args.update(changed)
        return p.audit_grids(core(),**args)

    def test_two_disjoint_grids_all_rows_previous_close_and_negative_probes(self):
        result=self.run_audit()
        self.assertEqual(result['rows'],4);self.assertEqual(len(result['intervals']),2)
        self.assertEqual(len(result['negative_coverage_probes']),3)
        self.assertFalse(result['continuous_between_intervals']);self.assertFalse(result['actual_pinned_payload_attested'])
        self.assertFalse(result['book_coverage_proven']);self.assertFalse(result['consumer_released'])
        self.assertEqual(result['intervals'][0]['reader_checks'][0]['price'],'100.000000000000000001')

    def test_missing_duplicate_extra_or_out_of_order_row_is_not_a_grid(self):
        for mode in ('missing','duplicate','extra','reverse'):
            def batches(start,end):
                rows=[self.row(stamp) for stamp in range(start,end,p.MINUTE)]
                if mode=='missing':rows.pop()
                elif mode=='duplicate':rows[-1]=deepcopy(rows[0])
                elif mode=='extra':rows.append(self.row(end))
                else:rows.reverse()
                yield dict(rows=rows,owned_bytes=1024)
            with self.subTest(mode=mode),self.assertRaises(QualificationError):self.run_audit(batches=batches)

    def test_future_known_time_float_price_or_wrong_native_role_refuses(self):
        for field,value in (('known_from_ms',999999999),('close',100.0),('price_role','MARK')):
            def batches(start,end):
                rows=[self.row(stamp) for stamp in range(start,end,p.MINUTE)];rows[0][field]=value
                yield dict(rows=rows,owned_bytes=1024)
            with self.subTest(field=field),self.assertRaises(QualificationError):self.run_audit(batches=batches)

    def test_owned_batch_row_and_byte_bounds_remain_hard(self):
        for count,size in ((0,1024),(401,1024),(2,65537),(2,True)):
            def batches(start,end):yield dict(rows=[self.row(start)]*count,owned_bytes=size)
            with self.subTest(count=count,size=size),self.assertRaises(QualificationError):self.run_audit(batches=batches)

    def test_wrong_public_price_snapshot_or_knowledge_is_not_causal_reader_match(self):
        for field,value in (('price','100'),('snapshot_id','0'*64),('known_ms',0),('event_ms',0)):
            def probe(at):
                value1=self.probe(at);value1[field]=value;return value1
            with self.subTest(field=field),self.assertRaises(QualificationError):self.run_audit(probe=probe)

    def test_reference_gap_cannot_be_forward_filled(self):
        def probe(at):
            try:return self.probe(at)
            except OkxHistoryUnavailable:return self.probe(11*p.MINUTE)
        with self.assertRaisesRegex(QualificationError,'NO_SILENT_BRIDGE'):self.run_audit(probe=probe)

    def test_hash_failure_is_not_accepted_as_correct_missing_reference(self):
        def probe(at):
            try:return self.probe(at)
            except OkxHistoryUnavailable:raise OkxHistoryUnavailable('pinned historical part changed/escaped') from None
        with self.assertRaisesRegex(QualificationError,'COVERAGE_NOT_HASH'):self.run_audit(probe=probe)


if __name__=='__main__':unittest.main()
