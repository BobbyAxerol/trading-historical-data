"""Generated bounded streams only; NOT public/source/native acceptance."""
from copy import deepcopy
from decimal import Decimal
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_union import reconcile_old,complete_ranges,IDENTITY
from collectors.okx.venue_canonical_writer import canonical_encoded

M=60000


def row(t, symbol='ETH-USDT-SWAP', **values):
    return dict(time=t*M,symbol=symbol,venue='OKX',market='SWAP',interval='1m',
        base_currency=symbol.split('-')[0],quote_currency='USDT',expiry_ms=None,
        close=Decimal('1.000000000000000001'),volume=Decimal('0.000000000000000000000001'),
        source='old',source_sha256='a'*64,ingested_at=100*M,known_from_ms=(t+1)*M,
        known_time_basis='MODELED_CLOSED_BAR_NOT_OBSERVED_PUBLICATION',quality_flags=[],**values)


def run(old,new,ranges,**changes):
    retained=[];proof=[]
    value=old[0]
    args=dict(identity=tuple(value[key] for key in IDENTITY),fields=set(value),
        expected_old_rows=len(old),expected_first_ms=value['time'],expected_last_ms=old[-1]['time'],
        guard=lambda:None,validate=lambda value:None,retain=lambda batch:retained.append(list(batch)),
        overlap=proof.append)
    args.update(changes)
    report=reconcile_old(iter(old),iter(new),ranges,**args)
    return report,retained,proof


class CanonicalUnionTests(unittest.TestCase):
    def test_full_old_only_sol_is_retained_without_new_rows(self):
        old=[row(t,'SOL-USDT-SWAP') for t in range(3)]
        report,batches,proof=run(old,[],[])
        self.assertEqual(batches,[old]);self.assertEqual(proof,[])
        self.assertEqual((report['old_rows'],report['retained_old_rows'],report['overlap_rows']),(3,3,0))
        self.assertFalse(report['consumer_released']);self.assertFalse(report['data_accepted'])

    def test_overlap_and_old_tail_keep_every_old_key(self):
        old=[row(t) for t in range(6)]
        new=[dict(row(t),source='new',source_sha256='b'*64,ingested_at=200*M) for t in range(1,4)]
        report,batches,proof=run(old,new,[(M,4*M,3,3,0)])
        self.assertEqual([[r['time']//M for r in batch] for batch in batches],[[0],[4,5]])
        self.assertEqual((report['old_rows'],report['overlap_rows'],report['retained_old_rows']),(6,3,3))
        self.assertEqual(len(proof),3)
        self.assertEqual(proof[0]['old']['source_sha256'],'a'*64)
        self.assertEqual(proof[0]['new']['source_sha256'],'b'*64)

    def test_unobserved_old_gap_does_not_create_part_spanning_new_coverage(self):
        old=[row(0),row(4)];new=[row(t) for t in (1,2,3)]
        report,batches,_=run(old,new,[(M,4*M,3,3,0)])
        self.assertEqual([len(batch) for batch in batches],[1,1])
        self.assertEqual(report['overlap_rows'],0)

    def test_economic_causal_unit_flag_or_extra_field_mismatch_refuses(self):
        old=[row(0)]
        for key,value in [('close',Decimal('1.000000000000000002')),
                          ('volume',Decimal('0.000000000000000000000002')),
                          ('known_from_ms',2*M),('known_time_basis','OTHER'),
                          ('quality_flags',['GAP']),('extra','invented')]:
            changed=dict(row(0));changed[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                run(old,[changed],[(0,M,1,1,0)])

    def test_canonical_evidence_never_uses_float_rounding(self):
        encoded=canonical_encoded(row(0))
        self.assertEqual(Decimal(json.loads(encoded)['volume']['decimal']),Decimal('1e-24'))
        self.assertIn(b'1.000000000000000001',encoded)
        for invalid in (1.0,Decimal('NaN'),{'decimal':'1'},True):
            value=row(0);value['close']=invalid
            with self.subTest(value=str(invalid)),self.assertRaises(QualificationError):
                canonical_encoded(value)

    def test_missing_new_duplicate_reverse_or_out_of_range_rows_refuse(self):
        old=[row(t) for t in range(3)];coverage=[(0,3*M,3,3,0)]
        for new in ([row(0),row(2)],[row(0),row(0),row(1),row(2)],
                    [row(1),row(0),row(2)],[row(0),row(1),row(2),row(3)]):
            with self.subTest(new=[r['time'] for r in new]),self.assertRaises(QualificationError):
                run(old,new,coverage)

    def test_new_row_without_coverage_is_never_silently_deduped(self):
        with self.assertRaisesRegex(QualificationError,'UNDECLARED_NEW_OVERLAP'):
            run([row(0)],[row(0)],[])

    def test_extra_new_observation_in_old_gap_is_retained_only_in_new(self):
        old=[row(0),row(2)];new=[row(t) for t in range(3)]
        report,batches,_=run(old,new,[(0,3*M,3,3,0)])
        self.assertEqual(report['overlap_rows'],2);self.assertEqual(batches,[])

    def test_wrong_old_count_boundary_identity_or_order_refuses(self):
        old=[row(0),row(1)]
        for changes in (dict(expected_old_rows=3),dict(expected_first_ms=M),
                        dict(expected_last_ms=2*M),dict(identity=('BTC-USDT-SWAP',*tuple(old[0][k] for k in IDENTITY)[1:]))):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):run(old,[],[],**changes)
        for changed in ([row(1),row(0)],[row(0),row(0)]):
            with self.assertRaises(QualificationError):run(changed,[],[])

    def test_coverage_must_be_complete_aligned_bounded_and_nonoverlapping(self):
        for values in ([(0,M,1,0,1)],[(0,2*M,1,1,0)],[(1,M,1,1,0)],
                       [(0,2*M,2,2,0),(M,3*M,2,2,0)],[(False,M,1,1,0)]):
            with self.subTest(values=values),self.assertRaises(QualificationError):complete_ranges(values)

    def test_callbacks_stop_before_more_rows_and_failure_is_not_reported_pass(self):
        def stop(value):raise RuntimeError('retain refused')
        with self.assertRaisesRegex(RuntimeError,'retain refused'):
            run([row(0)],[],[],retain=stop)
        with self.assertRaisesRegex(RuntimeError,'overlap refused'):
            run([row(0)],[row(0)],[(0,M,1,1,0)],
                overlap=lambda value:(_ for _ in ()).throw(RuntimeError('overlap refused')))

    def test_batch_row_ceiling_and_provenance_digest_change(self):
        old=[row(t) for t in range(4097)]
        report,batches,_=run(old,[],[])
        self.assertEqual([len(batch) for batch in batches],[4096,1])
        first=run([row(0)],[row(0)],[(0,M,1,1,0)])[0]
        changed=dict(row(0));changed['source_sha256']='b'*64
        second=run([row(0)],[changed],[(0,M,1,1,0)])[0]
        self.assertNotEqual(first['overlap_provenance_sha256'],second['overlap_provenance_sha256'])

    def test_byte_ceiling_flushes_before_row_ceiling(self):
        old=[row(t) for t in range(1500)]
        for value in old:value['quality_flags']=['SYNTHETIC_LONG_FLAG_'+'x'*6000]
        _,batches,_=run(old,[],[])
        self.assertGreater(len(batches),1)
        self.assertEqual(sum(map(len,batches)),1500)
        self.assertTrue(all(len(batch)<4096 and sum(len(canonical_encoded(r)) for r in batch)<=8*1024**2
            for batch in batches))


if __name__ == '__main__':unittest.main()
