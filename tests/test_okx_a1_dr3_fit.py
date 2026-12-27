"""Exact cost dimensions: prefix inserts are avoidable, normalization isn't."""
from copy import deepcopy
import unittest
from tests.test_okx_a1_resume_fit import fixture
from tools.okx_overnight.a1_dr3_fit import fit


def arguments():
    args=fixture()
    args['bound']['artifacts']=[dict(group=str(i//31),rows=10000 if i%31<30 else 30760,
        receipt_signature=[1,1,100,1,1]) for i in range(248)]
    for value in args['measurements'].values(): value['report_sha256']='a'*64
    args.update(prefix_rows=10000,pending_prefix_rows=10000,clone_temp_bytes=100,
        normalization={k:dict(status='WHOLE_PART_NORMALIZATION_MEASURED_NOT_ACCEPTANCE',
            rows=own['part']['rows'],physical_bytes=own['part']['bytes'],part=deepcopy(own['part']),
            report_sha256='a'*64,db_opened=False,full_sort_measured=False,source_accepted=False,
            inserted_rows=0,cpu_seconds=3.0) for k,own in args['measurements'].items()})
    return args


class DR3FitTests(unittest.TestCase):
    def test_normalization_not_free_with_prefix_skip(self):
        args=arguments(); result=fit(**args)
        args['pending_prefix_rows']=0; boundary=fit(**args)
        self.assertAlmostEqual(result['estimated_totals']['cpu_seconds']-boundary['estimated_totals']['cpu_seconds'],
            2*3*10000/33076)
        self.assertTrue(result['all_prefix_rows_still_checked']); self.assertFalse(result['source_accepted'])

    def test_new_clone_is_not_hidden_in_old_retained_allocation(self):
        args=arguments(); before=fit(**args); args['clone_temp_bytes']+=500
        after=fit(**args)
        self.assertEqual(after['estimated_totals']['temp_bytes']-before['estimated_totals']['temp_bytes'],500)

    def test_prior_costs_never_refunded(self):
        args=arguments(); before=fit(**args); args['already_cpu']+=1000
        after=fit(**args)
        self.assertEqual(after['estimated_totals']['cpu_seconds']-before['estimated_totals']['cpu_seconds'],1000)

    def test_nan_partial_file_or_insert_cost_cannot_be_normalization(self):
        for key,value in [('cpu_seconds',float('nan')),('rows',1743),('inserted_rows',1),('db_opened',True)]:
            args=arguments(); args['normalization']['0'][key]=value
            with self.subTest(key=key),self.assertRaises(Exception): fit(**args)

    def test_no_mutation_and_no_future_sort_discount(self):
        args=arguments(); saved=deepcopy(args); result=fit(**args)
        self.assertEqual(args,saved); self.assertTrue(result['full_final_sort_still_required'])

    def test_normalization_alone_can_fail_cpu_fit(self):
        args=arguments(); args['caps']['cpu_seconds']=1
        self.assertIn('cpu_seconds',fit(**args)['blocking_resources'])


if __name__=='__main__': unittest.main()
