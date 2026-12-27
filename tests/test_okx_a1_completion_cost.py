"""Tiny generated cost-model tests, no market files/DB/native imports."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_a1_final_gate as final_tests
from tools.okx_overnight.a1_completion_cost import estimate, STAGES, PINS, GIB


class CompletionCostTests(unittest.TestCase):
    def fixture(self):
        bound, measured, selected = final_tests.FinalGateTests().fixture()
        bound['measurement'] = {}
        for a in bound['artifacts']: a['receipt_signature'] = [1,2,100,3,4]
        for k, own in measured.items():
            bound['groups'][k]['parquet_bytes'] = 1000
            bound['measurement'][k] = dict(artifact=dict(receipt_signature=[1,2,100,3,4]))
            own['part']['bytes'] = 100
            result = own['variants']['batched_prepared_checker']['result']
            for stage in STAGES:
                if stage != 'normalization':
                    result['stage_measurements'][stage] = dict(cpu_seconds=.1, wall_seconds=.1, calls=1)
            result.update(read_charged_bytes=1000, canonical_payload_bytes=100)
        historical = dict(observed_resources=dict(process_tree_cpu_seconds=100, cgroup_cpu_seconds=101),
                          wall_seconds=120, read_bytes_charged=GIB)
        options = dict(database_sizes={k:10000 for k in measured}, verification=historical,
                       prefix_run=deepcopy(historical),
                       prefix_proof=dict(status='EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE', rows=27876073,
                           input_inventory_sha256=next(iter(PINS.values())), consumer_released=False,
                           original_opened_for_write=False, originals=[dict(bytes=5782431758)]),
                       prior=dict(cpu_seconds=77644.365589,new_read_bytes=80146184804,
                                  temp_bytes=57573617664,output_bytes=1112109056))
        return bound, measured, selected, options

    def cost(self, data=None):
        b,m,s,k = data or self.fixture()
        return estimate(b,m,s,**k)

    def test_complete_but_never_admission_or_acceptance(self):
        x=self.cost()
        self.assertEqual(x['source_rows'],800+259206)
        self.assertFalse(x['worker_start_authorized']);self.assertFalse(x['consumer_released'])
        self.assertFalse(x['budgets_reset']);self.assertFalse(x['cpu_cap_divisor_used'])
        self.assertFalse(x['current_larger_db_requalified']);self.assertFalse(x['full_density_sort_measured'])

    def test_every_stage_and_residual_included_once(self):
        x=self.cost();s=x['stages']
        self.assertTrue(set(STAGES)<=set(s))
        self.assertAlmostEqual(s['normalization']['cpu_seconds'],160)
        self.assertAlmostEqual(s['unprofiled_overhead']['cpu_seconds'],384)
        self.assertGreater(s['reconciliation_sort']['cpu_seconds'],16)
        self.assertAlmostEqual(x['projected']['cpu_seconds'],sum(v['cpu_seconds'] for v in s.values()))

    def test_prefix_saves_no_normalization_or_staging_in_estimate(self):
        x=self.cost()
        self.assertFalse(x['insertion_savings_taken'])
        self.assertEqual(x['proven_checkpoint_rows'],27876073)
        self.assertAlmostEqual(x['stages']['checkpoint_hash_copy_prefix_reserve']['cpu_seconds'],202)

    def test_old_costs_and_full_new_allowance_stay_cumulative(self):
        x=self.cost()
        self.assertAlmostEqual(x['cumulative_caps_test']['cpu_seconds'],217644.365589)
        self.assertEqual(x['original_unknown_read_tail'],'UNKNOWN_RETAINED')

    def test_total_read_not_conflated_with_disk_envelope(self):
        x=self.cost()
        self.assertEqual(x['projected']['read_bytes'],sum(x['reads'].values()))
        self.assertGreater(x['proposed_caps']['read_bytes'],x['proposed_caps']['temp_bytes'])

    def test_missing_nonfinite_or_double_counted_stages_refused(self):
        for mutation in ('missing','nan','overlap'):
            b,m,s,k=self.fixture();profile=next(iter(m.values()))['variants']['batched_prepared_checker']['result']['stage_measurements']
            if mutation=='missing':profile.pop('canonical_write_readback')
            elif mutation=='nan':profile['staging_append']['cpu_seconds']=float('nan')
            else:profile['staging_append']['cpu_seconds']=100
            with self.assertRaises(QualificationError):self.cost((b,m,s,k))

    def test_unproved_prefix_fake_size_or_original_write_refused(self):
        for field,value in [('rows',144000000),('originals',[dict(bytes=29*GIB)]),
                            ('original_opened_for_write',True)]:
            b,m,s,k=self.fixture();k['prefix_proof'][field]=value
            with self.assertRaises(QualificationError):self.cost((b,m,s,k))

    def test_expensive_actual_history_cannot_be_hidden(self):
        b,m,s,k=self.fixture();k['verification']['wall_seconds']=10**9
        self.assertIn('wall_seconds',self.cost((b,m,s,k))['blocking_resources'])
        b,m,s,k=self.fixture();k['prior']['cpu_seconds']=220000
        self.assertIn('aggregate_cpu_seconds',self.cost((b,m,s,k))['blocking_resources'])


if __name__=='__main__': unittest.main()
