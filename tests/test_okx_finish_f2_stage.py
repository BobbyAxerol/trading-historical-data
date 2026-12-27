"""Generated full F2 context/remaining-cost arithmetic, not runtime evidence."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tests.test_okx_finish_f2_qualification import registration
from tools.okx_overnight import f_finish_budget as f,f_finish_f2_qualification as q,f_finish_f2_stage as p


def measured():
    qualification=dict(status='F2_FOUR_PHYSICAL_WHOLE_WINDOWS_NOT_BULK_ACCEPTANCE',
        charged_resources=dict(cpu_seconds_charged=500.,read_bytes_charged=27*q.GIB,
            temp_bytes=0,output_bytes=128*q.MIB),writer_rows=178560,eligible_rows=12349668,
        eligible_windows=289,writer_process_cpu_seconds=10.,
        private_queries=[dict(process_cpu_seconds=.1,private_query_pass=True) for _ in range(4)])
    old=dict(status='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE',
        charged_resources=dict(cpu_seconds_charged=9619.124083,read_bytes_charged=49170437925))
    return qualification,old


class F2StageTests(unittest.TestCase):
    def test_single_worker_context_does_not_rewrite_qualification_policy(self):
        original=deepcopy(q.CAPS);reg=registration()
        reg.update(schema=p.SCHEMA,caps=deepcopy(p.CAPS),tests=list(p.TESTS),bulk_authorized=True,
            bulk_mode='CONDITIONAL_SAME_WORKER_AFTER_NATIVE_FIT',publication_preparation_complete=True,
            publication_cpu_reserve=6000,controller_cpu_reserve=600,
            old_ohlcv_reference=dict(path='_primus_metadata/fixture/release.json',sha256='a'*64))
        reg['worker_deadline_epoch']=reg['worker_started_epoch']+24*3600
        self.assertIs(p.validate_registration(reg,now=f.ACTIVATED+101),reg)
        self.assertEqual(q.CAPS,original)
        with self.assertRaises(QualificationError):q.validate_registration(reg,now=f.ACTIVATED+101)
        reg['publication_preparation_complete']=False
        with self.assertRaises(QualificationError):p.validate_registration(reg,now=f.ACTIVATED+101)

    def test_fit_includes_whole_original_scan_twice_and_separate_2x_margin(self):
        result=p.remaining_fit(*measured(),pilot_bytes=64*q.MIB)
        self.assertEqual(result['uncertainty_multiplier'],2)
        self.assertEqual(result['full_original_scan_multiplier'],2)
        self.assertEqual(result['extra_remaining_cpu_reserve'],1500)
        self.assertEqual(result['prior_public_preservation_output_reserve'],8*q.GIB)
        self.assertGreater(result['worker_total_cpu_estimate'],40000)
        self.assertLessEqual(result['worker_total_cpu_estimate'],50000)
        self.assertTrue(result['publication_controller_reserved_separately'])
        self.assertFalse(result['consumer_released'])

    def test_actual_expensive_writer_cannot_be_discounted_to_fit(self):
        qualification,old=measured();qualification['writer_process_cpu_seconds']=1000.
        with self.assertRaisesRegex(QualificationError,'WHOLE_REMAINING_FIT'):
            p.remaining_fit(qualification,old,pilot_bytes=64*q.MIB)

    def test_qualification_caps_missing_query_and_nonfinite_cost_stop(self):
        for change in (lambda q:q['charged_resources'].update(cpu_seconds_charged=2000.),
                lambda q:q['charged_resources'].update(read_bytes_charged=33*p.q.GIB),
                lambda q:q.update(writer_process_cpu_seconds=float('nan')),
                lambda q:q.update(writer_process_cpu_seconds=0),
                lambda q:q['private_queries'].pop()):
            qualification,old=measured();change(qualification)
            with self.assertRaises(QualificationError):p.remaining_fit(qualification,old,pilot_bytes=64*q.MIB)

    def test_worker_controller_publication_and_prep_fit_existing_F2_allocation(self):
        cpu=p.CAPS['cpu_seconds']+600+6000+2400
        self.assertEqual(cpu,59000)
        self.assertLessEqual(cpu*1000,f.STAGES['F2'][0])
        self.assertLessEqual(p.CAPS['read_bytes']+32*q.GIB+512*q.MIB+384*q.MIB,f.STAGES['F2'][1])
        self.assertLessEqual(p.CAPS['output_bytes']+4*q.GIB+16*q.MIB+32*q.MIB,f.STAGES['F2'][2])


if __name__=='__main__':unittest.main()
