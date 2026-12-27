"""Generated dimensional-screen fixtures; no engine, runtime or market IO."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_final_gate import GROUPS,screen


class FinalGateTests(unittest.TestCase):
    def fixture(self):
        bound=dict(groups={k:dict(rows=100,files=31) for k in GROUPS},
            artifacts=[{} for _ in range(248)],parquet_rows=800)
        measured={};selected=[]
        for k in GROUPS:
            part=dict(rows=10,sha256='1'*64);pin='2'*64
            selected.append(dict(group=k,part=part,artifact=dict(report_sha256=pin)))
            measured[k]=dict(status='WHOLE_PART_COMBINED_PIPELINE_PARITY_NOT_ACCEPTANCE',
                rows=10,part=part,report_sha256=pin,data_accepted=False,consumer_released=False,
                comparisons={label:dict(all_canonical_fields_compared=True,
                    all_staging_fields_digest_ordinal_compared=True)
                    for label in ('batched_original_checker','batched_prepared_checker')},
                variants=dict(batched_prepared_checker=dict(
                    measurement=dict(cpu_seconds=4,wall_seconds=5),
                    result=dict(status='MEASUREMENT_ONLY_NOT_ACCEPTANCE',source_rows=10,
                        source_parts=1,prepared_exact_checker=True,source_proof_verified=False,
                        consumer_released=False,stage_measurements=dict(normalization=dict(
                            calls=1,cpu_seconds=1,wall_seconds=2))))))
        return bound,measured,selected

    def run_screen(self,args=None,**overrides):
        options=dict(now_epoch=1000,deadline_epoch=2000,cpu_cap=1000,cpu_reserved=10)
        options.update(overrides)
        return screen(*(args or self.fixture()),**options)

    def test_partial_screen_never_becomes_full_fit_or_start_authority(self):
        d=self.run_screen()
        self.assertEqual(d['normalization_cpu_with_reserve'],170)
        self.assertEqual(d['normalization_wall_with_reserve'],380)
        self.assertFalse(d['worker_start_authorized']);self.assertFalse(d['full_remaining_fit_proved'])
        self.assertFalse(d['current_prefix_requalified']);self.assertFalse(d['data_accepted'])
        self.assertEqual(d['status'],'NORMALIZATION_SCREEN_FITS_FULL_FIT_STILL_REQUIRED')

    def test_necessary_cpu_or_wall_failure_stops_before_any_worker(self):
        for options,block in [(dict(cpu_cap=169),'cpu_seconds'),
                (dict(deadline_epoch=1380),'wall_seconds'),(dict(deadline_epoch=999),'wall_seconds')]:
            d=self.run_screen(**options)
            self.assertEqual(d['status'],'FINAL_PREFLIGHT_STOP');self.assertIn(block,d['blocking_resources'])
            self.assertFalse(d['worker_start_authorized'])

    def test_cpu_equality_fits_but_wall_equality_cannot_leave_reserve(self):
        self.assertNotIn('cpu_seconds',self.run_screen(cpu_cap=170)['blocking_resources'])
        self.assertIn('wall_seconds',self.run_screen(deadline_epoch=1380)['blocking_resources'])

    def test_no_cpu_divisor_or_prefix_normalization_discount(self):
        d=self.run_screen()
        self.assertFalse(d['cpu_cap_divisor_used'])
        self.assertTrue(d['normalization_required_even_for_retained_prefix'])
        self.assertFalse(d['insertion_sort_write_s1_benchmark_publication_costs_included'])

    def test_nonfinite_bool_or_reduced_margin_envelopes_rejected(self):
        for field,values in [('multiplier',[1,True,float('nan'),float('inf')]),
                ('cpu_cap',[True,0,1000.0]),('cpu_reserved',[-1,True,1000]),
                ('now_epoch',[True,float('nan'),float('inf')]),('wall_reserve',[59,True])]:
            for value in values:
                with self.subTest(field=field,value=value),self.assertRaises(QualificationError):
                    self.run_screen(**{field:value})

    def test_missing_group_or_false_inventory_count_rejected(self):
        for field,value in [('parquet_rows',799),('artifacts',[])]:
            args=deepcopy(self.fixture());args[0][field]=value
            with self.assertRaises(QualificationError):self.run_screen(args)
        args=deepcopy(self.fixture());args[0]['groups'].pop(next(iter(GROUPS)))
        with self.assertRaises(QualificationError):self.run_screen(args)

    def test_bad_whole_part_provenance_or_relabelled_acceptance_rejected(self):
        for field,value in [('rows',11),('part',{}),('report_sha256','f'*64),
                ('data_accepted',True),('consumer_released',True)]:
            args=deepcopy(self.fixture());args[1][next(iter(GROUPS))][field]=value
            with self.assertRaises(QualificationError):self.run_screen(args)

    def test_invalid_stage_or_unqualified_checker_rejected(self):
        for field,value in [('cpu_seconds',0),('cpu_seconds',float('nan')),
                ('wall_seconds',6),('calls',0)]:
            args=deepcopy(self.fixture())
            stage=args[1][next(iter(GROUPS))]['variants']['batched_prepared_checker']['result']['stage_measurements']['normalization']
            stage[field]=value
            with self.assertRaises(QualificationError):self.run_screen(args)
        args=deepcopy(self.fixture())
        args[1][next(iter(GROUPS))]['variants']['batched_prepared_checker']['result']['prepared_exact_checker']=False
        with self.assertRaises(QualificationError):self.run_screen(args)

    def test_missing_all_field_parity_rejected(self):
        args=deepcopy(self.fixture());item=args[1][next(iter(GROUPS))]
        item['comparisons']['batched_prepared_checker']['all_staging_fields_digest_ordinal_compared']=False
        with self.assertRaises(QualificationError):self.run_screen(args)

    def test_packet_keeps_old_master_costs_and_all_new_limits(self):
        from tools.okx_overnight import a1_final_preflight as p
        value=p.policy()
        self.assertEqual(p.DEADLINE,p.PREP_STARTED+28800)
        self.assertLess(p.DEADLINE,p.MASTER_DEADLINE)
        self.assertAlmostEqual(p.PRIOR['cpu_seconds'],77044.365589)
        self.assertLessEqual(p.PRIOR['cpu_seconds']+p.CAPS['cpu_seconds'],110000)
        for field,prior,cap in [('read_bytes','new_read_bytes',256),
                ('temp_bytes','temp_bytes',128),('output_bytes','output_bytes',24)]:
            self.assertLessEqual(p.PRIOR[prior]+p.CAPS[field],cap*p.GIB)
        self.assertEqual((value['max_starts'],value['full_worker_retries'],value['network_gets']),(3,0,0))
        self.assertFalse(value['prior_budgets_reset'])

    def test_missing_owner_activation_refused_before_source_or_runtime_io(self):
        from tools.okx_overnight import a1_final_preflight as p
        with patch.dict(p.os.environ,{p.APPROVAL_ENV:'not-approved'}),patch.object(p,'source') as source:
            with self.assertRaisesRegex(QualificationError,'EXPLICIT_APPROVAL_BEFORE_IO'):p.main()
            source.assert_not_called()

    def test_immutable_receipt_pins_and_no_original_db_in_preflight_policy(self):
        from tools.okx_overnight import a1_final_preflight as p
        self.assertEqual(len(p.RECEIPTS),6)
        self.assertFalse(p.policy()['original_db_or_payload_access_for_this_preflight'])
        self.assertEqual(p.policy()['conditional_publish_dataset'],'okx_nonbook_history_v1')
        self.assertTrue(p.policy()['publication_requires_full_a1_benchmark_reader_two_user_pass'])
