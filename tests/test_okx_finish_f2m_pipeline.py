"""Additive generation parity/guard wiring; not actual native/user acceptance."""
import ast
import inspect
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2m_stage as stage,f_finish_f2r_stage as oldstage
from tools.okx_overnight import f_finish_f2m_release as release,f_finish_f2r_release as oldrelease
from tools.okx_overnight import f_finish_f2m_runtime as runtime,f_finish_f2r_runtime as oldruntime
from tools.okx_overnight import f_finish_f2m_control as c,f_finish_f2m_budget as b
from tools.okx_overnight import f_finish_f2m_qualification as q,f_finish_f2_qualification as oldq
from tests.test_okx_finish_f2_control import registration

class MonitorSafePipelineTests(unittest.TestCase):
    def test_all_data_functions_remain_exact_original(self):
        for name in ('qualification_plan','qualify_windows','query_windows','validate_registration'):
            self.assertEqual(ast.dump(ast.parse(inspect.getsource(getattr(q,name)))),
                ast.dump(ast.parse(inspect.getsource(getattr(oldq,name)))))
        self.assertEqual(ast.dump(ast.parse(inspect.getsource(stage.after_qualification))),
            ast.dump(ast.parse(inspect.getsource(oldstage.after_qualification))))
        self.assertIs(stage.remaining_fit,oldstage.remaining_fit)
    def test_release_validation_and_all_metadata_gates_identical(self):
        for name in ('settled_result','prepare_metadata','verify_index','cases','freeze_reader'):
            self.assertEqual(ast.dump(ast.parse(inspect.getsource(getattr(release,name)))),
                ast.dump(ast.parse(inspect.getsource(getattr(oldrelease,name)))))
    def test_new_exact_runtime_start_and_budget(self):
        args=registration();args['now']=b.FIRST+3600
        args['config']['recovery_authority_sha256']='a'*64
        value=c.stage_registration(**args)
        self.assertEqual(value['starts_consumed'],3)
        self.assertEqual(value['f2m_deadline_epoch'],1794942871)
        self.assertEqual(value['controller_cpu_reserve'],2500)
        self.assertEqual(c.RESERVATION['cpu_millis']+b.PREP['cpu_millis'],b.CAPS['cpu_millis'])
        self.assertEqual(c.RESERVATION['read_bytes']+b.PREP['read_bytes'],b.CAPS['read_bytes'])
        self.assertNotEqual(runtime.RUN,oldruntime.RUN)
        self.assertIn('f_finish_f2m_stage',runtime.bootstrap('a'*64,'b'*64)[-1])
    def test_monitor_pause_keeps_all_original_hard_checks(self):
        source=inspect.getsource(q.inside)
        for text in ('MonitorPause','health.wait(hard_guard=lambda:hard_guard(force=True))',
            'F2_QUAL_FAST_FIXED_CAP','F2_QUAL_FRESH_ACTUAL_HOST_ACK_AND_PINS','host_admission',
            'fence(facts','F2_QUAL_EXACT_INPUT_HASH','F2_QUAL_ORIGINAL_DB_HASH_IDENTITY',
            'F2_QUAL_SOURCE_UNCHANGED_AFTER_WHOLE_WINDOWS'):
            self.assertIn(text,source)
        self.assertNotIn('F2_QUAL_HEALTHY_MONITOR',source)
    def test_controller_keeps_prior_maps_and_third_generation_only(self):
        source=inspect.getsource(c.immutable_predecessors)
        for text in ('210','218','222','1e6d41b','F2M_FIRST_RECOVERY_ZIP_IMMUTABLE'):
            self.assertIn(text,source)
        source=inspect.getsource(c.run)
        self.assertIn("'20261116-F2-R-v1'",source)
        self.assertIn('health.wait(hard_guard=lambda:hard_guard(True))',source)
        self.assertIn('recovery.reserve(db,original_db',source)
        self.assertIn('actual_profile(actual,reg,cid)',source)
        self.assertIn("validate_preflight(a.document(runtime.RECOVERY/'prep-1/preflight-2/result.json'))",source)
    def test_two_cycle_preflight_cannot_be_replaced_by_single_healthy_sample(self):
        with self.assertRaises(ValueError):
            c.validate_preflight(dict(status='F2M_TWO_MONITOR_CYCLES_PREFLIGHT_PASS_NOT_WORKER_ADMISSION',
                observation=dict(ready=True,observations=1,elapsed_seconds=1,sample=dict(healthy=True))))
    def test_volatile_no_intent_never_proves_zero_component_cost(self):
        source=inspect.getsource(c.run)
        self.assertIn('debit=RESERVATION\n',source)
        self.assertNotIn('debit=RESERVATION if launch_intent else',source)
        self.assertIn('terminal.settlement(worker=worker_facts,publication=None,control=None)',source)

if __name__=='__main__':unittest.main()
