"""Generated/static F2-R source gates, never worker/market/user/CAS evidence."""
import ast
import inspect
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2r_control as c,f_finish_f2r_budget as b
from tools.okx_overnight import f_finish_f2r_stage as stage,f_finish_f2_stage as old_stage
from tools.okx_overnight import f_finish_f2r_release as release,f_finish_f2_release as old_release
from tools.okx_overnight import f_finish_f2r_publish as publication
from tests.test_okx_finish_f2_control import registration


class RecoveryControlTests(unittest.TestCase):
    def test_inclusive_caps_include_prep_full_worker_publication_and_controller(self):
        self.assertEqual(c.RESERVATION['cpu_millis']+b.PREP['cpu_millis'],b.CAPS['cpu_millis'])
        self.assertEqual(c.RESERVATION['read_bytes']+b.PREP['read_bytes'],b.CAPS['read_bytes'])
        self.assertLessEqual(c.RESERVATION['output_bytes']+b.PREP['output_bytes'],b.CAPS['output_bytes'])
        self.assertEqual(c.CONTROL_CAPS['cpu_seconds'],2500)

    def test_new_registration_keeps_original_policy_but_not_its_start_or_token(self):
        args=registration();args['now']=b.FIRST+3600
        args['config']['recovery_authority_sha256']='a'*64
        reg=c.stage_registration(**args)
        self.assertEqual(reg['starts_consumed'],2);self.assertEqual(reg['f_reservation_token'],c.TOKEN)
        self.assertEqual(reg['controller_cpu_reserve'],2500);self.assertEqual(reg['f2r_deadline_epoch'],b.DEADLINE)
        self.assertFalse(reg['f2r_original_failure_reclassified'])
        self.assertLessEqual(reg['publication_deadline_epoch'],b.DEADLINE)

    def test_complete_canonical_body_preserved_except_explicit_controller_reserve(self):
        body=inspect.getsource(old_stage.after_qualification).replace("reg['controller_cpu_reserve']==600",
            "reg['controller_cpu_reserve']==2500")
        self.assertEqual(ast.dump(ast.parse(body)),ast.dump(ast.parse(inspect.getsource(stage.after_qualification))))
        self.assertIs(stage.remaining_fit,old_stage.remaining_fit)

    def test_host_validation_supplies_explicit_authority_without_container_path(self):
        raw=b'authority';reg=dict(old_ohlcv_reference={},publication_preparation_complete=True,
            publication_cpu_reserve=6000,controller_cpu_reserve=2500,
            bulk_mode='CONDITIONAL_SAME_WORKER_AFTER_NATIVE_FIT')
        with patch.object(stage.q,'validate_registration'),patch.object(stage.runtime,'recovery_envelope') as envelope,\
             patch.object(stage.runtime.a,'read',side_effect=AssertionError('host must not read /control')),\
             patch('loaders.okx_snapshot_catalog.reference'):
            self.assertIs(stage.validate_registration(reg,now=1,authority_raw=raw),reg)
            envelope.assert_called_once_with(reg,authority_raw=raw)
        self.assertIn("authority_raw=a.read(runtime.RECOVERY/'authority.json')",inspect.getsource(c.run))

    def test_all_original_release_and_metadata_predicates_are_identical(self):
        for name in ('settled_result','prepare_metadata','verify_index','cases','freeze_reader'):
            self.assertEqual(ast.dump(ast.parse(inspect.getsource(getattr(release,name)))),
                ast.dump(ast.parse(inspect.getsource(getattr(old_release,name)))))
        self.assertIs(release.runtime,c.runtime)

    def test_new_package_entrypoint_and_paths_never_static_old_context(self):
        from tests.test_okx_finish_f2_publish import registration as params
        value=params();value['deadline_epoch']=b.FIRST+3600
        command=publication.native_argv('a'*64,value,now=b.FIRST)
        self.assertIn('f_finish_f2r_publish',command[-1]);self.assertIn(str(c.runtime.RUN),str(command))

    def test_reservation_before_reader_and_market_inputs_no_original_ledger_write(self):
        source=inspect.getsource(c.run)
        self.assertLess(source.index('recovery.reserve('),source.index('release.freeze_reader('))
        self.assertIn("mode=ro",source);self.assertNotIn('f.reserve(',source);self.assertNotIn('f.settle(',source)
        self.assertIn('cm.terminal_identity(inspect(prior_cid))==previous',source)
        self.assertNotIn('facts=clean_prior()',source)

    def test_both_old_frozen_maps_checked_before_any_registration(self):
        source=inspect.getsource(c.immutable_predecessors)
        for token in ('210','218','source_sha256',"old_runtime.RUN/'source.zip'",'IMMUTABLE_COMMIT'):
            self.assertIn(token,source)
        run=inspect.getsource(c.run)
        self.assertLess(run.index('immutable_predecessors()'),run.index('recovery.reserve('))

    def test_output_overrun_returned_raw_so_meter_can_persist_refusal(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'publication').mkdir()
            with patch.object(c.meter,'allocation_many',return_value=dict(output_bytes=32*c.MIB,temp_bytes=0)):
                total=c.controller_metadata(root)
            self.assertEqual(total,32*c.MIB)
            observed=c.cm.operands(started=b.FIRST,now=b.FIRST+1,cpu_seconds=1,
                rchar_bytes=1,logical_bytes=1,output_bytes=total,deadline=b.DEADLINE)
            self.assertIn('F2R_CONTROL_OUTPUT',observed['refusal_reasons'])
        self.assertIn('control/failure-operands.json',inspect.getsource(c.run))


if __name__=='__main__':unittest.main()
