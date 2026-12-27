"""Tiny HOST handoff contracts, not market or source qualification."""
import os
import unittest
from unittest.mock import Mock,patch
from tools import f4_dated_host_20261126 as h
from tools.okx_overnight import f4r_context as c


class Host(unittest.TestCase):
    def test_bootstrap_has_explicit_context_fixed_source_pin_and_qualified_python(self):
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}):
            value=h.bootstrap('a'*64,'commission')
        self.assertIn(c.DATED_RECOVERY_NAME,value)
        self.assertIn('native-126-2g/source.zip',value)
        self.assertIn('a'*64,value)
        self.assertIn('dispatch(\'commission\')',value)
        self.assertEqual(h.PYTHON,'/home/bobby/pool_alpha/.venv-hmd-reader/bin/python')

    def test_invalid_pin_or_action_has_no_io(self):
        with self.assertRaises(Exception):h.bootstrap('bad','commission')
        with self.assertRaises(Exception):h.bootstrap('a'*64,'retry')

    def test_config_changes_source_and_reader_not_old_financial_identity(self):
        from tools.okx_overnight import f4_production18_runtime as r,f4_production18_control as ctl
        old=dict(finite_token=h.a.WORKER_TOKEN,first_preparation_epoch=h.a.FIRST,
            deadline_epoch=h.a.DEADLINE,source_zip_sha256='old',source_path='old',
            manifest_sha256='old',scope_sha256='b'*64,activation_binding='original')
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}):
            result=h.config_for({'source_zip_sha256':'a'*64},old)
        for key in ('finite_token','first_preparation_epoch','deadline_epoch','scope_sha256','activation_binding'):
            self.assertEqual(result[key],old[key])
        self.assertEqual(result['source_zip_sha256'],'a'*64)
        self.assertEqual(result['manifest_sha256'],h.a.MANIFEST)
        self.assertEqual(result['source_path'],str(r.STAGE/'source.zip'))
        self.assertEqual(old['source_zip_sha256'],'old')
        for field in ('finite_token','first_preparation_epoch','deadline_epoch'):
            bad=dict(old,**{field:'changed'})
            with self.subTest(field=field),self.assertRaises(Exception):h.config_for({'source_zip_sha256':'a'*64},bad)

    def test_dispatch_requires_exact_context_before_any_market(self):
        with patch.dict(os.environ,{c.KEY:c.DATED_NAME}),patch.object(h,'commission') as run:
            with self.assertRaises(Exception):h.dispatch('commission')
            run.assert_not_called()

    def test_follow_launch_requires_real_canary_marker(self):
        with patch.object(h,'doc',return_value={'status':'not-canary'}),patch.object(h.subprocess,'run') as run:
            with self.assertRaises(Exception):h.launch_follow('a'*64)
            run.assert_not_called()

    def test_full_admission_preserves_real_pricing_calendar_and_live_gates(self):
        from contextlib import ExitStack
        from tools.okx_overnight import f4full_pricing as pricing,f4finish_fit as fit,f4_calendar_forecast as cal
        from tools.okx_overnight import f4window_control as window
        zero={k:0 for k in cal.CAPS}
        price=dict(finite_price=zero,prep_debit=h.a.PRICING_PREP,finalization=zero,
            modes={mode:{'transaction':zero} for mode in cal.MODES},transactions={'fixture':True})
        shared=Mock();shared.report.return_value={'charged':zero};config={'fixture':True}
        packed=dict(status='FORECAST_PACKABLE_NOT_ADMISSION',plan={'steps':[dict(name='canary',day=0)]})
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}))
            build=stack.enter_context(patch.object(pricing,'build',return_value=price))
            screen=stack.enter_context(patch.object(fit,'screen',return_value={'fixture':'fit'}))
            require=stack.enter_context(patch.object(fit,'require_fit'))
            pack=stack.enter_context(patch.object(cal,'pack',return_value=packed))
            life=stack.enter_context(patch.object(window,'lifetime'))
            live=stack.enter_context(patch.object(window,'ensure_live_window'))
            write=stack.enter_context(patch.object(h,'exclusive_json'))
            stack.enter_context(patch.object(h,'now',return_value=1000))
            h.full_admission(config,Mock(),shared,fresh=False)
            build.assert_called_once_with(config,policy=h.a);screen.assert_called_once();require.assert_called_once()
            self.assertEqual(pack.call_args.kwargs['dated_caps'],h.a.DATED_CAPS)
            self.assertEqual(pack.call_args.kwargs['mode_order'],cal.MODES)
            life.assert_called_once_with(price);live.assert_not_called()
            self.assertIn('pre-renewal-qualified-prices.json',[p.args[0].name for p in write.call_args_list])
            h.full_admission(config,Mock(),shared,fresh=True)
            live.assert_called_once_with(config,now_ms=1000)

    def test_full_admission_stops_before_get_on_unfit_calendar(self):
        from tools.okx_overnight import f4full_pricing as pricing,f4finish_fit as fit,f4_calendar_forecast as cal
        zero={k:0 for k in cal.CAPS};shared=Mock();shared.report.return_value={'charged':zero}
        prices=dict(finite_price=zero,prep_debit=h.a.PRICING_PREP,finalization=zero,
            modes={mode:{'transaction':zero} for mode in cal.MODES},transactions={})
        with patch.object(pricing,'build',return_value=prices),patch.object(fit,'screen',return_value={}),\
                patch.object(fit,'require_fit'),patch.object(cal,'pack',return_value={'status':'STOP'}),\
                patch.object(h,'exclusive_json') as write:
            with self.assertRaises(Exception):h.full_admission({},Mock(),shared,fresh=False)
            write.assert_not_called()


if __name__=='__main__':unittest.main()
