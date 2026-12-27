"""Explicit routing and retained failure contracts; no Docker execution."""
import inspect
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4cache_authority as a, f4cache_control as control
from tools.okx_overnight import f4r_context as c, f4rewindow_control as common


class CacheControlTests(unittest.TestCase):
    def test_fresh_numbers_and_names_leave_utc_predecessor_unchanged(self):
        from tools.okx_overnight import f4_m5_precreate as create, f4full_measure as measure
        with patch.dict(os.environ, {c.KEY: c.CACHE_NAME}), patch.object(common, 'a', a):
            self.assertEqual(common.command('freeze_a'), ('f4_production18_native', 'freeze', '122', '2'))
            self.assertEqual(common.command('native_b'), ('f4_production18_native', 'run', '123', '1'))
            self.assertEqual(create.candidate_name(), 'primus-hmd-okx-f4-utc-cache25-precreate')
            self.assertIn(a.ROOT_NAME, measure.container_name('finite'))
            self.assertEqual(measure.measurement_limits('finite', context_name=c.CACHE_NAME)['wall'], 870)
        with patch.dict(os.environ, {c.KEY: c.UTC_NAME}), patch.object(common, 'a', a.parent):
            self.assertEqual(common.command('native_a'), ('f4_production18_native', 'run', '120', '2'))

    def test_separate_offline_hold_no_new_renewal_or_global_reset(self):
        actions = a.plan()['actions']
        for name in common.ORDER:
            self.assertIn(name, actions)
        self.assertEqual(actions['native_a']['cpu_millis'], 315000)
        self.assertEqual(actions['finite']['cpu_millis'], 630000)
        self.assertEqual(actions['renewal'], a.parent.plan()['actions']['renewal'])
        self.assertEqual(a.plan()['offline_corrective_upper']['cpu_millis'], 3160000)

    def test_retained_failure_includes_terminal_and_exact_authority(self):
        self.assertEqual(control.RETAINED['authority.json'],
                         '04f272c9f87ea7b7fe2d9bc331c0d97cf59403d82aab8d70d61a120aa9a7925e')
        self.assertIn('full-density-clock-corrected/finite/terminal.json', control.RETAINED)
        self.assertIn('action-finite-result.json', control.RETAINED)

    def test_immediate_failure_root_does_not_shadow_native102_ancestry(self):
        self.assertEqual(a.OLD_ROOT_NAME, a.parent.OLD_ROOT_NAME)
        self.assertEqual(a.RETAINED_ROOT_NAME, a.parent.ROOT_NAME)
        self.assertNotEqual(a.OLD_ROOT_NAME, a.RETAINED_ROOT_NAME)
        source = inspect.getsource(control.retained)
        self.assertIn('c.CONTROL/a.RETAINED_ROOT_NAME', source)
        self.assertNotIn('c.CONTROL/a.OLD_ROOT_NAME', source)

    def test_commissioning_keeps_real_canary_before_idle_waiter(self):
        source = inspect.getsource(control.commissioning)
        self.assertLess(source.index('renew_admit_canary()'), source.index("'waiter-launch-intent.json'"))
        self.assertIn('hashlib.sha256(b).hexdigest()', source)
        self.assertIn('no_idle_build_slot=True', source)
        self.assertIn("'--property=MemorySwapMax=0'", source)
        self.assertIn('c.CACHE_NAME', source)

    def test_policy_pricing_and_finite_component_are_explicit(self):
        from tools.okx_overnight import f4full_pricing
        self.assertIn(a, f4full_pricing.recovery_policies())
        self.assertEqual(a.FINITE_COMPONENT, a.parent.FINITE_COMPONENT)
        self.assertEqual(a.PROPOSAL, '052aa9d852c9d93e57ca22a66c06eabf82ff795018b3d70dc3d30e0165b8689b')

    def test_actual_fresh_import_routes_the_entire_candidate_without_runtime_io(self):
        code = '''
import json
from tools.okx_overnight import f4r_context as c, f4_production18_native as n
from tools.okx_overnight import f4fit_renewal as r, f4now_waiter as w
from tools.okx_overnight import f4single_control as s, f4rewindow_control as k
print(json.dumps(dict(pair=c.context()['native_pair'],doc=n.DOC,
    folder=n.folder_for(122,2).name,renewal=r.CONFIG,waiter=w.UNIT,
    single=s.a.__name__,common=k.a.__name__,tests=n.NEW,roots=n.SOURCE_ROOTS)))
'''
        raw = subprocess.check_output([sys.executable, '-B', '-c', code],
            env=dict(os.environ, **{c.KEY: c.CACHE_NAME}), timeout=20)
        value = json.loads(raw)
        self.assertEqual(value['pair'], ['native-122-2g', 'native-123-1g'])
        self.assertEqual(value['folder'], 'native-122-2g')
        self.assertEqual(value['doc'], a.EXECUTION_DOC)
        self.assertEqual(value['renewal'], 'configs/okx_f4_utc_cache_renewal_20261125.json')
        self.assertEqual(value['waiter'], 'primus-hmd-okx-f4-utc-cache-waiter-20261125.service')
        self.assertEqual(value['single'], a.__name__)
        self.assertEqual(value['common'], a.__name__)
        for test in ('tests.test_okx_f4utc_authority','tests.test_okx_f4cache_authority',
                     'tests.test_okx_f4cache_control','tests.test_okx_f4_utc_cache_requalification_plan'):
            self.assertIn(test, value['tests'])
        self.assertIn(control.MODULE, value['roots'])


if __name__ == '__main__': unittest.main()
