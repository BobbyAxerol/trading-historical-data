"""Controller dispatch/forecast fixtures, never actual qualification."""
import os
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4r_context as c,f4utc_authority as a,f_finish_budget as f

class UTCControlTests(unittest.TestCase):
    def test_fresh_native_pair_exact_and_legacy_unchanged(self):
        from tools.okx_overnight import f4rewindow_control as control
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}),patch.object(control,'a',a):
            self.assertEqual(control.command('freeze_a'),('f4_production18_native','freeze','120','2'))
            self.assertEqual(control.command('native_b'),('f4_production18_native','run','121','1'))
        with patch.dict(os.environ,{c.KEY:c.REPLACEMENT_NAME}),patch.object(control,'a',a.parent):
            self.assertEqual(control.command('native_a'),('f4_production18_native','run','118','2'))
    def test_new_context_has_unique_matching_and_create_names(self):
        from tools.okx_overnight import f4full_measure as measure,f4_m5_precreate as create
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}):
            self.assertIn(a.ROOT_NAME,measure.container_name('finite'))
            self.assertEqual(create.candidate_name(),'primus-hmd-okx-f4-utc25-precreate')
            for mode in ('finite','ongoing'):
                limits=measure.measurement_limits(mode,context_name=c.UTC_NAME)
                self.assertEqual(limits['wall'],870 if mode=='finite' else 1170)
    def test_new_policy_only_changes_approved_component(self):
        from tools.okx_overnight import f4full_pricing as price
        self.assertIn(a,price.recovery_policies())
        self.assertEqual(a.FINITE_COMPONENT['output_bytes'],9*1024**3//2)
        self.assertEqual(a.parent.NEW['cpu_millis'],39500000)
    def test_whole_preparation_remaining_is_not_a_renewable_deadline(self):
        self.assertEqual(a.remaining(0),7610)
        self.assertEqual(a.remaining(0,native=1),6950)
        self.assertEqual(a.DEADLINE,1795935908)
        self.assertNotEqual(a.PREP_END,a.parent.PREP_END)
    def test_source_names_and_card_are_exact_and_committed_later(self):
        from tools.okx_overnight import f4utc_control as control
        self.assertEqual(control.MODULE,'tools/okx_overnight/f4utc_control.py')
        self.assertEqual(set(control.RETAINED),{'authority.json','STOP.json',
            'action-whole_fit_prepare-result.json','renewal/completion.json'})
        self.assertEqual(a.PROPOSAL,'a63caa8f1f5002c73e24e185ef5ceae4f86a117b872b823487627d0d09599a0b')
    def test_commissioning_can_only_launch_waiter_after_real_canary(self):
        import inspect
        from tools.okx_overnight import f4utc_control as control
        source=inspect.getsource(control.commissioning)
        self.assertLess(source.index('renew_admit_canary()'),source.index("'waiter-launch-intent.json'"))
        self.assertIn('hashlib.sha256(b).hexdigest()',source)
        self.assertIn("'--property=CPUQuota=25%'",source)
        self.assertIn("'--property=MemorySwapMax=0'",source)
        self.assertIn('no_idle_build_slot=True',source)

if __name__=='__main__':unittest.main()
