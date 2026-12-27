"""Generated profile/identity fixtures; no systemd or cgroup is modified."""
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4_host_profile as h,n02_tests


class HostProfileTests(unittest.TestCase):
    def setUp(self):
        self.pid,self.start=1234,'5678'
        self.unit='primus-build-1234-5678.scope'
        self.relative=h.PREFIX+self.unit
        self.identity=(self.pid,self.start,self.relative,self.unit)

    def test_only_current_pid_exact_scope_is_addressable(self):
        self.assertEqual(h.scope_name(self.pid,self.start,self.relative),self.unit)
        for relative in (h.PREFIX+'other.scope',h.PREFIX+'primus-build-99-5678.scope',
                h.PREFIX+'primus-build-1234-99.scope',self.relative+'/child',
                h.PREFIX+'../'+self.unit,'/other/'+self.unit):
            with self.subTest(relative=relative),self.assertRaises(ValueError):
                h.scope_name(self.pid,self.start,relative)

    def test_pid_start_must_be_canonical_ascii_process_identity(self):
        for pid,start in ((True,'5678'),(1,'5678'),(1234,'0'),(1234,'-1'),
                (1234,'５６７８'),(1234,'5;echo'),(1234,5678)):
            with self.subTest(pid=pid,start=start),self.assertRaises(ValueError):
                h.scope_name(pid,start,self.relative)

    def test_normal_slot_refusal_never_mutates_a_scope(self):
        with patch.object(n02_tests,'normal_slot',side_effect=ValueError('slot')),\
                patch.object(h,'identity') as identity,patch.object(h.subprocess,'run') as run:
            with self.assertRaises(ValueError):h.enforce()
        identity.assert_not_called();run.assert_not_called()

    def test_normal_launcher_scope_is_narrowed_not_global_or_outer_service(self):
        with patch.object(n02_tests,'normal_slot',return_value={'normal':True}) as slot,\
                patch.object(h,'identity',return_value=self.identity),\
                patch.object(h,'observed',side_effect=[{'memory.max':'max'},dict(h.LIMITS)]),\
                patch.object(h.subprocess,'run') as run:
            result=h.enforce()
        self.assertEqual(run.call_args.args[0],['sudo','-n','systemctl','set-property',
            '--runtime',self.unit,'CPUQuota=100%','MemoryMax=2147483648',
            'MemorySwapMax=0','TasksMax=128'])
        self.assertEqual(run.call_args.kwargs,{'check':True,'timeout':15})
        self.assertEqual(result['actual_limits'],h.LIMITS)
        self.assertFalse(result['global_launcher_changed']);self.assertEqual(slot.call_count,2)

    def test_already_exact_profile_does_not_reset_any_property(self):
        with patch.object(n02_tests,'normal_slot',return_value={}),\
                patch.object(h,'identity',return_value=self.identity),\
                patch.object(h,'observed',return_value=dict(h.LIMITS)),\
                patch.object(h.subprocess,'run') as run:
            self.assertEqual(h.enforce()['cgroup'],self.relative)
        run.assert_not_called()

    def test_requested_properties_never_substitute_for_wrong_kernel_limits(self):
        for key in h.LIMITS:
            wrong=dict(h.LIMITS);wrong[key]='wrong'
            with self.subTest(key=key),patch.object(n02_tests,'normal_slot',return_value={}),\
                    patch.object(h,'identity',return_value=self.identity),\
                    patch.object(h,'observed',return_value=wrong),\
                    patch.object(h.subprocess,'run'),self.assertRaises(ValueError):h.enforce()

    def test_scope_move_during_enforcement_fails_closed(self):
        other=(self.pid,self.start,self.relative+'/other','other')
        with patch.object(n02_tests,'normal_slot',return_value={}),\
                patch.object(h,'identity',side_effect=[self.identity,other]),\
                patch.object(h,'observed',return_value=dict(h.LIMITS)),\
                self.assertRaises(ValueError):h.enforce()

    def test_systemctl_failure_is_not_swallowed(self):
        with patch.object(n02_tests,'normal_slot',return_value={}),\
                patch.object(h,'identity',return_value=self.identity),\
                patch.object(h,'observed',return_value={}),\
                patch.object(h.subprocess,'run',side_effect=RuntimeError('denied')),\
                self.assertRaises(RuntimeError):h.enforce()


if __name__=='__main__':unittest.main()
