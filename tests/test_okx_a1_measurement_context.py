"""Tiny explicit-context contracts, no launch/runtime/native reads."""
import inspect
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_combined_packet as new,a1_digest_packet as old
from tools.okx_overnight import a1_digest_control as control
from tools.okx_overnight.a1_combined_control import api_ready
from tools.okx_overnight.a1_benchmark import benchmark,PrivateA1Harness


class MeasurementContextTests(unittest.TestCase):
    def test_explicit_context_never_mutates_default_packet(self):
        self.assertIs(control._context(None),old);self.assertIs(control._context(new),new)
        self.assertIs(control.p,old);self.assertTrue(api_ready())
        self.assertFalse(hasattr(old,'RESOURCE_PROFILE'))

    def test_source_forwarding_does_not_rebind_global_packet(self):
        with patch.object(control.shared,'source',return_value=('bytes',{})) as source:
            self.assertEqual(control.source(context=new),('bytes',{}))
            source.assert_called_once_with(context=new)
        self.assertIs(control.p,old)

    def test_command_profiles_default_and_new_stay_separate(self):
        for context,cpus,memory in [(None,'1',str(2*old.GIB)),(new,'2',str(4*old.GIB))]:
            with self.subTest(context=context),patch.object(control,'bindings',return_value=[]), \
                    patch.object(control.shared,'bootstrap',return_value=['-c','fixture']):
                args=control.argv({'source_zip_sha256':'1'*64},'2'*64,context=context)
                for flag,value in [('--cpus',cpus),('--memory',memory),('--memory-swap',memory),
                        ('--network','none'),('--restart','no'),('--pull','never')]:
                    self.assertEqual(args[args.index(flag)+1],value)
                self.assertIn('--read-only',args)
        self.assertIs(control.p,old)

    def test_metadata_hook_is_explicit_not_original_runtime_fallback(self):
        called=[];context=SimpleNamespace(pinned_metadata=lambda:(called.append('new') or [],{'fixed':True}))
        self.assertEqual(control.pinned_metadata(context=context),([] ,{'fixed':True}))
        self.assertEqual(called,['new'])

    def test_extra_quiescence_runs_after_actual_primary_terminal(self):
        context=SimpleNamespace(V06_ID=old.V06_ID,V06_UNIT=old.V06_UNIT,extra_quiescence=lambda:{'m2':'terminal'})
        actual=dict(Id=old.V06_ID,RestartCount=0,State=dict(Status='exited',Running=False,
            Pid=0,ExitCode=0,OOMKilled=False))
        with patch.object(control.shared,'inspect_bounded',return_value=actual), \
                patch.object(control.subprocess,'check_output',return_value=b'MainPID=0\nActiveState=inactive\n'):
            self.assertEqual(control.quiescent(context=context)['extra'],{'m2':'terminal'})
        actual['State']['Running']=True
        with patch.object(control.shared,'inspect_bounded',return_value=actual):
            with self.assertRaises(QualificationError):control.quiescent(context=context)

    def test_benchmark_default_authority_is_unchanged_and_factory_is_explicit(self):
        self.assertIs(inspect.signature(benchmark).parameters['reader_factory'].default,PrivateA1Harness)
        self.assertIn('context',inspect.signature(control.inside).parameters)
