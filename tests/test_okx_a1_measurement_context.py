"""Tiny explicit-context contracts, no launch/runtime/native reads."""
import inspect
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_combined_packet as new,a1_digest_packet as old
from tools.okx_overnight import a1_digest_control as control
from tools.okx_overnight import a1_combined_control as combined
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

    def test_combined_helpers_and_entrypoints_accept_context_without_global_rebinding(self):
        self.assertIs(combined._context(None),new)
        alternate=SimpleNamespace(marker='generated-context-only')
        self.assertIs(combined._context(alternate),alternate)
        for name in ('m2_unit_terminal','metadata_inputs','verify_m2_inputs',
                     'register','run','inside'):
            self.assertIn('context',inspect.signature(getattr(combined,name)).parameters)
        for context,expected in ((None,new),(alternate,alternate)):
            for name,args in (('register',()),('run',('fixture-pin',)),('inside',('fixture-pin',))):
                with self.subTest(name=name,context=context), \
                        patch.object(combined,'api_ready',return_value=True), \
                        patch.object(control,name,return_value='not-executed') as delegated:
                    self.assertEqual(getattr(combined,name)(*args,context=context),'not-executed')
                    delegated.assert_called_once_with(*args,context=expected)
        self.assertIs(combined.p,new);self.assertIs(control.p,old)

    def test_packet_hooks_forward_their_own_context_explicitly(self):
        self.assertIs(new.BASE_METADATA_CONTEXT,old)
        for hook,helper,args in (('pinned_metadata','metadata_inputs',()),
                ('extra_quiescence','m2_unit_terminal',()),
                ('verify_worker_inputs','verify_m2_inputs',({'fixture':True},))):
            with self.subTest(hook=hook),patch.object(combined,helper,return_value='fixture') as called:
                self.assertEqual(getattr(new,hook)(*args),'fixture')
                called.assert_called_once_with(*args,context=new)

    def test_predecessor_controller_uses_explicit_base_not_current_generation(self):
        base=SimpleNamespace(UNIT='generated-predecessor.service')
        context=SimpleNamespace(BASE_METADATA_CONTEXT=base)
        raw=b'Id=generated-predecessor.service\nMainPID=0\nActiveState=failed\nSubState=failed\n'
        with patch.object(combined.subprocess,'check_output',return_value=raw) as command:
            result=combined.m2_unit_terminal(context=context)
            self.assertEqual(result['Id'],base.UNIT)
            command.assert_called_once_with(['sudo','-n','systemctl','show',base.UNIT,
                '--property=Id,MainPID,ActiveState,SubState'],timeout=20)
        with patch.object(combined.subprocess,'check_output',return_value=raw.replace(b'MainPID=0',b'MainPID=1')):
            with self.assertRaises(QualificationError):combined.m2_unit_terminal(context=context)

    def metadata_fixture(self,root):
        # Generated receipts ONLY. No original runtime/DB/ZIP/controller read.
        from tests.test_okx_a1_combined_packet import CombinedPacketTests
        completion,terminal,launch,actual,items=CombinedPacketTests().fixture()
        zipped=b'GENERATED_NONEXECUTABLE_FIXTURE'
        zip_pin=hashlib.sha256(zipped).hexdigest()
        documents={'control/registration.json':{'fixture':'registration'},
            'control/worker-registration.json':dict(source_zip_sha256=zip_pin,selected=items),
            'out/kernel.json':{},'out/tests.json':dict(passed=True,skipped=0,tests_run=33,
                codec_versions={'pyarrow':'20.0.0','duckdb':'1.5.5'}),
            'out/measurements.json':terminal['measurements'],'out/terminal.json':terminal,
            'launch.json':launch,'actual-terminal.json':actual,'completion.json':completion}
        pins={}
        for name,value in documents.items():
            path=root/name;path.parent.mkdir(parents=True,exist_ok=True)
            raw=json.dumps(value).encode();path.write_bytes(raw)
            pins[name]=hashlib.sha256(raw).hexdigest()
        (root/'source.zip').write_bytes(zipped)
        context=SimpleNamespace(BASE_METADATA_CONTEXT=old,PRIOR=dict(new.PRIOR,
            cpu_seconds=new.PRIOR['cpu_seconds']+new.CAPS['cpu_seconds']),
            M2_ROOT=root,M2_REG=pins['control/registration.json'],M2_ZIP=zip_pin,
            M2_TERMINAL=pins['out/terminal.json'],M2_COMPLETION=pins['completion.json'],
            M2_FILES=new.M2_FILES,stopped_m2=new.stopped_m2)
        return context,items,actual,pins

    def test_metadata_keeps_original_profile_but_uses_current_context_prior_costs(self):
        before=new.PRIOR.copy()
        with tempfile.TemporaryDirectory() as folder:
            context,items,actual,pins=self.metadata_fixture(Path(folder).resolve())
            with patch.object(control,'pinned_metadata',return_value=(items,{'old':True})) as baseline, \
                    patch.object(control.shared,'inspect_bounded',return_value=actual), \
                    patch.object(control,'profile',return_value={}) as profile, \
                    patch.object(combined,'m2_unit_terminal',return_value={'fixture':'terminal'}) as quiescent:
                selected,retained=combined.metadata_inputs(context=context)
                baseline.assert_called_once_with(context=old)
                self.assertIs(profile.call_args.kwargs['context'],old)
                quiescent.assert_called_once_with(context=context)
            self.assertEqual(selected,items)
            self.assertEqual(retained['prior_costs'],context.PRIOR)
            self.assertNotEqual(retained['prior_costs'],before)
            self.assertEqual(retained['m2_receipt_pins'],pins)
            self.assertEqual(retained['m2_qualified']['full_m2_debit'],old.CAPS)
        self.assertEqual(new.PRIOR,before);self.assertIs(combined.p,new)

    def test_worker_receipt_verification_uses_explicit_pins_not_previous_context(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve();context,items,actual,pins=self.metadata_fixture(root)
            reg=dict(selected=items,retained=dict(m2_receipt_pins=pins))
            with patch.object(combined,'Path',return_value=root):
                result=combined.verify_m2_inputs(reg,context=context)
                self.assertFalse(result['m2_accepted'])
                self.assertEqual(result['full_m2_debit'],old.CAPS)
                context.M2_TERMINAL='f'*64
                with self.assertRaises(QualificationError):combined.verify_m2_inputs(reg,context=context)

    def test_registration_requires_its_own_preimport_cpu_envelope(self):
        for prep_cpu in (120,240):
            context=SimpleNamespace(REPO=Path.cwd().resolve(),MIB=old.MIB,
                APPROVAL_ENV='HMD_GENERATED_TEST_NOT_REAL_APPROVAL',PREP_CPU=prep_cpu,
                admission=lambda now:None)
            def limits(kind):
                return (512*old.MIB,512*old.MIB) if kind==control.resource.RLIMIT_AS else (prep_cpu-5,prep_cpu)
            with self.subTest(prep_cpu=prep_cpu),patch.object(control.os,'getuid',return_value=1000), \
                    patch.object(control.os,'sched_getaffinity',return_value={0}), \
                    patch.object(control.resource,'getrlimit',side_effect=limits), \
                    patch.dict(control.os.environ,{context.APPROVAL_ENV:'approved'}), \
                    patch.object(control,'packet',side_effect=RuntimeError('GENERATED_SOURCE_STOP_BEFORE_IO')) as packet:
                with self.assertRaisesRegex(RuntimeError,'SOURCE_STOP_BEFORE_IO'):
                    control.register(context=context)
                packet.assert_called_once_with(context=context)
                packet.reset_mock()
                with patch.dict(control.os.environ,{context.APPROVAL_ENV:'not-approved'}):
                    with self.assertRaisesRegex(QualificationError,'ORDERED_GOAL_ACTIVATION'):
                        control.register(context=context)
                packet.assert_not_called()
                if prep_cpu==120:
                    packet.reset_mock()
                    with patch.object(control.resource,'getrlimit',side_effect=lambda kind:
                            (512*old.MIB,512*old.MIB) if kind==control.resource.RLIMIT_AS else (235,240)):
                        with self.assertRaisesRegex(QualificationError,'PREIMPORT_PREPARATION_LIMITS'):
                            control.register(context=context)
                    packet.assert_not_called()
