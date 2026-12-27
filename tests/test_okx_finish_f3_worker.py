"""Generated worker fences, not actual native/kernel/user commissioning."""
import copy
import hashlib
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f3_worker as p,f_finish_f3_protocol as protocol
from tests.test_okx_finish_f3_protocol import registration


class WorkerTests(unittest.TestCase):
    def kernel(self):
        return dict(uid=1000,euid=1000,source_zip_sha256='c'*64,root_readonly=True,
            no_new_privileges='1',capabilities_effective='0'*16,capabilities_permitted='0'*16,
            capabilities_bounding='0'*16,interfaces=['lo'],
            cgroup={'cpu.max':'100000 100000','memory.max':str(2*p.GIB),
                'memory.swap.max':'0','pids.max':'128','oom_kill':0},
            namespaces={'net':'net:[10]','pid':'pid:[20]','ipc':'ipc:[30]'})

    def test_content_kernel_check_never_invents_host_or_two_user_attestation(self):
        value=self.kernel();self.assertIs(p.security(value,registration()),value)
        self.assertNotIn('actual_collection_attested',value)

    def test_wrong_uid_writable_root_capability_network_or_same_namespace_refuses(self):
        for changed in (dict(uid=0),dict(root_readonly=False),dict(no_new_privileges='0'),
                dict(capabilities_bounding='f'*16),dict(interfaces=['lo','eth0']),
                dict(namespaces={'net':'net:[1]','pid':'pid:[20]','ipc':'ipc:[30]'})):
            k=self.kernel();k.update(changed)
            with self.subTest(changed=changed),self.assertRaises(ValueError):p.security(k,registration())

    def test_oom_swap_extra_cpu_or_missing_kernel_limit_refuses(self):
        for key,value in (('oom_kill',1),('memory.swap.max','max'),('cpu.max','200000 100000'),
                ('pids.max','max')):
            k=copy.deepcopy(self.kernel());k['cgroup'][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):p.security(k,registration())

    def costs(self,**change):
        reg=registration();args=dict(now=reg['phase_started_epoch']+1,cpu=10,rchar=1024,
            logical=32*p.GIB,child_reads=2*p.MIB,allocation={'temp_bytes':0,'output_bytes':p.MIB})
        args.update(change);return p.costs(reg,**args)

    def test_cpu_uses_entire_cgroup_and_all_reads_are_added_without_refund(self):
        result=self.costs()
        self.assertEqual(result['read_decode_charged_bytes'],34*p.GIB+2*p.MIB+1024)
        self.assertEqual(result['cpu_seconds'],10)

    def test_time_cpu_read_decode_and_disk_cap_each_stop_forward_work(self):
        for change in (dict(now=registration()['worker_deadline_epoch']),dict(cpu=17000),
                dict(rchar=224*p.GIB),dict(logical=224*p.GIB),dict(child_reads=224*p.GIB),
                dict(allocation={'temp_bytes':p.GIB,'output_bytes':0}),
                dict(allocation={'temp_bytes':0,'output_bytes':p.GIB})):
            with self.subTest(change=change),self.assertRaises(ValueError):self.costs(**change)

    def test_unknown_missing_boolean_or_nonfinite_counters_are_not_zero(self):
        for change in (dict(cpu=float('nan')),dict(child_reads=True),dict(allocation={}),
                dict(allocation={'temp_bytes':False,'output_bytes':0})):
            with self.subTest(change=change),self.assertRaises(ValueError):self.costs(**change)

    def modules(self,wheel):
        return {name:types.SimpleNamespace(__file__=str(wheel)+'/'+name.replace('.','/')+'.py')
            for name in ('data_loader','storage_manifest','loaders.okx_options','loaders.okx_selection',
                'loaders.okx_history','loaders.okx_derivative_books','loaders.okx_replay')}

    def test_all_dynamic_reader_paths_must_come_from_same_new_wheel(self):
        wheel=Path('/output/build/wheel/new.whl');modules=self.modules(wheel)
        versions={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
        report=p.reader_environment(registration(),wheel,modules=modules,versions=versions)
        self.assertFalse(report['consumer_released']);self.assertFalse(report['actual_two_user_gate'])
        modules['loaders.okx_selection'].__file__='/tmp/source/loaders/okx_selection.py'
        with self.assertRaisesRegex(ValueError,'ALL_IMPORTED_READERS'):p.reader_environment(
            registration(),wheel,modules=modules,versions=versions)

    def test_old_preimported_reader_stops_before_wheel_io_or_native_import(self):
        with patch.dict(p.sys.modules,{'loaders':types.ModuleType('loaders')}),patch.object(p,'pinned') as read:
            with self.assertRaisesRegex(ValueError,'FRESH_PROCESS'):p.bind_reader(
                registration(),Path('/output/new.whl'),'a'*64)
        read.assert_not_called()

    def test_native_descriptor_uses_fresh_exec_and_never_source_fallback(self):
        argv=p.native_argv('a'*64,Path('/output/build/wheel/new.whl'),'b'*64)
        self.assertEqual(argv[:4],[p.sys.executable,'-I','-B','-c'])
        compile(argv[-1],'<generated native exec>','exec')
        for pin,path in (('latest','/output/new.whl'),('a'*64,'/home/bobby/old.whl')):
            with self.subTest(path=path),self.assertRaises(ValueError):p.native_argv(pin,Path(path),'b'*64)

    def test_frozen_empty_package_member_is_allowed_only_explicitly(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'__init__.py';path.touch()
            pin=hashlib.sha256(b'').hexdigest()
            self.assertEqual(p.pinned(path,pin,allow_empty=True),b'')
            with self.assertRaises(ValueError):p.pinned(path,pin)

    def test_readonly_linux_advisory_lock_needs_no_writable_lease_bind(self):
        import fcntl
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'fixture.lock';path.touch()
            with path.open('r') as first,path.open('r') as second:
                fcntl.flock(first,fcntl.LOCK_EX|fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):fcntl.flock(second,fcntl.LOCK_EX|fcntl.LOCK_NB)

    def test_original_native_failure_is_retained_not_masked_or_retried(self):
        import json
        with tempfile.TemporaryDirectory() as directory,patch.object(p,'OUT',Path(directory)):
            calls=[]
            def fail(pin):calls.append(pin);raise ModuleNotFoundError('generated fixture only')
            with self.assertRaises(ModuleNotFoundError):p.failure_guard('native','a'*64,fail)
            report=json.loads((Path(directory)/'native-failure.json').read_bytes())
            self.assertEqual(calls,['a'*64]);self.assertEqual(report['error_type'],'ModuleNotFoundError')
            self.assertEqual(report['registration_sha256'],'a'*64);self.assertFalse(report['consumer_released'])

    def test_existing_failure_evidence_is_never_overwritten_by_another_fault(self):
        with tempfile.TemporaryDirectory() as directory,patch.object(p,'OUT',Path(directory)):
            path=Path(directory)/'supervisor-failure.json';path.write_bytes(b'original retained evidence')
            def fail(pin):raise NameError('generated second fault')
            with self.assertRaisesRegex(NameError,'second fault'):p.failure_guard('supervisor','a'*64,fail)
            self.assertEqual(path.read_bytes(),b'original retained evidence')
            with patch.object(p,'OUT',Path(directory)/'missing'):
                with self.assertRaisesRegex(NameError,'second fault'):p.failure_guard('supervisor','a'*64,fail)


if __name__=='__main__':unittest.main()
