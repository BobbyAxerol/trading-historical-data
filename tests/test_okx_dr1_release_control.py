"""Tiny P1 source fixtures, NOT actual package/user/publication acceptance."""
import ast
import copy
from contextlib import redirect_stdout
import hashlib
import io
import json
import math
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tools.okx_overnight import dr1_release_contract as c
from tools.okx_overnight import dr1_release_control as control
from tools.okx_overnight import dr1_release_package as package
from tools.okx_overnight import n03_contract, n03_probe, n03_worker
from tests import test_okx_overnight_n03_probe as probe_fixture
from tests import test_okx_overnight_n03_worker as worker_fixture

NOW = 1794658400


class DR1ReleaseControlTests(unittest.TestCase):
    def holders(self, running=()):
        return [dict(Id=cid, State=dict(Running=cid in running,
            Status='running' if cid in running else 'exited', Pid=1 if cid in running else 0))
            for cid in (package.handoff.CONTAINER_ID, package.handoff.V06_CONTAINER_ID)]

    def ready(self):
        return dict(status='DR1_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION',
            consumer_released=False, manifest_changed=False, source_rows=145113167,
            prior_budgets_reset=False,
            receipt_sha256={name: 'a'*64 for name in package.handoff.REQUIRED})

    def phase(self):
        return c.activate(self.ready(), self.holders(), now=NOW, manifest_sha256='b'*64)

    def registration(self):
        return dict(activation=self.phase(), phase_cpu_start_seconds=10,
            registered_epoch=NOW+1, physical_run=str(c.physical(c.RUN)))

    def costs(self, **changes):
        values=dict(now=NOW+2, phase_cpu=20, controller_cpu=1,
            rchar=1024, logical=2048, output=4096, temp=0)
        values.update(changes)
        return c.controller_resources(self.registration(), **values)

    def params(self):
        return probe_fixture.N03ProbeTests().config(deadline_epoch=NOW+5400)

    def test_activation_requires_both_exact_pin_holders_terminal(self):
        for cid in (package.handoff.CONTAINER_ID, package.handoff.V06_CONTAINER_ID):
            with self.subTest(cid=cid), self.assertRaisesRegex(QualificationError, 'BOTH_PIN_HOLDERS'):
                c.activate(self.ready(), self.holders((cid,)), now=NOW, manifest_sha256='b'*64)
        with self.assertRaises(QualificationError):
            c.activate(self.ready(), self.holders()[:1], now=NOW, manifest_sha256='b'*64)

    def test_no_fake_partial_or_old_n02_acceptance_and_no_cost_reset(self):
        for changes in (dict(status='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS'),
            dict(source_rows=144853961), dict(consumer_released=True), dict(manifest_changed=True),
            dict(prior_budgets_reset=True), dict(receipt_sha256={})):
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                c.activate(dict(self.ready(), **changes), self.holders(), now=NOW, manifest_sha256='b'*64)
        phase=self.phase()
        self.assertEqual(phase['old_read_terminal_tail'], 'UNKNOWN_NOT_REFUNDED')
        self.assertEqual(phase['predecessor_packet'], package.handoff.dr1.PACKET)
        self.assertFalse(phase['prior_budgets_reset'])

    def test_one_new_finite_clock_does_not_renew_old_n03_or_dr1(self):
        phase=self.phase(); c.validate_activation(phase, now=NOW+1)
        self.assertEqual(phase['deadline_epoch'], NOW+5400)
        self.assertEqual(phase['caps']['package_starts'], 1)
        self.assertEqual(phase['caps']['native_user_starts'], 4)
        self.assertLess(n03_probe.DEADLINE, NOW)
        for changes in (dict(deadline_epoch=NOW+5401), dict(caps={}),
            dict(activated_epoch=True), dict(manifest_sha256='latest'),
            dict(predecessor_receipt_sha256={}), dict(old_read_terminal_tail='0')):
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                c.validate_activation(dict(phase, **changes), now=NOW+1)
        with self.assertRaises(QualificationError):
            c.validate_activation(phase, now=phase['deadline_epoch']-60)

    def test_activation_rejects_nonfinite_or_expired_new_clock(self):
        for now in (math.nan, math.inf, True, -1, n03_probe.P1_DEADLINE-900):
            with self.subTest(now=now), self.assertRaises(QualificationError):
                c.activate(self.ready(), self.holders(), now=now, manifest_sha256='b'*64)

    def test_source_and_whole_manifest_are_exact_separate_registered_pins(self):
        args=dict(bundle_sha256='a'*64,members=152,readers=25,manifest_sha256='b'*64)
        value=dict(schema='hmd-okx-dr1-p1-source-registration-v1',packet=c.PACKET,
            source_zip_sha256='a'*64,source_members=152,reader_modules=25,
            read_manifest_sha256='b'*64,caps=copy.deepcopy(c.CAPS))
        self.assertEqual(c.source_packet(value,**args),value)
        for key,changed in (('source_zip_sha256','c'*64),('read_manifest_sha256','c'*64),
            ('reader_modules',24),('source_members',151),('caps',{})):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                c.source_packet(dict(value,**{key:changed}),**args)

    def test_slice_name_expands_to_exact_declared_systemd_hierarchy(self):
        # A dash in a slice name adds a parent, not an arbitrary flat label.
        stem=c.SLICE.removesuffix('.slice').split('-')
        actual='/'+'/'.join('-'.join(stem[:i])+'.slice' for i in range(1,len(stem)+1))
        self.assertEqual(actual, n03_probe.P1_CGROUP)
        self.assertEqual(str(Path(actual).parent), '/primus.slice/primus-build.slice')
        commands=n03_contract.slice_commands(execution_profile=c.PROFILE)
        self.assertIn(c.SLICE, commands[0]); self.assertIn('CPUQuota=100%', commands[0])
        self.assertNotIn('primus-build.slice', commands[0])

    def test_physical_mapping_is_pinned_and_never_uses_bind_resolve(self):
        self.assertEqual(c.physical(c.RUN), c.PHYSICAL/c.RUN.relative_to(c.old.RUNTIME))
        for path in ('/', '/home/bobby/portal', 'state/relative',
            str(c.old.RUNTIME)+'2/state', str(c.old.RUNTIME)+'/../portal'):
            with self.subTest(path=path), self.assertRaises(QualificationError): c.physical(path)

    def test_self_and_children_cpu_are_not_assumed_zero(self):
        class Usage:
            ru_utime=2
            ru_stime=3
        with patch.object(control.resource, 'getrusage', return_value=Usage()) as call:
            self.assertEqual(control.process_cpu(), 10)
            self.assertEqual(call.call_count, 2)

    def test_controller_keeps_nonrefundable_worker_and_all_native_read_reservations(self):
        observed=self.costs()
        self.assertEqual(observed['read_bytes_charged'],
            c.PREP_READ+c.WORKER_READ+4*c.NATIVE_READ+1024+2048)
        self.assertEqual(observed['cpu_seconds_charged'], c.PREP_CPU+c.CONTROLLER_CPU+10)
        self.assertEqual(observed['output_bytes'], c.PREP_OUTPUT+4096)
        self.assertIn('NONREFUNDABLE', observed['read_basis'])

    def test_bad_controller_costs_fail_closed_including_phase_counter_reset(self):
        for key in ('now','phase_cpu','controller_cpu','rchar','logical','output','temp'):
            for value in (math.nan, math.inf, -1, True):
                with self.subTest(key=key,value=value), self.assertRaises(QualificationError):
                    self.costs(**{key:value})
        for changes in (dict(phase_cpu=9), dict(controller_cpu=360), dict(phase_cpu=4000),
            dict(rchar=53*c.GIB), dict(logical=192*c.GIB), dict(temp=2*c.GIB+1),
            dict(output=512*c.MIB)):
            with self.subTest(changes=changes), self.assertRaises(QualificationError): self.costs(**changes)
        reg=self.registration(); reg['phase_cpu_start_seconds']=True
        with self.assertRaises(QualificationError):
            c.controller_resources(reg, now=NOW+2, phase_cpu=20, controller_cpu=1,
                rchar=0,logical=0,output=0,temp=0)

    def test_child_costs_charge_logical_plus_self_and_obey_all_caps(self):
        values=dict(now=NOW+2,phase_cpu=20,rchar=1024,logical=2048,output=0,temp=0)
        self.assertEqual(c.child_resources(self.registration(),**values)['read_bytes_charged'],3072)
        for changes in (dict(phase_cpu=9),dict(rchar=64*c.GIB),dict(temp=2*c.GIB+1),
            dict(output=512*c.MIB),dict(logical=True),dict(phase_cpu=4000)):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                c.child_resources(self.registration(),**dict(values,**changes))

    def test_private_package_argv_is_one_offline_bobby_unit_same_physical_mount(self):
        reg=self.registration(); source=c.physical(c.RUN)/'source';args=c.package_argv(reg,source)
        for token in ('--uid=1000','--gid=1000','--property=Slice='+c.SLICE,
            '--property=CPUQuota=100%','--property=MemoryMax=2G','--property=MemorySwapMax=0',
            '--property=TasksMax=128','--property=RuntimeMaxSec=3600','--property=Restart=no',
            '--property=PrivateNetwork=yes','--property=ProtectSystem=strict',
            '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
            '--property=ReadWritePaths='+str(c.physical(c.RUN.parents[1]))):
            self.assertIn(token,args)
        self.assertNotIn('docker',args);self.assertNotIn('pip',args);self.assertNotIn('--uid=0',args)
        self.assertIn('/home/bobby/pool_alpha/.venv/bin/python',args)
        ast.parse(args[args.index('-c')+1])
        with self.assertRaises(QualificationError):c.package_argv(reg, c.old.REPO)

    def test_new_probe_profile_is_explicit_and_cannot_renew_expired_default(self):
        params=self.params()
        with self.assertRaises(ValueError):n03_probe.config(params,now=NOW)
        n03_probe.config(params,now=NOW,execution_profile=c.PROFILE)
        for name in ('P1','N03-renewed','latest'):
            with self.assertRaises(ValueError):n03_probe.execution_settings(name)

    def test_inline_probe_uses_frozen_bytes_not_private_state_or_old_main(self):
        body=Path(n03_probe.__file__).read_bytes(); pin=hashlib.sha256(body).hexdigest()
        with patch.object(n03_probe.time,'time',return_value=NOW):
            args=n03_probe.command(self.params(),body,source_sha256=pin,execution_profile=c.PROFILE)
        self.assertEqual(args[:5],['sudo','-n','-u','thanhvuong','--'])
        code=args[args.index('-c')+1];ast.parse(code)
        self.assertIn("namespace['main'](execution_profile='DR1-P1')",code)
        self.assertIn("'_primus_frozen_user_probe'",code)
        outer_calls=[ast.unparse(node.func) for node in ast.walk(ast.parse(code)) if isinstance(node,ast.Call)]
        self.assertNotIn('sys.path.insert',outer_calls)
        self.assertNotIn('pip install',code)
        with patch.object(n03_probe.time,'time',return_value=NOW),self.assertRaises(ValueError):
            n03_probe.command(self.params(),body,source_sha256='0'*64,execution_profile=c.PROFILE)

    def test_p1_native_unit_uses_same_aggregate_not_other_or_old_attempt(self):
        params=self.params();body=b'# frozen synthetic only\n'
        kwargs=dict(source_sha256=hashlib.sha256(body).hexdigest(),attempt='p1',gid=1001,
            groups=[996,1001],wall_seconds=120,execution_profile=c.PROFILE)
        with patch.object(n03_probe.time,'time',return_value=NOW):
            args=n03_contract.native_probe_argv(params,body,**kwargs)
            for attempt in ('a1','a2','p2'):
                with self.assertRaises(QualificationError):
                    n03_contract.native_probe_argv(params,body,**dict(kwargs,attempt=attempt))
        self.assertIn('--unit='+c.NAME+'endpoint-thanhvuong',args)
        self.assertIn('--property=Slice='+c.SLICE,args)
        self.assertIn('--property=ReadOnlyPaths=/home/thanhvuong/pool_alpha',args)
        self.assertIn('--property=ReadWritePaths='+str(c.old.RUNTIME/'storage'),args)

    def test_security_observations_must_match_new_actual_unit_not_success_label(self):
        values=probe_fixture.N03ProbeTests().security()
        values['relative']=n03_probe.P1_CGROUP+'/'+c.NAME+'endpoint-thanhvuong.service'
        result=n03_probe.security(self.params(),**values,execution_profile=c.PROFILE)
        self.assertEqual(result['phase_cgroup'],n03_probe.P1_CGROUP)
        with self.assertRaises(ValueError):n03_probe.security(self.params(),**values)
        for key,value in (('relative',values['relative'].replace('thanhvuong','bobby')),
            ('interfaces',{'lo','eth0'}),('own',dict(values['own'],**{'memory.swap.max':'1'})),
            ('parent',dict(values['parent'],**{'memory.max':str(16*c.GIB)}))):
            with self.subTest(key=key),self.assertRaises(ValueError):
                n03_probe.security(self.params(),**dict(values,**{key:value}),execution_profile=c.PROFILE)

    def test_p1_receipts_still_need_actual_user_versions_denials_and_eight_queries(self):
        request,receipt=worker_fixture.N03WorkerTests().request_receipt()
        request['unit']=c.NAME+'endpoint-thanhvuong';receipt['unit']=request['unit']
        receipt['request_sha256']=hashlib.sha256(encoded(request)).hexdigest()
        report=receipt['probe'];report['status']=n03_probe.execution_settings(c.PROFILE)['status']
        report['security'].update(unit=request['unit']+'.service',phase_cgroup=n03_probe.P1_CGROUP)
        n03_worker.probe_report(receipt,request,registration_sha256='c'*64,execution_profile=c.PROFILE)
        with self.assertRaises(QualificationError):
            n03_worker.probe_report(receipt,request,registration_sha256='c'*64)
        for key,value in (('native_write_and_private_denials_tested',False),
            ('codec_versions',package.IMAGE_CODECS),('queries',[]),('read_rchar_bytes',None)):
            changed=copy.deepcopy(receipt);changed['probe'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                n03_worker.probe_report(changed,request,registration_sha256='c'*64,execution_profile=c.PROFILE)

    def test_check_with_live_workers_never_opens_predecessor_or_writes(self):
        actuals=self.holders((package.handoff.CONTAINER_ID,))
        stdout=io.StringIO()
        with (patch.object(control,'actual_holders',return_value=(actuals,
            package.handoff.manifest_pin_holders(actuals))),patch.object(control,'predecessor') as previous,
            patch.object(control,'run') as run,patch('sys.argv',['p1','--check']),redirect_stdout(stdout)):
            control.main()
        self.assertFalse(previous.called);self.assertFalse(run.called)
        result=json.loads(stdout.getvalue());self.assertFalse(result['manifest_changed'])
        self.assertFalse(result['worker_started'])
        self.assertEqual(result['publication_status'],'WAIT_BOTH_FROZEN_PIN_HOLDERS')

    def test_bounded_metadata_rejects_links_growth_and_unbounded_files(self):
        with tempfile.TemporaryDirectory(prefix='hmd-p1-fixture-') as directory:
            root=Path(directory);path=root/'receipt.json';path.write_bytes(b'{}')
            self.assertEqual(control.bounded(path),b'{}')
            link=root/'link.json';link.symlink_to(path)
            with self.assertRaises(QualificationError):control.bounded(link)
            with self.assertRaises(QualificationError):control.bounded(path,maximum=1)
            path.write_bytes(b'')
            with self.assertRaises(QualificationError):control.bounded(path)

    def test_code_only_frozen_bundle_contains_new_controller_worker_and_tests(self):
        root=Path(__file__).resolve().parents[1]
        raw,pins=package.source_bundle(root,extra_roots=(
            'tools/okx_overnight/dr1_release_control.py','tools/okx_overnight/dr1_release_worker.py'))
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            names=set(archive.namelist())
        for name in ('tools/okx_overnight/dr1_release_contract.py',
            'tools/okx_overnight/dr1_release_control.py','tools/okx_overnight/dr1_release_worker.py',
            'tests/test_okx_dr1_release_control.py'):
            self.assertIn(name,names)
        self.assertTrue(all(name.endswith('.py') for name in names))
        self.assertEqual(pins['source_zip_sha256'],hashlib.sha256(raw).hexdigest())
        self.assertLess(len(raw),4*c.MIB)


if __name__=='__main__':unittest.main()
