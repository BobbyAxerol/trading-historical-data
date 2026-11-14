"""Finite DR3 publisher source fixtures, NOT actual user/kernel/CAS evidence."""
import ast
import copy
import hashlib
import io
import json
import math
from pathlib import Path
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.history_ingest import encoded
from tools.okx_overnight import dr1_release_control as control
from tools.okx_overnight import dr1_release_contract as legacy
from tools.okx_overnight import dr3_release_contract as c
from tools.okx_overnight import dr3_release_entry as entry
from tools.okx_overnight import dr3_release_package as package
from tools.okx_overnight import n03_contract, n03_probe, n03_worker
from tests import test_okx_overnight_n03_probe as probe_fixture
from tests import test_okx_overnight_n03_worker as worker_fixture

NOW=1794672600  #14Nov2026 16:10UTC; synthetic clock only.


class DR3ReleaseControlTests(unittest.TestCase):
    def holders(self,running=()):
        return [dict(Id=cid,State=dict(Running=cid in running,
            Status='running' if cid in running else 'exited',Pid=1 if cid in running else 0))
            for cid in c.handoff.PIN_HOLDERS]

    def ready(self):
        return dict(status=c.HANDOFF_STATUS,consumer_released=False,manifest_changed=False,
            source_rows=145113167,prior_budgets_reset=False,
            receipt_sha256={name:'a'*64 for name in c.handoff.REQUIRED})

    def phase(self):return c.activate(self.ready(),self.holders(),now=NOW,manifest_sha256='b'*64)

    def reg(self):
        return dict(activation=self.phase(),registered_epoch=NOW+1,
            phase_cpu_start_seconds=10,physical_run=str(c.physical(c.RUN)))

    def params(self):return probe_fixture.N03ProbeTests().config(deadline_epoch=NOW+5400)

    def test_new_packet_context_never_changes_legacy_policy_or_profile(self):
        self.assertIs(legacy.settings(),legacy)
        self.assertIs(legacy.settings('DR3'),c)
        self.assertNotEqual(c.RUN,legacy.RUN)
        self.assertNotEqual(c.PACKET,legacy.PACKET)
        self.assertNotEqual(c.PROFILE,legacy.PROFILE)
        self.assertEqual(c.CAPS,legacy.CAPS)
        self.assertEqual(legacy.PHASE,'DR1_RELEASE')
        for context in ('DR2','P1','latest',True):
            with self.subTest(context=context),self.assertRaises(Exception):legacy.settings(context)

    def test_all_four_exact_holders_must_be_terminal_before_new_clock(self):
        for cid in c.handoff.PIN_HOLDERS:
            with self.subTest(cid=cid),self.assertRaises(Exception):
                c.activate(self.ready(),self.holders((cid,)),now=NOW,manifest_sha256='b'*64)
        for holders in (self.holders()[:3],[self.holders()[0]]*4):
            with self.assertRaises(Exception):c.activate(self.ready(),holders,now=NOW,manifest_sha256='b'*64)

    def test_only_genuine_full_dr3_ready_can_activate_not_legacy_partial_or_public(self):
        for changed in (dict(status='DR1_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'),
                dict(status='DR2_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'),
                dict(source_rows=27876073),dict(consumer_released=True),dict(manifest_changed=True),
                dict(prior_budgets_reset=True),dict(receipt_sha256={})):
            with self.subTest(changed=changed),self.assertRaises(Exception):
                c.activate(dict(self.ready(),**changed),self.holders(),now=NOW,manifest_sha256='b'*64)
        phase=self.phase()
        self.assertEqual(phase['predecessor_packet'],'A1-DR3-20261114')
        self.assertEqual(phase['old_read_terminal_tail'],'UNKNOWN_NOT_REFUNDED')
        self.assertFalse(phase['prior_budgets_reset'])

    def test_prep_start_clock_is_fixed_and_cannot_be_renewed_or_extended(self):
        phase=self.phase();c.validate_activation(phase,now=NOW+60)
        self.assertEqual(phase['activated_epoch'],NOW)
        self.assertEqual(phase['deadline_epoch'],NOW+5400)
        for changed in (dict(deadline_epoch=NOW+5401),dict(caps={}),dict(activated_epoch=True),
                dict(predecessor_packet='A1-DR1-20261114'),dict(old_read_terminal_tail='ZERO')):
            with self.subTest(changed=changed),self.assertRaises(Exception):
                c.validate_activation(dict(phase,**changed),now=NOW+60)
        with self.assertRaises(Exception):c.validate_activation(phase,now=NOW+5400-60)
        with self.assertRaises(Exception):legacy.validate_activation(phase,now=NOW+1)
        for now in (math.nan,math.inf,-1,True,c.HARD_DEADLINE-900):
            with self.assertRaises(Exception):c.activate(self.ready(),self.holders(),now=now,manifest_sha256='b'*64)

    def test_code_caps_and_read_manifest_are_independent_exact_source_registration(self):
        kwargs=dict(bundle_sha256='a'*64,members=200,readers=25,manifest_sha256='b'*64)
        value=dict(schema=c.SOURCE_SCHEMA,packet=c.PACKET,source_zip_sha256='a'*64,
            source_members=200,reader_modules=25,read_manifest_sha256='b'*64,caps=dict(c.CAPS))
        self.assertEqual(c.source_packet(value,**kwargs),value)
        for field,bad in (('schema',legacy.SOURCE_SCHEMA),('packet',legacy.PACKET),
                ('source_zip_sha256','c'*64),('read_manifest_sha256','c'*64),('caps',{}),('reader_modules',24)):
            with self.subTest(field=field),self.assertRaises(Exception):
                c.source_packet(dict(value,**{field:bad}),**kwargs)

    def test_distinct_slice_still_shares_one_cpu_two_gib_and_original_parent(self):
        settings=n03_probe.execution_settings(c.PROFILE)
        self.assertEqual(settings['cgroup'],c.PHASE_CGROUP)
        self.assertEqual(settings['unit_name'],c.NAME)
        self.assertEqual(settings['private'],c.RUN/'registration.json')
        parts=c.SLICE.removesuffix('.slice').split('-')
        hierarchy='/'+'/'.join('-'.join(parts[:i])+'.slice' for i in range(1,len(parts)+1))
        self.assertEqual(hierarchy,c.PHASE_CGROUP)
        commands=n03_contract.slice_commands(execution_profile=c.PROFILE)
        self.assertIn(c.SLICE,commands[0]);self.assertNotIn('primus-build.slice',commands[0])
        n03_contract.validate_slice(c.PHASE_CGROUP,c.LIMITS,
            {'cpu.max':'300000 100000','memory.max':str(8*c.GIB)},execution_profile=c.PROFILE)
        with self.assertRaises(Exception):
            n03_contract.validate_slice(legacy.PHASE_CGROUP,c.LIMITS,
                {'cpu.max':'300000 100000','memory.max':str(8*c.GIB)},execution_profile=c.PROFILE)

    def test_read_reservations_cpu_temp_and_metadata_caps_not_multiplied_or_refunded(self):
        values=dict(now=NOW+2,phase_cpu=20,controller_cpu=1,rchar=1024,logical=2048,output=4096,temp=0)
        result=c.controller_resources(self.reg(),**values)
        self.assertEqual(result['read_bytes_charged'],c.PREP_READ+c.WORKER_READ+4*c.NATIVE_READ+3072)
        self.assertEqual(result['cpu_seconds_charged'],c.PREP_CPU+c.CONTROLLER_CPU+10)
        self.assertEqual(result['output_bytes'],c.PREP_OUTPUT+4096)
        for changed in (dict(phase_cpu=9),dict(controller_cpu=360),dict(phase_cpu=4000),
                dict(logical=192*c.GIB),dict(temp=2*c.GIB+1),dict(output=512*c.MIB),dict(rchar=True)):
            with self.subTest(changed=changed),self.assertRaises(Exception):
                c.controller_resources(self.reg(),**dict(values,**changed))

    def test_child_uses_same_phase_budget_and_rejects_counter_reset(self):
        values=dict(now=NOW+2,phase_cpu=20,rchar=1024,logical=2048,output=4096,temp=0)
        result=c.child_resources(self.reg(),**values)
        self.assertEqual(result['read_bytes_charged'],3072)
        for changed in (dict(phase_cpu=9),dict(rchar=64*c.GIB),dict(phase_cpu=4000),dict(logical=-1)):
            with self.assertRaises(Exception):c.child_resources(self.reg(),**dict(values,**changed))

    def test_one_offline_package_uses_own_entry_private_namespace_and_aggregate(self):
        args=c.package_argv(self.reg(),c.physical(c.RUN)/'source')
        for token in ('--unit='+c.NAME+'package','--property=Slice='+c.SLICE,
                '--property=CPUQuota=100%','--property=MemoryMax=2G','--property=MemorySwapMax=0',
                '--property=Restart=no','--property=PrivateNetwork=yes','--property=ProtectSystem=strict',
                '--property=CapabilityBoundingSet=','--property=ReadWritePaths='+str(c.physical(c.RUN.parents[1]))):
            self.assertIn(token,args)
        code=args[args.index('-c')+1];ast.parse(code)
        self.assertIn('dr3_release_entry import inside',code)
        self.assertNotIn('dr1_release_worker import inside',code)
        self.assertNotIn('docker',args);self.assertNotIn('pip',args)
        with self.assertRaises(Exception):c.package_argv(self.reg(),c.old.REPO)

    def test_frozen_native_code_selects_dr3_without_importing_operator_state(self):
        body=Path(n03_probe.__file__).read_bytes();pin=hashlib.sha256(body).hexdigest()
        with patch.object(n03_probe.time,'time',return_value=NOW):
            args=n03_probe.command(self.params(),body,source_sha256=pin,execution_profile=c.PROFILE)
        code=args[args.index('-c')+1];ast.parse(code)
        self.assertIn("namespace['main'](execution_profile='DR3-P1')",code)
        self.assertNotIn("namespace['main'](execution_profile='DR1-P1')",code)
        self.assertNotIn('sys.path.insert',[ast.unparse(n.func) for n in ast.walk(ast.parse(code))
            if isinstance(n,ast.Call)])

    def test_native_probe_argv_uses_distinct_profile_and_existing_real_groups(self):
        body=b'# synthetic frozen probe only\n'
        kwargs=dict(source_sha256=hashlib.sha256(body).hexdigest(),attempt='p1',gid=1001,
            groups=[996,1001],wall_seconds=120,execution_profile=c.PROFILE)
        with patch.object(n03_probe.time,'time',return_value=NOW):
            args=n03_contract.native_probe_argv(self.params(),body,**kwargs)
            with self.assertRaises(Exception):
                n03_contract.native_probe_argv(self.params(),body,**dict(kwargs,groups=[1001]))
        self.assertIn('--unit='+c.NAME+'endpoint-thanhvuong',args)
        self.assertIn('--property=Slice='+c.SLICE,args)
        self.assertIn('--property=ReadOnlyPaths=/home/thanhvuong/pool_alpha',args)
        self.assertIn('--property=ReadWritePaths='+str(c.old.RUNTIME/'storage'),args)

    def test_native_security_cannot_accept_old_profile_or_network_or_larger_parent(self):
        facts=probe_fixture.N03ProbeTests().security()
        facts['relative']=c.PHASE_CGROUP+'/'+c.NAME+'endpoint-thanhvuong.service'
        n03_probe.security(self.params(),**facts,execution_profile=c.PROFILE)
        for field,bad in (('relative',legacy.PHASE_CGROUP+'/'+legacy.NAME+'endpoint-thanhvuong.service'),
                ('interfaces',{'lo','eth0'}),('parent',dict(facts['parent'],**{'memory.max':str(16*c.GIB)}))):
            with self.subTest(field=field),self.assertRaises(Exception):
                n03_probe.security(self.params(),**dict(facts,**{field:bad}),execution_profile=c.PROFILE)

    def test_real_user_receipt_still_requires_versions_denials_queries_and_resources(self):
        request,receipt=worker_fixture.N03WorkerTests().request_receipt()
        request['unit']=receipt['unit']=c.NAME+'endpoint-thanhvuong'
        receipt['request_sha256']=hashlib.sha256(encoded(request)).hexdigest()
        report=receipt['probe'];report['status']=n03_probe.execution_settings(c.PROFILE)['status']
        report['security'].update(unit=request['unit']+'.service',phase_cgroup=c.PHASE_CGROUP)
        n03_worker.probe_report(receipt,request,registration_sha256='c'*64,execution_profile=c.PROFILE)
        for key,bad in (('status',n03_probe.execution_settings(legacy.PROFILE)['status']),
                ('native_write_and_private_denials_tested',False),('codec_versions',{}),
                ('queries',[]),('read_rchar_bytes',None)):
            changed=copy.deepcopy(receipt);changed['probe'][key]=bad
            with self.subTest(key=key),self.assertRaises(Exception):
                n03_worker.probe_report(changed,request,registration_sha256='c'*64,execution_profile=c.PROFILE)

    def test_exact_four_id_inspection_is_not_old_two_worker_observation(self):
        from tools.okx_overnight import dr3_manifest_interlock as extra
        raw=json.dumps(self.holders()).encode()
        observed=dict(status='V06_SOURCE_STAGE_QUIESCENT_NOT_DATA_ACCEPTANCE',
            pending_manifest_stages=[],running_container_ids=[])
        with patch.object(control.subprocess,'check_output',return_value=raw) as inspect, \
                patch.object(extra,'observe',return_value=observed) as additional:
            actuals,result=control.actual_holders(context='DR3')
        self.assertEqual(actuals,self.holders())
        self.assertEqual(inspect.call_args.args[0],['sudo','-n','docker','inspect',*c.handoff.PIN_HOLDERS])
        self.assertFalse(result['manifest_write_allowed'])
        additional.assert_called_once_with()

    def test_real_pending_queue_blocks_release_before_predecessor_or_clock(self):
        observed=dict(status='WAIT_V06_SOURCE_AUDIT_MANIFEST_PIN',
            pending_manifest_stages=['registered-audit.service'],running_container_ids=[])
        from tools.okx_overnight import dr3_manifest_interlock as extra
        holders=extra.combine(c.handoff.manifest_pin_holders(self.holders()),observed)
        self.assertFalse(control.holders_quiescent(holders))
        output=io.StringIO()
        with patch.object(control,'actual_holders',return_value=(self.holders(),holders)), \
                patch.object(control,'predecessor') as predecessor,patch.object(control,'run') as run, \
                patch('sys.argv',['dr3','--check']),patch('sys.stdout',output):
            control.main(context='DR3')
        self.assertFalse(predecessor.called);self.assertFalse(run.called)
        self.assertEqual(json.loads(output.getvalue())['pending_manifest_stages'],
            ['registered-audit.service'])

    def test_live_pin_interlock_stops_before_metadata_or_clock_or_worker(self):
        holders=self.holders((c.handoff.CONTAINER_ID,))
        with patch.object(control,'bounded') as read:
            with self.assertRaises(Exception):control.predecessor(holders,context='DR3')
        self.assertFalse(read.called)
        output=io.StringIO()
        with patch.object(control,'actual_holders',return_value=(holders,c.handoff.manifest_pin_holders(holders))), \
                patch.object(control,'predecessor') as previous,patch.object(control,'run') as run, \
                patch('sys.argv',['dr3','--check']),patch('sys.stdout',output):
            control.main(context='DR3')
        self.assertFalse(previous.called);self.assertFalse(run.called)
        self.assertFalse(json.loads(output.getvalue())['worker_started'])

    def test_original_prefix_receipt_path_is_explicit_not_in_new_runtime(self):
        root=Path('/synthetic/dr3')
        self.assertEqual(c.handoff.receipt_path(root,'original-proof.json'),
            c.handoff.d.old.RUN/'out/prefix-proof.json')
        self.assertEqual(c.handoff.receipt_path(root,'completion.json'),root/'completion.json')
        with self.assertRaises(Exception):c.handoff.receipt_path(root,'../../secret')

    def test_check_entry_never_applies_limits_or_creates_preparation_clock(self):
        from tools.okx_overnight import a1_dr2_control
        with patch('sys.argv',['dr3','--check']),patch.object(a1_dr2_control,'preparation_limits') as limits, \
                patch.object(control,'main') as main:
            entry.main()
        self.assertFalse(limits.called)
        main.assert_called_once_with(context='DR3',started_epoch=None,preparation=None)

    def test_run_entry_bounds_preparation_before_importing_controller_and_preserves_clock(self):
        from tools.okx_overnight import a1_dr2_control
        events=[];profile={'synthetic-profile':True}
        with patch('sys.argv',['dr3','--run-approved']),patch.object(entry.time,'time',return_value=NOW), \
                patch.object(a1_dr2_control,'preparation_limits',side_effect=lambda:events.append('limits') or profile), \
                patch.object(control,'main',side_effect=lambda **_:events.append('main')) as main:
            entry.main()
        self.assertEqual(events,['limits','main'])
        main.assert_called_once_with(context='DR3',started_epoch=NOW,preparation=profile)

    def test_direct_dr3_run_cannot_bypass_preparation_entry(self):
        with patch.object(control.os,'getuid',return_value=1000), \
                patch.object(control.os,'geteuid',return_value=1000), \
                patch.object(control.Path,'cwd',return_value=c.old.REPO), \
                patch.dict(control.os.environ,{c.APPROVAL_ENV:'approved'}), \
                patch.object(control,'actual_holders') as inspect:
            with self.assertRaisesRegex(Exception,'BOUNDED_PREPARATION_ENTRY'):
                control.run(context='DR3')
        self.assertFalse(inspect.called)

    def test_preparation_facts_require_real_limits_order_and_nonrefundable_cost_fit(self):
        own=Path('/sys/fs/cgroup/primus-build-synthetic.scope')
        limits={'cpu.max':'200000 100000','memory.max':str(c.GIB),'memory.swap.max':'0','pids.max':'128'}
        profile=dict(cgroup=str(own),enforced=limits,applied_before_heavy_imports=True)
        measured=dict(process_tree_cpu_seconds=1,process_io=dict(rchar=1024))
        kwargs=dict(own=own,observed=limits,measured=measured,context='DR3')
        result=control.qualify_preparation(profile,**kwargs)
        self.assertEqual(result['measured_before_controller'],measured)
        for changed in (dict(cgroup='/wrong'),dict(applied_before_heavy_imports=False),dict(enforced={})):
            with self.assertRaises(Exception):control.qualify_preparation(dict(profile,**changed),**kwargs)
        for field,bad in (('process_tree_cpu_seconds',120),('process_tree_cpu_seconds',math.nan),
                ('process_tree_cpu_seconds',True),('process_io',dict(rchar=c.PREP_READ+1))):
            with self.assertRaises(Exception):
                control.qualify_preparation(profile,**dict(kwargs,measured=dict(measured,**{field:bad})))

    def test_closed_code_bundle_includes_exact_dr3_entry_policy_and_regressions(self):
        raw,pins=package.source_bundle(Path(__file__).resolve().parents[1],extra_roots=c.SOURCE_ROOTS)
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:names=set(archive.namelist())
        self.assertTrue(set(c.SOURCE_ROOTS)<=names)
        self.assertIn('tools/okx_overnight/dr3_release_contract.py',names)
        self.assertIn('tools/okx_overnight/dr3_release_handoff.py',names)
        self.assertTrue(all(name.endswith('.py') for name in names))
        self.assertEqual(len(pins['reader_sha256']),25)
        self.assertEqual(pins['source_zip_sha256'],hashlib.sha256(raw).hexdigest())
        self.assertLess(len(raw),4*c.MIB)


if __name__=='__main__':unittest.main()
