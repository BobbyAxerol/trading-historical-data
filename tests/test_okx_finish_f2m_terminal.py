"""Tiny generated terminal-proof fixtures, not actual runtime evidence."""
import copy
import unittest

from tools.okx_overnight import f_finish_f2m_terminal as t

TOKEN='1'*64
SOURCE='2'*64
BOOT='11111111-2222-3333-4444-555555555555'


def worker():
    start=dict(Id='a'*64,Name='/primus-hmd-okx-f2m-fixture',Image='sha256:'+'b'*64,
        RestartCount=0,Config=dict(User='1000:1000',Cmd=['source','registration']),
        HostConfig=dict(NanoCpus=2000000000),Mounts=[dict(Source='/one',Destination='/out',RW=True)],
        State=dict(StartedAt='2026-11-16T08:36:19.000000000Z'))
    terminal=copy.deepcopy(start)
    terminal['State'].update(Status='exited',Running=False,Pid=0,OOMKilled=False,Dead=False,
        Paused=False,Restarting=False,ExitCode=1,Error='',FinishedAt='2026-11-16T08:36:20.000000000Z')
    identity=t.digest(t._docker_identity(start));pin=t.digest(terminal)
    return dict(kind='DOCKER',start=start,terminal=terminal,reservation_token=TOKEN,source_sha256=SOURCE,
        actions=dict(scope=t.SCOPE,component='WORKER',identity=start['Id'],reservation_token=TOKEN,
            source_sha256=SOURCE,terminal_sha256=pin,lifecycle_complete=True,stop_signals=0,
            kill_requests=0,quota_updates=0,reboot_observed=False,receipt_sha256='3'*64),
        cpu=dict(kind='SAME_BOOT_MONOTONIC_LIFETIME',scope=t.SCOPE,terminal_sha256=pin,
            identity_sha256=identity,receipt_sha256='4'*64,launch_receipt_sha256='5'*64,
            start_event='BEFORE_COMPONENT_LAUNCH_INTENT',end_event='AFTER_VERIFIED_COMPONENT_TERMINAL',
            boot_id=BOOT,terminal_boot_id=BOOT,before_launch_monotonic_ns=1000000000,
            after_terminal_monotonic_ns=2000000000,cpu_max_start='200000 100000',cpu_max_terminal='200000 100000'))


def absent(name):
    return dict(kind='NOT_STARTED',reservation_token=TOKEN,source_sha256=SOURCE,
        absence=dict(scope='CLOSED_LIFECYCLE_NO_INTENT_NO_START',component=name,reservation_token=TOKEN,
            source_sha256=SOURCE,scope_closed=True,launch_intents=0,starts=0,children=0,
            closed_receipt_sha256='6'*64,namespace_identity_sha256='7'*64,inventory_receipt_sha256='8'*64))


def rebind(value):
    value['actions']['terminal_sha256']=t.digest(value['terminal'])
    value['cpu']['terminal_sha256']=t.digest(value['terminal'])
    value['cpu']['identity_sha256']=t.digest(t._docker_identity(value['start']))
    return value


class TerminalBoundsTests(unittest.TestCase):
    def test_no_evidence_is_full_all_three_components(self):
        report=t.settlement()
        self.assertEqual(report['debit']['cpu_millis'],58500000)
        self.assertEqual(report['debit']['read_bytes'],760*t.GIB)
        self.assertEqual(report['debit']['output_bytes'],52*t.GIB+16*1024**2)
        self.assertTrue(all(item['basis']=='FULL_UNKNOWN' for item in report['components']))
        self.assertFalse(report['old_charges_refunded']);self.assertFalse(report['actual_runtime_authenticated'])

    def test_exact_lifetime_quota_ceil_plus_cfs_and_exit_margin(self):
        value=worker();value['cpu']['after_terminal_monotonic_ns']+=1
        report=t.component('WORKER',value)
        self.assertEqual(report['debit']['cpu_millis'],3401)
        self.assertEqual(report['debit']['read_bytes'],700*t.GIB)
        self.assertEqual(report['debit']['output_bytes'],48*t.GIB)
        self.assertFalse(report['terminal_cgroup_cpu']);self.assertFalse(report['accounting_overrun'])

    def test_verified_final_cgroup_counter_still_keeps_exit_margin(self):
        value=worker();value['cpu'].update(kind='FINAL_CGROUP',baseline_usage_usec=0,
            usage_usec=1000001,populated=0,terminal_read=True)
        report=t.component('WORKER',value)
        self.assertEqual(report['debit']['cpu_millis'],2401)
        self.assertTrue(report['terminal_cgroup_cpu'])

    def test_known_terminal_cpu_overrun_not_clamped(self):
        value=worker();value['cpu'].update(kind='FINAL_CGROUP',baseline_usage_usec=0,
            usage_usec=50001000000,populated=0,terminal_read=True)
        report=t.component('WORKER',value)
        self.assertGreater(report['debit']['cpu_millis'],50000000)
        self.assertTrue(report['accounting_overrun'])

    def test_large_lifetime_bound_is_full_not_claim_of_actual_overrun(self):
        value=worker();value['cpu']['after_terminal_monotonic_ns']=100000000000000
        report=t.component('WORKER',value)
        self.assertEqual(report['debit'],t.RESERVATIONS['WORKER'])
        self.assertFalse(report['accounting_overrun'])

    def test_no_sample_or_partial_counter_reduction(self):
        for fields in (dict(kind='SAMPLED_RCHAR',rchar=0),dict(kind='FINAL_CGROUP',populated=1,
            baseline_usage_usec=0,usage_usec=1,terminal_read=True),dict(kind='FINAL_CGROUP',populated=0,
            baseline_usage_usec=2,usage_usec=1,terminal_read=True)):
            value=worker();value['cpu'].update(fields)
            with self.subTest(fields=fields):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])

    def test_no_oom_restart_signal_stop_kill_or_reboot_reduction(self):
        for state in (dict(OOMKilled=True),dict(ExitCode=137),dict(ExitCode=143),dict(Pid=9),
            dict(Running=True),dict(Dead=True),dict(Paused=True),dict(Restarting=True)):
            value=worker();value['terminal']['State'].update(state);rebind(value)
            with self.subTest(state=state):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])
        for actions in (dict(stop_signals=1),dict(kill_requests=1),dict(reboot_observed=True),dict(lifecycle_complete=False)):
            value=worker();value['actions'].update(actions)
            with self.subTest(actions=actions):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])
        value=worker();value['start']['RestartCount']=value['terminal']['RestartCount']=1
        self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])

    def test_every_immutable_identity_field_matters(self):
        for key,changed in [('Name','/other'),('Image','sha256:'+'c'*64),('Config',dict(User='0:0')),
            ('HostConfig',dict(NanoCpus=4000000000)),('Mounts',[dict(Source='/two',Destination='/out',RW=True)]),
            ('Id','c'*64)]:
            value=worker();value['terminal'][key]=changed
            with self.subTest(key=key):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])

    def test_actual_not_desired_quota_and_same_boot_required(self):
        for fields in (dict(cpu_max_terminal='400000 100000'),dict(terminal_boot_id='other'),
            dict(before_launch_monotonic_ns=3000000000),dict(after_terminal_monotonic_ns=True),
            dict(start_event='LAST_PROGRESS_SAMPLE'),dict(end_event='BEFORE_PROCESS_EXIT'),
            dict(scope='SELF_ONLY'),dict(terminal_sha256='0'*64),dict(identity_sha256='0'*64)):
            value=worker();value['cpu'].update(fields)
            with self.subTest(fields=fields):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])

    def test_started_false_or_missing_intent_file_not_absence_proof(self):
        for facts in (dict(started=False),dict(kind='NOT_STARTED'),dict(kind='NOT_STARTED',intent_exists=False)):
            self.assertEqual(t.component('PUBLICATION',facts)['debit'],t.RESERVATIONS['PUBLICATION'])

    def test_durable_closed_no_start_zero_only_exact_component(self):
        self.assertEqual(t.component('PUBLICATION',absent('PUBLICATION'))['debit']['cpu_millis'],0)
        for fields in (dict(scope_closed=False),dict(starts=1),dict(launch_intents=1),dict(children=1),
            dict(component='WORKER'),dict(inventory_receipt_sha256='bad'),dict(starts=False)):
            value=absent('PUBLICATION');value['absence'].update(fields)
            with self.subTest(fields=fields):self.assertEqual(t.component('PUBLICATION',value)['debit'],t.RESERVATIONS['PUBLICATION'])

    def test_unknown_publication_and_control_never_default_zero(self):
        report=t.settlement(worker=worker())
        self.assertEqual(report['components'][1]['debit'],t.RESERVATIONS['PUBLICATION'])
        self.assertEqual(report['components'][2]['debit'],t.RESERVATIONS['CONTROL'])

    def test_observed_lower_bounds_only_raise_debit(self):
        value=worker();value['observed_lower_bounds']=dict(cpu_millis=0,read_bytes=0,output_bytes=0)
        baseline=t.component('WORKER',value)['debit']
        value['observed_lower_bounds']=dict(read_bytes=701*t.GIB,output_bytes=49*t.GIB)
        report=t.component('WORKER',value)
        self.assertEqual(report['debit']['cpu_millis'],baseline['cpu_millis'])
        self.assertEqual(report['debit']['read_bytes'],701*t.GIB);self.assertTrue(report['accounting_overrun'])

    def test_systemd_actual_invocation_and_quota_require_terminal(self):
        for name,quota in [('CONTROL',250000),('PUBLICATION',1000000)]:
            start=dict(Id='primus-hmd-okx-fixture.service',InvocationID='a'*32,ControlGroup='/scope',
                CPUQuotaPerSecUSec=quota,MemoryMax=256*1024**2,MemorySwapMax=0,TasksMax=64)
            terminal=dict(start,MainPID=0,ActiveState='failed',SubState='failed',Result='exit-code',
                ExecMainCode=1,ExecMainStatus=1)
            identity=t.digest(start);pin=t.digest(terminal);value=worker()
            value.update(kind='SYSTEMD',start=start,terminal=terminal)
            value['actions'].update(component=name,identity=start['Id']+':'+start['InvocationID'],terminal_sha256=pin)
            value['cpu'].update(kind='FINAL_CGROUP',identity_sha256=identity,terminal_sha256=pin,
                baseline_usage_usec=100,usage_usec=1100,populated=0,terminal_read=True)
            with self.subTest(name=name):
                report=t.component(name,value);self.assertLess(report['debit']['cpu_millis'],2000)
                value['terminal']['InvocationID']='b'*32
                self.assertEqual(t.component(name,value)['debit'],t.RESERVATIONS[name])

    def test_no_mutation_or_historical_charge_argument(self):
        value=worker();before=copy.deepcopy(value);t.settlement(worker=value)
        self.assertEqual(value,before)
        with self.assertRaises(TypeError):t.settlement(old_charges={})
        with self.assertRaises(ValueError):t.component('OTHER')

    def constructed(self):
        value=worker()
        return t.worker_lifetime_facts(start=value['start'],terminal=value['terminal'],
            reservation_token=TOKEN,source_sha256=SOURCE,
            start_kernel=dict(source_zip_sha256=SOURCE,container_hostname='a'*12,
                cgroup={'cpu.max':'200000 100000','oom_kill':0}),
            before_launch_monotonic_ns=1000000000,after_terminal_monotonic_ns=2000000000,
            boot_id=BOOT,terminal_boot_id=BOOT,launch_receipt_sha256='5'*64,
            actions_receipt_sha256='3'*64,lifetime_receipt_sha256='4'*64,
            lifecycle_complete=True,forced_stop=False,reboot_observed=False,quota_updates=0)

    def test_constructor_uses_actual_start_kernel_not_invented_terminal_cgroup(self):
        facts=self.constructed();report=t.component('WORKER',facts)
        self.assertEqual(report['debit']['cpu_millis'],3400)
        self.assertNotIn('cpu_max_terminal',facts['cpu'])
        self.assertEqual(report['debit']['read_bytes'],700*t.GIB)

    def test_constructor_kernel_action_or_receipt_mismatch_full(self):
        for path,value in [('source_zip_sha256','0'*64),('container_hostname','wrong'),
            ('cgroup',{'cpu.max':'400000 100000','oom_kill':0})]:
            facts=self.constructed();facts['cpu']['start_kernel'][path]=value
            with self.subTest(path=path):self.assertEqual(t.component('WORKER',facts)['debit'],t.RESERVATIONS['WORKER'])
        for action in (dict(quota_updates=1),dict(stop_signals=1),dict(lifecycle_complete=False)):
            facts=self.constructed();facts['actions'].update(action)
            self.assertEqual(t.component('WORKER',facts)['debit'],t.RESERVATIONS['WORKER'])

    def test_malformed_docker_timestamps_never_reduce(self):
        for stamp in ('','today','0001-01-01T00:00:00Z','2026-99-99T25:99:99Z'):
            value=worker();value['terminal']['State']['FinishedAt']=stamp;rebind(value)
            with self.subTest(stamp=stamp):self.assertEqual(t.component('WORKER',value)['debit'],t.RESERVATIONS['WORKER'])

    def test_cgroup_baseline_never_refunds_any_prior_scope_usage(self):
        value=worker();value['cpu'].update(kind='FINAL_CGROUP',baseline_usage_usec=1000000000,
            usage_usec=1000000001,populated=0,terminal_read=True)
        self.assertEqual(t.component('WORKER',value)['debit']['cpu_millis'],1001401)

    def test_positive_usage_or_start_fields_contradict_not_started(self):
        value=absent('PUBLICATION');value['observed_lower_bounds']=dict(cpu_millis=1)
        self.assertEqual(t.component('PUBLICATION',value)['debit'],t.RESERVATIONS['PUBLICATION'])
        value=absent('PUBLICATION');value['start']={}
        self.assertEqual(t.component('PUBLICATION',value)['debit'],t.RESERVATIONS['PUBLICATION'])


if __name__=='__main__':unittest.main()
