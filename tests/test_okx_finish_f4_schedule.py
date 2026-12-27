"""Generated actual-fact shapes; no systemd/proc/runtime/provider IO in tests."""
from copy import deepcopy
import hashlib
import json
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_schedule as schedule


def fixture():
    service = 'primus-hmd-okx-f4-stage-1-scheduled.service'
    timer = 'primus-hmd-okx-f4-stage-1-scheduled.timer'
    service_raw = b'[Unit]\nRefuseManualStart=yes\n[Service]\nType=oneshot\n'
    timer_raw = b'[Timer]\nOnActiveSec=5s\nPersistent=false\n'
    ref = dict(service=service, timer=timer,
        service_fragment_sha256=hashlib.sha256(service_raw).hexdigest(),
        timer_fragment_sha256=hashlib.sha256(timer_raw).hexdigest())
    reg = dict(mode='scheduled', relative_folder='f4-stage-1/scheduled',
        scheduled_trigger_reference=ref, source_zip_sha256='a'*64,
        manifest_sha256='b'*64, cycle_sha256='c'*64, finite_token='d'*64,
        activation_binding='e'*64, scope_sha256='f'*64,
        canary_publication_sha256='1'*64, canary_host_result_sha256='2'*64,
        canary_completed_ms=1000, scheduled_not_before_ms=2000)
    group = '/primus.slice/primus-build.slice/'+service
    scope = 'primus-build-123-456.scope'
    scope_group = schedule.BUILD_PARENT+scope
    facts = dict(pid=123, invocation='3'*32, boot='4'*32,
        identity=dict(pid=123, start_ticks='456', uid=1000, cgroup='0::'+scope_group+'\n'),
        scope=dict(Id=scope, LoadState='loaded', ActiveState='active', SubState='running',
            ControlGroup=scope_group, Slice='primus-build.slice', Transient='yes',
            Description='Bobby bounded build/test command'),
        service=dict(Id=service, LoadState='loaded', ActiveState='activating', SubState='start',
            MainPID='123', ExecMainPID='123', ControlGroup=group, InvocationID='3'*32,
            TriggeredBy=timer, Transient='yes', RefuseManualStart='yes', NRestarts='0',
            Restart='no', Type='oneshot', User='1000', FragmentPath='/run/systemd/transient/'+service,
            ExecMainStartTimestampMonotonic='2100000'),
        timer=dict(Id=timer, LoadState='loaded', ActiveState='active', SubState='running',
            Unit=service, Triggers=service, Transient='yes',
            FragmentPath='/run/systemd/transient/'+timer, Persistent='no',
            TimersMonotonic='{ OnActiveUSec=5s ; next_elapse=2s }', LastTriggerUSecMonotonic='2000000'),
        fragments={key: dict(raw=raw, uid=0, mode=0o644, links=1,
            path='/run/systemd/transient/'+name) for key, raw, name in
            (('service', service_raw, service), ('timer', timer_raw, timer))},
        publication=dict(status='F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS',
            mode='canary', consumer_released=True, original_native_source_cycle_authenticated=True,
            actual_three_environments_pre_and_post_passed=True, source_zip_sha256='a'*64,
            manifest_sha256='b'*64, cycle='5'*64, container_id='6'*64),
        completed=dict(status='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED',
            mode='canary', publication_sha256='1'*64, container_id='6'*64,
            manifest_sha256='b'*64, completed_ms=1000),
        initial={key: reg[key] for key in ('source_zip_sha256', 'finite_token',
            'activation_binding', 'scope_sha256')},
        clock=dict(real_ns=10000000000, mono_ns=10000000000),
        final_clock=dict(real_ns=10100000000, mono_ns=10100000000))
    row = dict(_PID='1', _UID='0', _COMM='systemd', _TRANSPORT='journal',
        _BOOT_ID='4'*32, UNIT=service, INVOCATION_ID='3'*32,
        MESSAGE_ID=schedule.STARTING, JOB_TYPE='start', JOB_ID='12',
        __CURSOR='s=generated-fixture-only', __MONOTONIC_TIMESTAMP='2050000')
    facts['journal'] = json.dumps(row).encode()+b'\n'
    return reg, facts


def fragment(reg, facts, key, raw):
    facts['fragments'][key]['raw'] = raw
    reg['scheduled_trigger_reference'][key+'_fragment_sha256'] = hashlib.sha256(raw).hexdigest()


class ScheduleTests(unittest.TestCase):
    def test_generated_shape_pass_does_not_collect_or_activate_anything(self):
        reg, facts = fixture()
        with patch.object(schedule, 'normal_slot') as slot, \
                patch.object(schedule, '_collect', return_value=facts) as mocked:
            self.assertIsNone(schedule.authenticate(reg))
            slot.assert_called_once_with()
            mocked.assert_called_once_with(reg)

    def test_only_three_exact_transient_f4_names_never_ongoing_or_other_project(self):
        reg, facts = fixture()
        for value in ('primus-hmd-okx-n2-venue.service', 'portal-api.service',
                'primus-hmd-okx-f4-stage-4-scheduled.service'):
            changed = deepcopy(reg); changed['scheduled_trigger_reference']['service'] = value
            with self.subTest(value=value), self.assertRaises(QualificationError):
                schedule._validate(changed, facts)
        for extra in (True, {'actual_triggered': True}):
            changed = deepcopy(reg); changed['scheduled_trigger_reference'] = extra
            with self.assertRaises(QualificationError): schedule._validate(changed, facts)

    def test_timestamp_or_trigger_reference_without_actual_self_binding_is_not_enough(self):
        for field, value in (('MainPID', '999'), ('ExecMainPID', '999'),
                ('InvocationID', '9'*32), ('TriggeredBy', ''), ('TriggeredBy', 'foreign.timer'),
                ('ControlGroup', '/foreign'), ('RefuseManualStart', 'no'),
                ('Transient', 'no'), ('NRestarts', '1'), ('Restart', 'always'),
                ('User', 'root'), ('LoadState', 'not-found'), ('ActiveState', 'inactive')):
            reg, facts = fixture(); facts['service'][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        reg, facts = fixture(); facts['identity']['cgroup'] = '0::/foreign\n'
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)

    def test_self_build_scope_binds_exact_pid_start_ticks_and_actual_manager(self):
        for field, value in (('pid', 124), ('start_ticks', '457'),
                ('start_ticks', '0456'), ('start_ticks', '456-extra'), ('uid', 0),
                ('cgroup', '0::'+schedule.BUILD_PARENT+'primus-build-124-456.scope\n'),
                ('cgroup', '0::'+schedule.BUILD_PARENT+'primus-build-123-457.scope\n'),
                ('cgroup', '0::'+schedule.BUILD_PARENT+'primus-build-123-456.scope/nested\n')):
            reg, facts = fixture(); facts['identity'][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        for field, value in (('Id', 'primus-build-124-456.scope'), ('LoadState', 'not-found'),
                ('ActiveState', 'inactive'), ('SubState', 'dead'),
                ('ControlGroup', '/foreign'), ('Slice', 'system.slice'), ('Transient', 'no'),
                ('Description', 'unverified manually named scope')):
            reg, facts = fixture(); facts['scope'][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        reg, facts = fixture()
        facts['identity']['cgroup'] = '0::'+facts['service']['ControlGroup']+'\n'
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)

    def test_public_authentication_requires_normal_slot_before_actual_collection(self):
        reg, _ = fixture()
        with patch.object(schedule, 'normal_slot', side_effect=QualificationError('SLOT_REQUIRED')) as slot, \
                patch.object(schedule, '_collect') as collect:
            with self.assertRaisesRegex(QualificationError, 'SLOT_REQUIRED'):
                schedule.authenticate(reg)
            slot.assert_called_once_with(); collect.assert_not_called()

    def test_actual_proc_identity_parses_start_ticks_not_just_scope_prefix(self):
        raw = '123 (generated fixture) '+' '.join(['S', *['0']*18, '456'])+'\n'
        values = {'stat': raw.encode(), 'status': b'Uid:\t1000\t1000\t1000\t1000\n',
            'cgroup': b'0::/fixture-only\n'}
        from io import BytesIO
        def opening(path, mode):
            self.assertEqual(mode, 'rb')
            self.assertEqual(str(path.parent), '/proc/self')
            return BytesIO(values[path.name])
        with patch.object(schedule.Path, 'open', opening), patch.object(schedule.os, 'getpid', return_value=123):
            value = schedule._self_identity()
            self.assertEqual(value, dict(pid=123, start_ticks='456', uid=1000,
                cgroup='0::/fixture-only\n'))
            values['stat'] = raw.replace('123 (', '124 (').encode()
            with self.assertRaises(QualificationError): schedule._self_identity()
            values['stat'] = raw.encode(); values['status'] = b'Uid:\t0\t0\t0\t0\n'
            with self.assertRaises(QualificationError): schedule._self_identity()

    def test_generated_collection_queries_exact_scope_and_rejects_identity_race(self):
        reg, facts = fixture()
        ref = reg['scheduled_trigger_reference']; calls = []
        def show(name, properties):
            calls.append((name, properties))
            if name == ref['service']: return facts['service']
            if name == ref['timer']: return facts['timer']
            self.assertEqual(name, 'primus-build-123-456.scope')
            self.assertEqual(properties, schedule.SCOPE_PROPERTIES)
            return facts['scope']
        def document(path, pin):
            if path.name == 'cycle-publication.json': return facts['publication']
            if path.name == 'host-cycle-result.json': return facts['completed']
            self.assertEqual(path.name, 'registration.json')
            return facts['initial']
        def fragment_read(name, pin):
            return facts['fragments']['service' if name.endswith('.service') else 'timer']
        for drift in (False, True):
            changed = deepcopy(facts['identity'])
            if drift: changed['start_ticks'] = '457'
            with self.subTest(drift=drift), patch.dict(schedule.os.environ, {'INVOCATION_ID': '3'*32}), \
                    patch.object(schedule.os, 'getuid', return_value=1000), \
                    patch.object(schedule.os, 'geteuid', return_value=1000), \
                    patch.object(schedule, '_self_identity', side_effect=[facts['identity'], changed]), \
                    patch.object(schedule, '_show', side_effect=show), \
                    patch.object(schedule, '_document', side_effect=document), \
                    patch.object(schedule, '_fragment', side_effect=fragment_read), \
                    patch.object(schedule, '_command', return_value=facts['journal']), \
                    patch.object(schedule.Path, 'read_text', return_value='4'*32), \
                    patch.object(schedule.time, 'time_ns', return_value=10000000000), \
                    patch.object(schedule.time, 'monotonic_ns', return_value=10000000000):
                if drift:
                    with self.assertRaisesRegex(QualificationError, 'CHANGED_DURING_OBSERVATION'):
                        schedule._collect(reg)
                else:
                    result = schedule._collect(reg)
                    self.assertEqual(result['scope'], facts['scope'])
                    self.assertEqual(result['identity'], facts['identity'])
            self.assertEqual(sum(name == 'primus-build-123-456.scope' for name, _ in calls),
                4 if drift else 2)

    def test_real_manager_no_manual_start_also_required_in_root_fragment(self):
        for raw in (b'[Service]\nRefuseManualStart=yes\n', b'[Unit]\nRefuseManualStart=no\n',
                b'[Unit]\nRefuseManualStart=yes\nRefuseManualStart=no\n'):
            reg, facts = fixture(); fragment(reg, facts, 'service', raw)
            with self.subTest(raw=raw), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)

    def test_fragments_must_be_root_owned_frozen_unaliased_and_nonwritable(self):
        for key, value in (('uid', 1000), ('mode', 0o666), ('links', 2), ('path', '/tmp/unit')):
            reg, facts = fixture(); facts['fragments']['service'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        reg, facts = fixture(); facts['fragments']['timer']['raw'] += b'# drift\n'
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)

    def test_timer_actual_unit_link_trigger_and_single_nonpersistent_schedule(self):
        for key, value in (('Unit', 'foreign.service'), ('Triggers', 'foreign.service'),
                ('Transient', 'no'), ('Persistent', 'yes'), ('ActiveState', 'inactive'),
                ('TimersMonotonic', '{ OnBootUSec=5s }')):
            reg, facts = fixture(); facts['timer'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        reg, facts = fixture()
        fragment(reg, facts, 'timer', b'[Timer]\nOnActiveSec=5s\nOnCalendar=daily\n')
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)

    def test_timer_clock_must_follow_real_canary_and_precede_this_service(self):
        for change in ('late_trigger', 'old_trigger', 'before_schedule', 'clock_step', 'changed_canary_clock'):
            reg, facts = fixture()
            if change == 'late_trigger': facts['timer']['LastTriggerUSecMonotonic'] = '2200000'
            elif change == 'old_trigger': facts['service']['ExecMainStartTimestampMonotonic'] = '40000000'
            elif change == 'before_schedule': reg['scheduled_not_before_ms'] = 2001
            elif change == 'clock_step': facts['final_clock']['real_ns'] += 2000000000
            else: reg['canary_completed_ms'] = 0
            with self.subTest(change=change), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)

    def test_supplied_canary_complete_clock_or_source_is_not_accepted_own_canary(self):
        for change in ('source', 'scope', 'pin', 'failed', 'completed'):
            reg, facts = fixture()
            if change == 'source': facts['publication']['source_zip_sha256'] = '9'*64
            elif change == 'scope': facts['initial']['scope_sha256'] = '9'*64
            elif change == 'pin': facts['completed']['publication_sha256'] = '9'*64
            elif change == 'failed': facts['publication']['status'] = 'STOP_RETAINED'
            else: facts['completed']['completed_ms'] = 500
            with self.subTest(change=change), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)

    def test_independent_structured_pid1_journal_not_message_grep_or_old_invocation(self):
        for key, value in (('_PID', '123'), ('_UID', '1000'), ('_COMM', 'python'),
                ('_BOOT_ID', '9'*32), ('UNIT', 'foreign.service'),
                ('INVOCATION_ID', '9'*32), ('MESSAGE_ID', '9'*32),
                ('JOB_TYPE', 'stop'), ('__MONOTONIC_TIMESTAMP', '1000000')):
            reg, facts = fixture(); row = json.loads(facts['journal']); row[key] = value
            facts['journal'] = json.dumps(row).encode()
            with self.subTest(key=key), self.assertRaises(QualificationError):
                schedule._validate(reg, facts)
        reg, facts = fixture()
        facts['journal'] = b'{"MESSAGE":"timer elapsed and service started"}\n'
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)
        reg, facts = fixture(); facts['journal'] *= 2
        with self.assertRaises(QualificationError): schedule._validate(reg, facts)

    def test_no_manager_or_journal_fallback_if_actual_collection_refuses(self):
        reg, _ = fixture()
        with patch.object(schedule, 'normal_slot'), \
                patch.object(schedule, '_collect', side_effect=QualificationError('UNAVAILABLE')):
            with self.assertRaisesRegex(QualificationError, 'UNAVAILABLE'):
                schedule.authenticate(reg)

    def test_production_requires_real_invocation_before_any_runtime_read(self):
        reg, _ = fixture()
        with patch.object(schedule, 'normal_slot'), patch.dict(schedule.os.environ, {}, clear=True), \
                patch.object(schedule, '_document') as reader:
            with self.assertRaisesRegex(QualificationError, 'ACTUAL_BOBBY_SYSTEMD_INVOCATION_REQUIRED'):
                schedule.authenticate(reg)
            reader.assert_not_called()

    def test_show_rejects_missing_or_duplicate_manager_fields(self):
        with patch.object(schedule, '_command', return_value=b'Id=x\nId=y\n'):
            with self.assertRaises(QualificationError): schedule._show('fixture.service', ('Id', 'MainPID'))


if __name__ == '__main__': unittest.main()
