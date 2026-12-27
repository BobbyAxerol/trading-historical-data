"""Tiny corrective authority regressions; generated metadata, no runtime IO."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tests.test_okx_a1_combined_packet import CombinedPacketTests
from tools.okx_overnight import a1_combined_r1_packet as p
from tools.okx_overnight import a1_combined_packet as old


class CorrectivePacketTests(unittest.TestCase):
    def fixture(self):
        _,_,_,actual,items=CombinedPacketTests().fixture()
        actual['Id']=p.M3_ID
        docs={'launch.json':dict(container_id=p.M3_ID),
            'out/tests.json':dict(passed=False,tests_run=104,errors=1,failures=0,skipped=0,
                codec_versions={'pyarrow':'20.0.0','duckdb':'1.5.5'}),
            'control/worker-registration.json':dict(source_zip_sha256=p.M3_ZIP,selected=items),
            'out/terminal.json':dict(status=old.STOP,
                failure=dict(type='QualificationError',reason='M2_ALL_MATCHING_NATIVE_FIXTURES'),
                measurements={},additional_measurement=None,prior_costs=old.PRIOR,
                prior_budgets_reset=False,original_db_opened=False,consumer_released=False,
                data_accepted=False,network_requests=0,raw_deleted=0,
                cpu_seconds_charged=378.719727,read_bytes_charged=451773104),
            'completion.json':dict(status=old.STOP,container_id=p.M3_ID,worker=None,
                failure=dict(type='QualificationError',reason='M2_ACTUAL_CLEAN_EXIT'),
                successor_full_conservative_debit=old.CAPS,prior_costs=old.PRIOR,prior_budgets_reset=False)}
        return docs,actual,items

    def test_new_exact_caps_keep_all_old_debits_and_master(self):
        p.admission(p.PREP_STARTED)
        self.assertAlmostEqual(p.PRIOR['cpu_seconds'],76444.365589)
        self.assertEqual(p.PRIOR['new_read_bytes'],75716999780)
        self.assertEqual(p.PRIOR['temp_bytes'],55426134016)
        self.assertEqual(p.PRIOR['output_bytes'],835284992)
        self.assertEqual(p.PRIOR['older_read_tail'],'UNKNOWN_RETAINED')
        self.assertEqual(p.DEADLINE,1794763840)
        self.assertEqual((p.CAPS['cpu_seconds'],p.PREP_CPU,p.CONTROLLER_CPU),(600,120,120))
        self.assertEqual((p.WORKER_CPU_LIMIT,p.RESOURCE_PROFILE),((330,340),(2,4*p.GIB)))

    def test_old_or_expired_or_nonfinite_clock_rejected(self):
        for now in (p.PREP_STARTED-1,p.DEADLINE-p.WORKER_WALL-60,True,float('inf'),float('nan')):
            with self.assertRaises(QualificationError):p.admission(now)

    def test_consumed_failure_authenticated_not_pass(self):
        result=p.stopped_m3(*self.fixture())
        self.assertFalse(result['measurement_complete']);self.assertFalse(result['data_accepted'])
        self.assertEqual(result['full_m3_debit'],old.CAPS)

    def test_actual_oom_restart_running_wrong_identity_rejected(self):
        for field,value in [('Running',True),('Pid',1),('ExitCode',0),('OOMKilled',True)]:
            args=deepcopy(self.fixture());args[1]['State'][field]=value
            with self.assertRaises(QualificationError):p.stopped_m3(*args)
        for field,value in [('RestartCount',1),('Id','f'*64)]:
            args=deepcopy(self.fixture());args[1][field]=value
            with self.assertRaises(QualificationError):p.stopped_m3(*args)

    def test_failure_erasure_cap_refund_and_fake_measurement_rejected(self):
        for field,value in [('status','PASS'),('failure',None),('measurements',{'fake':True}),
                ('additional_measurement',{}),('cpu_seconds_charged',1201),
                ('prior_budgets_reset',True),('data_accepted',True)]:
            args=deepcopy(self.fixture());args[0]['out/terminal.json'][field]=value
            with self.assertRaises(QualificationError):p.stopped_m3(*args)
        args=deepcopy(self.fixture());args[0]['completion.json']['successor_full_conservative_debit']={}
        with self.assertRaises(QualificationError):p.stopped_m3(*args)

    def test_old_test_failure_cannot_be_relabelled_success_or_skip(self):
        for field,value in [('passed',True),('tests_run',103),('errors',0),('skipped',1)]:
            args=deepcopy(self.fixture());args[0]['out/tests.json'][field]=value
            with self.assertRaises(QualificationError):p.stopped_m3(*args)

    def test_changed_eight_part_selection_or_zip_rejected(self):
        for field,value in [('source_zip_sha256','f'*64),('selected',[])]:
            args=deepcopy(self.fixture());args[0]['control/worker-registration.json'][field]=value
            with self.assertRaises(QualificationError):p.stopped_m3(*args)

    def test_full_matching_suite_not_narrowed_and_no_scope_expansion(self):
        self.assertEqual(p.TESTS[:-1],old.TESTS)
        self.assertGreaterEqual(p.MIN_TESTS,110)
        value=p.policy()
        self.assertEqual((value['max_starts'],value['retries'],value['network_gets']),(1,0,0))
        self.assertFalse(value['publish']);self.assertFalse(value['original_db_access'])
        self.assertFalse(value['prior_budgets_reset'])
        self.assertNotEqual(p.RUN,old.RUN);self.assertNotEqual(p.NAME,old.NAME)

    def test_entrypoints_use_explicit_r1_context(self):
        for name,args in [('register',()),('run',('pin',)),('inside',('pin',))]:
            with patch.object(p.combined,name,return_value='not-started') as delegated:
                self.assertEqual(getattr(p,name)(*args),'not-started')
                self.assertIs(delegated.call_args.kwargs['context'],p)
