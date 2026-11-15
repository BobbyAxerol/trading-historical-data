"""Pure policy/predecessor tests. No source/native/runtime qualification."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_a1_digest_packet as fixtures
from tools.okx_overnight import a1_combined_packet as p,a1_digest_packet as old


class CombinedPacketTests(unittest.TestCase):
    def fixture(self):
        items=fixtures.DigestPacketTests().selected()
        for number,item in enumerate(items):
            item['artifact']['report_sha256']=f'{number:064x}'
        measured={item['group']:dict(rows=item['part']['rows'],part=item['part'],
            report_sha256=item['artifact']['report_sha256'],all_output_columns_compared=True,
            original_exact_checker_on_every_row=True) for item in items if item['group'] in p.M2_MEASURED_GROUPS}
        terminal=dict(status='M2_STOP_RETAINED_NO_RETRY',
            failure=dict(type='QualificationError',reason='A1_BATCH_DECLARED_GROUP_BOUNDS'),
            prior_budgets_reset=False,original_db_opened=False,measurement_db_opened=False,
            consumer_released=False,data_accepted=False,network_requests=0,raw_deleted=0,
            cpu_seconds_charged=500,read_bytes_charged=512*p.MIB,measurements=measured)
        completion=dict(status='M2_STOP_RETAINED_NO_RETRY',
            failure=dict(type='QualificationError',reason='M2_ACTUAL_CLEAN_EXIT'),worker=None,
            container_id=p.M2_ID,successor_full_conservative_debit=old.CAPS,prior_budgets_reset=False)
        actual=dict(Id=p.M2_ID,RestartCount=0,State=dict(Status='exited',Running=False,
            Pid=0,ExitCode=1,OOMKilled=False,Dead=False,Restarting=False,Paused=False,Error=''))
        return completion,terminal,dict(container_id=p.M2_ID),actual,items

    def test_original_master_full_history_m2_and_all_four_prep_debits(self):
        p.admission(p.PREP_STARTED);self.assertEqual(p.DEADLINE,1794763840)
        self.assertEqual(p.PRIOR['cpu_seconds'],74404.365589+600+240)
        self.assertEqual(p.PRIOR['older_read_tail'],'UNKNOWN_RETAINED')
        self.assertEqual(p.PRIOR['new_read_bytes'],70079855204+p.GIB+256*p.MIB)
        self.assertEqual(p.RESOURCE_PROFILE,(2,4*p.GIB))
        self.assertLess(p.PRIOR['cpu_seconds']+p.CAPS['cpu_seconds'],110000)

    def test_expired_short_or_nonfinite_window_is_not_renewed(self):
        for now in (p.PREP_STARTED-1,p.DEADLINE-p.WORKER_WALL-60,p.DEADLINE,True,float('nan'),float('inf')):
            with self.assertRaises(QualificationError):p.admission(now)

    def test_one_new_measurement_no_original_db_fetch_publish_or_reset(self):
        policy=p.policy()
        self.assertEqual((policy['max_starts'],policy['retries'],policy['network_gets']),(1,0,0))
        self.assertTrue(policy['measurement_db_access']);self.assertFalse(policy['original_db_access'])
        self.assertFalse(policy['publish']);self.assertFalse(policy['prior_budgets_reset'])

    def test_exact_failed_predecessor_does_not_become_measurement_or_acceptance_pass(self):
        result=p.stopped_m2(*self.fixture())
        self.assertFalse(result['source_accepted']);self.assertFalse(result['original_master_renewed'])
        self.assertFalse(result['m2_accepted']);self.assertFalse(result['paired_measurement_complete'])
        self.assertEqual(result['retained_failure']['reason'],'A1_BATCH_DECLARED_GROUP_BOUNDS')
        self.assertEqual(result['full_m2_debit'],old.CAPS)

    def test_running_failed_oom_restarted_or_wrong_predecessor_stops(self):
        for field,value in [('Running',True),('Pid',1),('ExitCode',0),('OOMKilled',True)]:
            args=deepcopy(self.fixture());args[3]['State'][field]=value
            with self.assertRaises(QualificationError):p.stopped_m2(*args)
        for field,value in [('Id','2'*64),('RestartCount',1)]:
            args=deepcopy(self.fixture());args[3][field]=value
            with self.assertRaises(QualificationError):p.stopped_m2(*args)

    def test_partial_rows_fields_cap_reset_or_fabricated_pass_stops(self):
        for field,value in [('status','ACCEPTED'),('failure',{}),('cpu_seconds_charged',601),
            ('read_bytes_charged',old.CAPS['read_bytes']+1),('prior_budgets_reset',True),('data_accepted',True)]:
            args=deepcopy(self.fixture());args[1][field]=value
            with self.assertRaises(QualificationError):p.stopped_m2(*args)
        for field,value in [('rows',1),('all_output_columns_compared',False),
                            ('original_exact_checker_on_every_row',False)]:
            args=deepcopy(self.fixture());next(iter(args[1]['measurements'].values()))[field]=value
            with self.assertRaises(QualificationError):p.stopped_m2(*args)

    def test_erasing_or_relabeling_failure_is_rejected(self):
        for index,key,value in [(0,'status','M2_COMPLETE_NOT_ACCEPTANCE'),(0,'failure',None),
                (1,'status','M2_PAIRED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE'),(1,'failure',None),
                (1,'failure',dict(type='QualificationError',reason='EXACT_SOURCE_ROW'))]:
            args=deepcopy(self.fixture());args[index][key]=value
            with self.assertRaises(QualificationError):p.stopped_m2(*args)
