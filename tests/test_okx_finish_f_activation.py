"""Generated actual-fact classifier; never inspects or launches Docker."""
from copy import deepcopy
import json
import unittest
from tools.okx_overnight import f_finish_activation as a, f_finish_budget as f


def facts():
    actual = dict(Id=a.A1_CID,RestartCount=0,HostConfig=dict(NanoCpus=2000000000,
        Memory=4*f.GIB,MemorySwap=4*f.GIB,ReadonlyRootfs=True,NetworkMode='none'),
        State=dict(Running=True,OOMKilled=False,Dead=False,Restarting=False,Paused=False,
                   ExitCode=0,Pid=123,Status='running',Error=''))
    unit = dict(MainPID=100,ActiveState='active',SubState='running')
    return actual,unit


class FinishActivationTests(unittest.TestCase):
    def test_exact_policy_json_roundtrip_not_tuple_identity(self):
        value = dict(policy=f.policy(), source_sha256='a'*64)
        decoded = json.loads(f.encoded(value))
        a.validate_config(decoded, value)
        decoded['policy']['caps']['requests'] += 1
        with self.assertRaisesRegex(f.Refused, 'SEPARATE_SOURCE_CONFIG'):
            a.validate_config(decoded, value)

    def test_running_is_wait_not_new_authority(self):
        actual,unit = facts()
        self.assertEqual(a.a1_disposition(actual,unit,None),'WAIT_A1_ACTUAL_RUNNING')

    def test_actual_profile_or_identity_drift_refused(self):
        for key,value in [('NanoCpus',4000000000),('Memory',8*f.GIB),('NetworkMode','bridge'),
                          ('ReadonlyRootfs',False),('MemorySwap',-1)]:
            actual,unit = facts();actual['HostConfig'][key] = value
            with self.subTest(key=key), self.assertRaises(f.Refused):
                a.a1_disposition(actual,unit,None)
        actual,unit = facts();actual['Id'] = 'x'*64
        with self.assertRaises(f.Refused):a.a1_disposition(actual,unit,None)

    def test_no_orphan_adoption(self):
        actual,unit = facts();unit['MainPID'] = 0
        with self.assertRaises(f.Refused):a.a1_disposition(actual,unit,None)

    def test_clean_worker_still_waits_publication_controller(self):
        actual,unit = facts();actual['State'].update(Running=False,Pid=0,Status='exited')
        self.assertEqual(a.a1_disposition(actual,unit,None),'WAIT_A1_CONTROLLER_PUBLICATION')

    def test_terminal_without_receipt_not_pass(self):
        actual,unit = facts();actual['State'].update(Running=False,Pid=0,Status='exited')
        unit.update(MainPID=0,ActiveState='inactive')
        self.assertEqual(a.a1_disposition(actual,unit,None),'BLOCKED_A1_TERMINAL_RECEIPT_MISSING')

    def test_oom_and_failure_never_grant_full_retry(self):
        actual,unit = facts();actual['State']['OOMKilled'] = True
        self.assertEqual(a.a1_disposition(actual,unit,None),'BLOCKED_A1_UNSAFE_NO_NEW_START')
        actual['State'].update(OOMKilled=False,Running=False,Pid=0,ExitCode=1,Status='exited')
        self.assertEqual(a.a1_disposition(actual,unit,None),'BLOCKED_A1_FAILED_NO_NEW_START')

    def test_reported_release_requires_fresh_predecessor_authentication(self):
        actual,unit = facts();actual['State'].update(Running=False,Pid=0,Status='exited')
        unit.update(MainPID=0,ActiveState='inactive')
        completed = dict(status='COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS',failure=None,
            full_starts=1,consumer_released=True,result=dict(manifest_sha256='a'*64))
        self.assertEqual(a.a1_disposition(actual,unit,completed),
            'A1_REPORTED_RELEASE_REQUIRES_PREDECESSOR_AUTHENTICATION')
        for key,value in [('failure',{'reason':'failed'}),('full_starts',0),
                          ('consumer_released',False),('result',None)]:
            bad = deepcopy(completed);bad[key] = value
            self.assertEqual(a.a1_disposition(actual,unit,bad),'BLOCKED_A1_NOT_RELEASED')

    def test_generated_truthy_flags_do_not_pass_actual_state(self):
        actual,unit = facts();actual['State']['Running'] = 'true'
        with self.assertRaises(f.Refused):a.a1_disposition(actual,unit,None)


if __name__ == '__main__':
    unittest.main()
