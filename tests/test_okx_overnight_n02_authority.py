"""Tiny pure conditional-phase fixtures, never runtime activation evidence."""
import copy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import authority as a,n02_authority as n


class N02AuthorityTests(unittest.TestCase):
    def fixture(self):
        now=a.ACTIVATED+1000;activation=a.activation_document(inputs={'synthetic':True},now=now)
        ready=dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE',files=248,consumer_released=False,
            observed=dict(status='N01_CLEAN_EXIT_VERIFY248_NEXT',finished_epoch=now-1),
            result_sha256='a'*64,checkpoint_sha256='b'*64)
        phase=n.phase_activation(activation,ready,now=now,cpu_debit=200,read_debit=1000,metadata_debit=16*1024**2)
        reg=dict(phase='N02',caps=a.CAPS['N02'],attempt='a1',phase_activation_sha256=n.digest(phase),
            phase_started_epoch=phase['phase_started_epoch'],deadline_epoch=phase['deadline_epoch'],
            readiness=ready,cpu_seconds_debit=200,read_bytes_debit=1000,metadata_output_bytes_debit=16*1024**2,
            prior_attempts=[])
        return now,activation,ready,phase,reg

    def test_exact_phase_and_initial_registration(self):
        now,activation,ready,phase,reg=self.fixture()
        self.assertEqual(n.validate_phase(phase,activation,ready,now=now+1),now+10800)
        self.assertEqual(n.validate_registration(reg,phase,activation,ready,now=now+1),now+10800)
        self.assertFalse(phase['prior_budgets_reset']);self.assertFalse(phase['consumer_released'])

    def test_running_partial_future_terminal_or_unpinned_result_refused(self):
        now,activation,ready,phase,reg=self.fixture()
        for field,value in [('status','WAIT_248_AND_ACTUAL_CLEAN_EXIT'),('files',247),('result_sha256','')]:
            changed=dict(ready,**{field:value})
            with self.assertRaises(QualificationError):
                n.phase_activation(activation,changed,now=now,cpu_debit=0,read_debit=0,metadata_debit=0)
        changed=copy.deepcopy(ready);changed['observed']['finished_epoch']=now+1
        with self.assertRaises(QualificationError):
            n.phase_activation(activation,changed,now=now,cpu_debit=0,read_debit=0,metadata_debit=0)

    def test_near_global_deadline_cannot_grant_later_clock(self):
        now,activation,ready,phase,reg=self.fixture();now=a.DEADLINE-100
        phase=n.phase_activation(activation,ready,now=now,cpu_debit=200,read_debit=1000,metadata_debit=16*1024**2)
        self.assertEqual(phase['deadline_epoch'],a.DEADLINE)
        with self.assertRaises(QualificationError):n.validate_phase(phase,activation,ready,now=a.DEADLINE-59)

    def test_caps_phase_start_and_debits_cannot_drift(self):
        now,activation,ready,phase,reg=self.fixture()
        for field,value in [('phase_started_epoch',now+10),('deadline_epoch',now+20000),
            ('initial_cpu_seconds_debit',0),('caps',dict(a.CAPS['N02'],cpus=3))]:
            changed=copy.deepcopy(phase);changed[field]=value
            with self.assertRaises(QualificationError):
                n.validate_registration(reg,changed,activation,ready,now=now+1)
        for field in ('cpu_seconds_debit','read_bytes_debit','metadata_output_bytes_debit'):
            changed=dict(reg,**{field:0})
            with self.assertRaises(QualificationError):n.validate_registration(changed,phase,activation,ready,now=now+1)

    def test_retry_retains_same_clock_and_requires_actual_review(self):
        now,activation,ready,phase,reg=self.fixture();reg['attempt']='a2'
        with self.assertRaises(QualificationError):n.validate_registration(reg,phase,activation,ready,now=now+1)
        reg.update(cpu_seconds_debit=300,prior_attempts=[dict(attempt='a1',terminal_verified=True,
            technical_allowlist_reviewed=True)])
        self.assertEqual(n.validate_registration(reg,phase,activation,ready,now=now+1),phase['deadline_epoch'])
        reg['phase_started_epoch']=now+1
        with self.assertRaises(QualificationError):n.validate_registration(reg,phase,activation,ready,now=now+1)


if __name__=='__main__':unittest.main()
