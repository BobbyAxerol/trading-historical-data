"""Generated terminal-proof refusals; never a market retry or ledger write."""
import copy
import hashlib
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4pin_failed_closeout as close

class CloseoutProof(unittest.TestCase):
    def facts(self):
        actual=dict(Id=close.CID,RestartCount=0,State=dict(Status='exited',ExitCode=1,
            Pid=0,Running=False,OOMKilled=False,Error=''))
        units={u:dict(MainPID='0',ActiveState='failed',NRestarts='0',Result='exit-code')
            for u in close.UNITS}
        reg=dict(source_zip_sha256=close.SOURCE,cycle_sha256=close.CYCLE,
            daily_work_token=close.WORK,finite_token=close.a.WORKER_TOKEN)
        progress=dict(source_zip_sha256=close.SOURCE,container_id=close.CID,
            registration_sha256=hashlib.sha256(b'generated-registration').hexdigest())
        return actual,units,reg,progress

    def verify(self,values):
        with patch.object(close,'read',return_value=b'generated-registration'):
            return close.terminal(*values)

    def test_exact_nonzero_clean_terminal_is_failure_not_commissioning(self):
        value=self.verify(self.facts())
        self.assertEqual(value['container_id'],close.CID)
        self.assertEqual(value['state']['ExitCode'],1)

    def test_live_oom_wrong_exit_or_restart_is_not_exact_closeout(self):
        for change in (dict(Running=True),dict(Pid=7),dict(OOMKilled=True),dict(ExitCode=0),dict(Error='unknown')):
            values=self.facts();values[0]['State'].update(change)
            with self.assertRaises(AssertionError):self.verify(values)
        values=self.facts();values[0]['RestartCount']=1
        with self.assertRaises(AssertionError):self.verify(values)

    def test_other_container_or_source_refused(self):
        for field in ('Id',):
            values=self.facts();values[0][field]='a'*64
            with self.assertRaises(AssertionError):self.verify(values)
        for index in (2,3):
            values=self.facts();values[index]['source_zip_sha256']='b'*64
            with self.assertRaises(AssertionError):self.verify(values)

    def test_live_or_other_controller_refused(self):
        values=self.facts();values[1][close.UNITS[0]]['MainPID']='123'
        with self.assertRaises(AssertionError):self.verify(values)
        values=self.facts();values[1]['other.service']=values[1].pop(close.UNITS[0])
        with self.assertRaises(AssertionError):self.verify(values)

    def test_other_cycle_or_financial_identity_refused(self):
        for field in ('cycle_sha256','daily_work_token','finite_token'):
            values=self.facts();values[2][field]='b'*64
            with self.assertRaises(AssertionError):self.verify(values)

    def test_progress_must_authenticate_exact_registration_bytes(self):
        values=self.facts();values[3]['registration_sha256']='c'*64
        with self.assertRaises(AssertionError):self.verify(values)
