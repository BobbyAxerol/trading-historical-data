"""Pure synthetic one-clock gates; not an A1 run or a publication grant."""
import copy
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tools.okx_overnight import authority as a,n03_authority as n
from tests import test_okx_overnight_n03_projection as fixture


class N03AuthorityTests(unittest.TestCase):
    def inputs(self):
        builder=fixture.N03ProjectionTests();reg,candidate,result=builder.fixture()
        reg.update(phase_started_epoch=a.ACTIVATED+100,deadline_epoch=a.ACTIVATED+10900)
        args=builder.arguments(reg,candidate,result)
        args['completion']['terminal'].update(started_epoch=a.ACTIVATED+200,finished_epoch=a.ACTIVATED+1000)
        return a.activation_document(inputs={},now=a.ACTIVATED+1),dict(
            completion_bytes=encoded(args['completion']),result_bytes=args['result_bytes'],
            candidate_bytes=args['candidate_bytes'],registration_bytes=args['registration_bytes'])

    def phase(self,*,now=None):
        owner,inputs=self.inputs();now=a.ACTIVATED+1200 if now is None else now
        return owner,inputs,n.phase_activation(owner,**inputs,now=now,cpu_debit=180,
            read_debit=64*n.MIB,metadata_debit=128*n.MIB)

    def registration(self,phase):
        return dict(phase='N03',attempt='a1',caps=phase['caps'],phase_activation_sha256=n.digest(encoded(phase)),
            phase_started_epoch=phase['phase_started_epoch'],deadline_epoch=phase['deadline_epoch'],n02=phase['n02'],
            cpu_seconds_debit=180,read_bytes_debit=64*n.MIB,metadata_output_bytes_debit=128*n.MIB,
            prior_attempts=[],consumer_released=False,network_requests=0,raw_deleted=0,prior_budgets_reset=False)

    def test_full_a1_chain_derives_one_thirty_minute_clock_and_separate_caps(self):
        owner,inputs,phase=self.phase();self.assertEqual(phase['deadline_epoch'],a.ACTIVATED+3000)
        self.assertEqual(phase['caps'],a.CAPS['N03']);self.assertEqual(phase['n02']['completion_sha256'],n.digest(inputs['completion_bytes']))
        n.validate_phase(phase,owner,**inputs,now=a.ACTIVATED+1250)
        self.assertFalse(phase['consumer_released']);self.assertFalse(phase['prior_budgets_reset'])

    def test_global_absolute_deadline_is_never_extended_by_late_phase_start(self):
        _,_,phase=self.phase(now=a.DEADLINE-300)
        self.assertEqual(phase['deadline_epoch'],a.DEADLINE)

    def test_changed_completion_payload_or_partial_progress_cannot_activate(self):
        owner,inputs=self.inputs()
        for key in inputs:
            changed=dict(inputs);changed[key]+=b'\n'
            with self.subTest(key=key),self.assertRaises(QualificationError):
                n.phase_activation(owner,**changed,now=a.ACTIVATED+1200,cpu_debit=180,read_debit=1,metadata_debit=1)

    def test_phase_clock_cap_and_input_pin_cannot_be_renewed_at_retry(self):
        owner,inputs,phase=self.phase()
        for key,value in (('deadline_epoch',phase['deadline_epoch']+1),('phase_started_epoch',phase['phase_started_epoch']+1),
            ('initial_cpu_seconds_debit',True),('caps',dict(phase['caps'],cpus=2))):
            changed=copy.deepcopy(phase);changed[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                n.validate_phase(changed,owner,**inputs,now=a.ACTIVATED+1300)
        with self.assertRaises(QualificationError):n.validate_phase(phase,owner,**inputs,now=phase['deadline_epoch']-59)

    def test_registration_cannot_reset_tests_or_prior_attempt_costs(self):
        _,_,phase=self.phase();reg=self.registration(phase)
        n.validate_registration(reg,phase,phase_sha256=n.digest(encoded(phase)),now=a.ACTIVATED+1300)
        for changes in (dict(cpu_seconds_debit=0),dict(read_bytes_debit=0),dict(prior_budgets_reset=True),
            dict(network_requests=1),dict(consumer_released=True),dict(attempt='a3')):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                n.validate_registration(dict(reg,**changes),phase,phase_sha256=n.digest(encoded(phase)),now=a.ACTIVATED+1300)

    def test_one_corrective_retry_requires_clean_settled_accounting_before_publication(self):
        _,_,phase=self.phase();reg=self.registration(phase);reg['attempt']='a2'
        prior=dict(attempt='a1',terminal_verified=True,accounting_complete=True,technical_allowlist_reviewed=True,manifest_changed=False)
        reg['prior_attempts']=[prior]
        n.validate_registration(reg,phase,phase_sha256=n.digest(encoded(phase)),now=a.ACTIVATED+1300)
        for key,value in (('terminal_verified',False),('accounting_complete',False),
            ('technical_allowlist_reviewed',False),('manifest_changed',True)):
            changed=copy.deepcopy(reg);changed['prior_attempts'][0][key]=value
            with self.assertRaises(QualificationError):
                n.validate_registration(changed,phase,phase_sha256=n.digest(encoded(phase)),now=a.ACTIVATED+1300)


if __name__=='__main__':unittest.main()
