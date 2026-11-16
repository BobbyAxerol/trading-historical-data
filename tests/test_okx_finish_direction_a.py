"""Generated control fixtures, NOT actual native/data/user/release proof."""
from copy import deepcopy
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_direction_a as d,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_admission as a2,f_finish_f2_control as c2
from tools.okx_overnight import f_finish_f3_admission as a3
from tests.test_okx_finish_f2_control import registration


def retained():
    state=dict(Status='exited',ExitCode=1,Pid=0,Running=False,OOMKilled=False,
        Dead=False,Paused=False,Restarting=False,Error='',
        StartedAt='2026-11-15T08:28:41.471492527Z',FinishedAt='2026-11-15T19:50:31.372107128Z')
    full=dict(status='A1_COMPLETE_STOP_RETAINED',consumer_released=False,result=None,
        failure=dict(type='OutOfMemoryException',stage='FORWARD_RECONCILIATION'))
    completion=dict(status='COMPLETE_STOP_RETAINED',consumer_released=False,result=None,
        full_starts=1,prior_budgets_reset=False,full_worker=deepcopy(full))
    return [state,deepcopy(d.FAILURE_UNIT),completion,full]


class DirectionATests(unittest.TestCase):
    def test_exact_failure_stays_failed_and_is_never_release_or_retry(self):
        value=d.retained_actual(*retained())
        self.assertEqual(value['a1_disposition'],'BLOCKED_RETAINED')
        self.assertFalse(value['a1_retry_authorized']);self.assertFalse(value['failed_output_accepted'])

    def test_live_unknown_or_changed_actual_state_refused(self):
        for change in (dict(Running=True),dict(Pid=42),dict(Pid=False),dict(ExitCode=0),
            dict(ExitCode=True),dict(OOMKilled=True),dict(Dead=True),dict(Restarting=True),
            dict(Paused=True),dict(Error='unknown'),dict(Status='created'),dict(FinishedAt='changed')):
            args=retained();args[0].update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):d.retained_actual(*args)

    def test_nonterminal_or_unknown_controller_refused(self):
        for change in (dict(MainPID='12'),dict(ActiveState='active'),dict(SubState='running'),
            dict(Result='success'),dict(ExecMainStatus='0')):
            args=retained();args[1].update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):d.retained_actual(*args)

    def test_fake_success_extra_start_or_reset_refused(self):
        for change in (dict(consumer_released=True),dict(status='COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS'),
            dict(full_starts=2),dict(full_starts=True),dict(prior_budgets_reset=True),dict(result={})):
            args=retained();args[2].update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):d.retained_actual(*args)

    def test_missing_or_different_failure_not_adopted(self):
        args=retained();args[2]['full_worker']['failure']['stage']='different'
        with self.assertRaises(QualificationError):d.retained_actual(*args)

    def test_exact_baseline_bytes_only(self):
        raw=b'generated-control-only';pin=hashlib.sha256(raw).hexdigest()
        with patch.object(d.baseline,'PIN',pin):
            self.assertEqual(d.exact_baseline(raw,raw),pin)
            for changed in (raw+b' ',b'',raw.decode()):
                with self.assertRaises(QualificationError):d.exact_baseline(raw,changed)
        with self.assertRaises(QualificationError):d.exact_baseline(raw,raw)

    def test_original_receipt_hash_required_before_semantics(self):
        with patch.object(d.a,'read',return_value=b'{}'),self.assertRaisesRegex(QualificationError,'RECEIPT_BYTES'):
            d.receipts()

    def test_failed_admission_uses_explicit_branch_not_success_projection(self):
        expected=dict(status=d.STATUS,consumer_released=False)
        with (patch.object(a2.a,'observe_a1',return_value=dict(status='BLOCKED_A1_FAILED_NO_NEW_START')),
            patch.object(d,'inspect_predecessor',return_value=expected) as branch,
            patch.object(a2,'authenticated_projection',side_effect=AssertionError('no fake A1 success'))):
            self.assertEqual(a2.inspect_predecessor(),expected);branch.assert_called_once_with()

    def test_registration_preserves_full_worker_gates_and_baseline(self):
        args=registration();args['predecessor']=dict(d.retained_actual(*retained()),
            status=d.STATUS,manifest_sha256=d.baseline.PIN,approval_sha256='a'*64,
            baseline_approval_sha256='b'*64,original_f_baseline_sha256=f.BASELINE)
        value=c2.stage_registration(**args)
        self.assertIs(c2.stage.validate_registration(value,now=f.ACTIVATED+101),value)
        self.assertEqual(value['caps'],c2.stage.CAPS);self.assertFalse(value['consumer_released'])
        for change in (dict(manifest_sha256='b'*64),dict(a1_retry_authorized=True),
            dict(failed_output_accepted=True),dict(approval_sha256=None),dict(a1_disposition='PASS')):
            changed=deepcopy(args);changed['predecessor'].update(change)
            with self.subTest(change=change),self.assertRaises((QualificationError,f.Refused)):
                c2.stage_registration(**changed)

    def test_f3_independent_preimage_never_opens_failed_a1_publication(self):
        facts=d.retained_actual(*retained());reg=dict(predecessor=dict(facts,status=d.STATUS,
            approval_sha256='a'*64,baseline_approval_sha256='b'*64))
        raw=b'generated-baseline';pin=hashlib.sha256(raw).hexdigest()
        with (patch.object(d,'approval',return_value='a'*64),patch.object(d,'inspect_retained',return_value=facts),
            patch.object(d.baseline,'saved',return_value=raw) as read,patch.object(d.baseline,'PIN',pin),
            patch.object(d.baseline,'approval',return_value='b'*64),
            patch.object(a3.a,'document',side_effect=AssertionError('no failed A1 publication'))):
            self.assertEqual(a3.preimage(reg),raw)
            read.assert_called_once_with()

    def test_f3_approval_or_failed_evidence_drift_refused(self):
        reg=dict(predecessor=dict(status=d.STATUS,approval_sha256='a'*64))
        with patch.object(d,'approval',return_value='b'*64),self.assertRaises(QualificationError):a3.preimage(reg)
        with (patch.object(d,'approval',return_value='a'*64),patch.object(d,'inspect_retained',return_value={'unexpected':True}),
            self.assertRaises(QualificationError)):a3.preimage(reg)

    def test_f3_unknown_predecessor_is_not_independent_authority(self):
        for status in (None,'PASS','WAIT_A1_ACTUAL_RUNNING'):
            with self.subTest(status=status),self.assertRaises(QualificationError):
                a3.preimage(dict(predecessor=dict(status=status)))

    def test_budget_still_fits_whole_f2_including_new_preparation(self):
        self.assertEqual(c2.RESERVATION['cpu_millis']+3400000,60000000)
        self.assertLessEqual(60000000,f.STAGES['F2'][0])
        self.assertEqual(f.DEADLINE,1795341038)

    def test_exact_transition_refuses_even_another_unrelated_dataset_change(self):
        import json
        old=dict(updated_at='old',datasets=[dict(dataset_id='binance_daily_matrix',audit_sha256='old'),
            dict(dataset_id='okx_other',unchanged=True)])
        new=deepcopy(old);new['updated_at']='2026-11-16T01:12:41+00:00'
        new['datasets'][0]['audit_sha256']=d.baseline.AUDIT
        original=json.dumps(old).encode();approved=json.dumps(new).encode()
        with (patch.object(f,'BASELINE',hashlib.sha256(original).hexdigest()),
            patch.object(d.baseline,'PIN',hashlib.sha256(approved).hexdigest())):
            self.assertEqual(d.baseline.transition(original,approved),approved)
            new['datasets'][1]['unchanged']=False;changed=json.dumps(new).encode()
            with patch.object(d.baseline,'PIN',hashlib.sha256(changed).hexdigest()),self.assertRaises(QualificationError):
                d.baseline.transition(original,changed)

    def test_f3_refuses_a_different_new_baseline_approval(self):
        facts=d.retained_actual(*retained());reg=dict(predecessor=dict(facts,status=d.STATUS,
            approval_sha256='a'*64,baseline_approval_sha256='b'*64))
        with (patch.object(d,'approval',return_value='a'*64),patch.object(d,'inspect_retained',return_value=facts),
            patch.object(d.baseline,'approval',return_value='c'*64),self.assertRaises(QualificationError)):
            a3.preimage(reg)
