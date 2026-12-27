"""Synthetic clocks/HTTP only. A time grant never refunds old costs."""
import copy
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_deadline import APPROVED_AMENDMENT,APPROVED_R2_AMENDMENT,amendment_sha,effective_deadline
from collectors.okx.nonbook_resume import require_retry_authority
from tests import test_okx_nonbook_transport as transport


class AmendmentTests(unittest.TestCase):
    def setUp(self):
        self.grant=copy.deepcopy(APPROVED_AMENDMENT)
        self.old=self.grant['original_deadline_epoch']
        self.now=self.old+100
        self.kw=dict(packet_sha256=self.grant['original_registration_sha256'],
            inventory_sha256=self.grant['inventory_sha256'],now=self.now)

    def test_only_exact_owner_grant_extends_time(self):
        self.assertEqual(effective_deadline(self.old,None,**self.kw),self.old)
        self.assertEqual(effective_deadline(self.old,self.grant,**self.kw),1794474000)
        for key,value in (('deadline_epoch',1794474001),('prior_cpu_seconds_charged',0),
                ('status','PROPOSED'),('total_get',601),('old_budgets_reset',True),
                ('scope_unchanged',False),('extra_retries',1),('raw_deleted',1)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                effective_deadline(self.old,dict(self.grant,**{key:value}),**self.kw)

    def test_wrong_packet_inventory_original_or_expired_grant_rejected(self):
        for changes in (dict(packet_sha256='f'*64),dict(inventory_sha256='f'*64),
                        dict(now=1794474000),dict(now=float('nan'))):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                effective_deadline(self.old,self.grant,**dict(self.kw,**changes))
        with self.assertRaises(QualificationError):
            effective_deadline(self.old+1,self.grant,**self.kw)

    def test_r2_extension_is_new_exact_grant_not_rewritten_r1_or_refunded_cost(self):
        grant=APPROVED_R2_AMENDMENT
        self.assertEqual(amendment_sha(APPROVED_AMENDMENT),grant['previous_deadline_amendment_sha256'])
        self.assertEqual(APPROVED_AMENDMENT['deadline_epoch'],1794474000)
        self.assertEqual(APPROVED_AMENDMENT['prior_cpu_seconds_charged'],220)
        kwargs=dict(self.kw,now=1794474600)
        self.assertEqual(effective_deadline(self.old,grant,**kwargs),1794481200)
        with self.assertRaises(QualificationError):effective_deadline(self.old,self.grant,**kwargs)
        for key,value in (('deadline_epoch',1794481201),('prior_cpu_seconds_charged',220),
                ('previous_deadline_amendment_sha256','f'*64),('r1_failure_sha256','f'*64),
                ('http_attempts_charged',0),('response_bytes_charged',0),('extra_retries',1),
                ('total_get',601),('old_budgets_reset',True)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                effective_deadline(self.old,dict(grant,**{key:value}),**kwargs)
        with self.assertRaises(QualificationError):
            effective_deadline(self.old,grant,**dict(kwargs,now=1794481200))

    def test_recovery_requires_separate_pinned_amendment_and_same_review_costs(self):
        review=dict(deadline_epoch=self.old,deadline_expired=True,cpu_seconds_charged=220,
            http_attempts_charged=14,response_bytes_charged=22808391)
        recovery=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R1',deadline_epoch=1794474000,
            original_deadline_epoch=self.old,deadline_amendment=self.grant,
            deadline_amendment_sha256=amendment_sha(self.grant),prior_cpu_seconds_charged=220,
            review_evidence_sha256=self.grant['review_evidence_sha256'],old_budgets_reset=False,raw_deleted=0)
        with patch('collectors.okx.nonbook_resume.evidence_sha',return_value=self.grant['review_evidence_sha256']):
            require_retry_authority(recovery,dict(deadline_epoch=self.old),review,now=self.now)
            for changes in (dict(deadline_amendment=None),dict(deadline_amendment_sha256='f'*64),
                            dict(original_deadline_epoch=self.old+1),dict(prior_cpu_seconds_charged=0)):
                with self.subTest(changes=changes),self.assertRaises(QualificationError):
                    require_retry_authority(dict(recovery,**changes),dict(deadline_epoch=self.old),review,now=self.now)
            with self.assertRaises(QualificationError):
                require_retry_authority(recovery,dict(deadline_epoch=self.old),dict(review,http_attempts_charged=0),now=self.now)

    def test_r1_cannot_use_r2_time_grant_even_with_a_matching_opaque_review_digest(self):
        grant=APPROVED_R2_AMENDMENT
        review=dict(deadline_epoch=self.old,deadline_expired=True,cpu_seconds_charged=220,
            http_attempts_charged=14,response_bytes_charged=22808391)
        recovery=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R1',deadline_epoch=1794481200,
            original_deadline_epoch=self.old,deadline_amendment=grant,
            deadline_amendment_sha256=amendment_sha(grant),prior_cpu_seconds_charged=220,
            review_evidence_sha256=grant['review_evidence_sha256'],old_budgets_reset=False,raw_deleted=0)
        with patch('collectors.okx.nonbook_resume.evidence_sha',return_value=grant['review_evidence_sha256']):
            with self.assertRaisesRegex(QualificationError,'R1_AMENDMENT_GENERATION'):
                require_retry_authority(recovery,dict(deadline_epoch=self.old),review,now=1794474600)


class TransportAmendmentTests(unittest.TestCase):
    # Reuse synthetic setup/helpers, not all inherited test cases.
    setUp=transport.TransportTests.setUp
    sleep=transport.TransportTests.sleep
    journal=transport.TransportTests.journal
    capture=transport.TransportTests.capture
    def test_time_amendment_keeps_original_binding_and_all_charges(self):
        grant=APPROVED_AMENDMENT;old=grant['original_deadline_epoch']
        self.ticks[0]=old-100
        self.kw.update(packet_sha256=grant['original_registration_sha256'],
            inventory_sha256=grant['inventory_sha256'],deadline_epoch=old)
        with self.journal() as journal:
            self.capture(journal);before=journal.summary()
            binding=journal.db.execute('SELECT binding FROM meta').fetchone()[0]
        self.ticks[0]=old+100
        with self.journal() as journal:
            with self.assertRaisesRegex(QualificationError,'PACKET_DEADLINE'):journal._guard()
        with self.journal(deadline_amendment=grant) as journal:
            self.assertEqual(journal.db.execute('SELECT binding FROM meta').fetchone()[0],binding)
            self.assertEqual(journal.summary(),before)
            self.assertEqual(journal.deadline,1794474000)
            opened=transport.Opener(reply=AssertionError('NO_REPEAT_GET'))
            journal.capture(self.key,'https://static.okx.com/archive/test.zip?SYNTHETIC_SIGNED_QUERY_MUST_NOT_LOG',opener=opened)
            self.assertFalse(opened.calls);self.assertEqual(journal.summary(),before)
            self.ticks[0]=1794474000
            with self.assertRaisesRegex(QualificationError,'PACKET_DEADLINE'):journal._guard()

    def test_r2_time_only_extension_reuses_original_binding_and_captured_raw_after_1600(self):
        grant=APPROVED_R2_AMENDMENT;old=grant['original_deadline_epoch']
        self.ticks[0]=old-100
        self.kw.update(packet_sha256=grant['original_registration_sha256'],
            inventory_sha256=grant['inventory_sha256'],deadline_epoch=old)
        with self.journal() as journal:
            self.capture(journal);before=journal.summary()
            binding=journal.db.execute('SELECT binding FROM meta').fetchone()[0]
        self.ticks[0]=1794474600
        with self.assertRaises(QualificationError):self.journal(deadline_amendment=APPROVED_AMENDMENT)
        with self.journal(deadline_amendment=grant) as journal:
            self.assertEqual(journal.deadline,1794481200)
            self.assertEqual(journal.db.execute('SELECT binding FROM meta').fetchone()[0],binding)
            self.assertEqual(journal.summary(),before)
            opened=transport.Opener(reply=AssertionError('NO_REPEAT_GET'))
            journal.capture(self.key,'https://static.okx.com/archive/test.zip',opener=opened)
            self.assertFalse(opened.calls);self.assertEqual(journal.summary(),before)
            self.ticks[0]=1794481200
            with self.assertRaisesRegex(QualificationError,'PACKET_DEADLINE'):journal._guard()


if __name__=='__main__':unittest.main()
