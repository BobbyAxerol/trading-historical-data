"""Offline T1-r2 fixtures: no provider GET, container or production writes."""
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.core30 import ArchiveError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_deadline import APPROVED_AMENDMENT,APPROVED_R2_AMENDMENT,amendment_sha
from collectors.okx.nonbook_recovery import PINS
from collectors.okx.nonbook_resume import EVIDENCE_FIELDS,evidence_sha,require_retry_authority,continue_files
from collectors.okx.nonbook_r2 import R1_PINS,validate_r1_chain,recovery_cmd,r2_evidence_sha,RecoveryMonitor
from tests import test_okx_nonbook_resume as resume_fixtures


class R2AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.actual={k:None for k in EVIDENCE_FIELDS}
        self.actual.update(deadline_epoch=APPROVED_AMENDMENT['original_deadline_epoch'],
            new_numeric_relative='numeric-recovery-v2',cpu_seconds_charged=413,
            http_attempts_charged=14,response_bytes_charged=22808391,r1_receipt_pins=dict(R1_PINS))
        self.old=dict(deadline_epoch=self.actual['deadline_epoch'])
        self.reg=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R2',deadline_epoch=1794481200,
            original_deadline_epoch=self.old['deadline_epoch'],deadline_amendment=dict(APPROVED_R2_AMENDMENT),
            deadline_amendment_sha256=amendment_sha(APPROVED_R2_AMENDMENT),prior_cpu_seconds_charged=413,
            r1_receipt_pins=dict(R1_PINS),review_evidence_sha256=APPROVED_R2_AMENDMENT['review_evidence_sha256'],
            old_budgets_reset=False,raw_deleted=0)
    def check(self,reg=None,actual=None,now=1794474600):
        # The real bounded review is pinned, not copied into a synthetic fixture.
        # Substitute its opaque digest only for this exact fixture; mutations
        # still compute a different digest and cannot inherit the approval.
        fixture=r2_evidence_sha(self.actual)
        def identity(value):
            digest=r2_evidence_sha(value)
            return APPROVED_R2_AMENDMENT['review_evidence_sha256'] if digest==fixture else digest
        with patch('collectors.okx.nonbook_r2.r2_evidence_sha',side_effect=identity):
            require_retry_authority(reg or self.reg,self.old,actual or self.actual,now=now)
    def test_accepts_only_same_remaining_costs_and_exact_prior_pins(self):
        self.check()
        for key,value in (('status','OWNER_APPROVED_ONE_RETRY_T1_R3'),('prior_cpu_seconds_charged',220),
                ('deadline_epoch',1794481201),('r1_receipt_pins',{}),('old_budgets_reset',True),
                ('raw_deleted',1),('review_evidence_sha256','f'*64)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                self.check(dict(self.reg,**{key:value}))
    def test_expired_or_changed_review_cannot_be_refunded(self):
        with self.assertRaises(QualificationError):self.check(now=1794481141)
        for key,value in (('cpu_seconds_charged',0),('http_attempts_charged',0),
                          ('response_bytes_charged',0),('new_numeric_relative','numeric-recovery-v1')):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                self.check(actual=dict(self.actual,**{key:value}))
        with self.assertRaises(QualificationError):
            self.check(dict(self.reg,deadline_amendment=dict(APPROVED_AMENDMENT),
                deadline_amendment_sha256=amendment_sha(APPROVED_AMENDMENT),deadline_epoch=1794474000),now=1794471000)
        with self.assertRaises(QualificationError):
            self.check(actual=dict(self.actual,reviewed_overlaps=['CHANGED_OPAQUE_EVIDENCE']))
    def test_only_terminal_r1_with_exact_frozen_command_and_failed_prefix(self):
        base=dict(self.actual,cpu_seconds_charged=220,reusable_candidates=[dict(logical_file_key='a'*64)])
        reg=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R1',image='fixture-image',
            source_zip_sha256=R1_PINS['recovery-r1-source.zip'],deadline_amendment=dict(APPROVED_AMENDMENT),
            deadline_amendment_sha256=R1_PINS['recovery-r1-deadline-amendment.json'],
            prior_cpu_seconds_charged=220,original_receipt_pins=dict(PINS),old_budgets_reset=False,raw_deleted=0,
            review_evidence_sha256=evidence_sha(dict(base,new_numeric_relative='numeric-recovery-v1')))
        failure=dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',reason='T1_FRESH_MONITOR',completed_files=5,
            raw_deleted=0,consumer_released=False,total_cpu_seconds_charged=412.503566)
        checkpoint=dict(status='PRIVATE_FILES_COMMITTED',files=[dict(base['reusable_candidates'][0],reused=True)])
        observation=dict(container_id='9e6bd235fa490f4ee43365adc838008210de1597d8f3e125014aa7a390a80385',
            running=False,exit_code=1,oom_killed=False,restart='no',image=reg['image'],cpu_nanos=2000000000,
            memory=2147483648,memory_swap=2147483648,pids=128,user='1000:1000',readonly_rootfs=True,
            cap_drop=['ALL'],security_opt=['no-new-privileges'],entrypoint=['python'],
            cmd_sha256=hashlib.sha256(encoded(recovery_cmd('r1',reg['source_zip_sha256']))).hexdigest())
        validate_r1_chain(reg,failure,checkpoint,observation,base)
        for key,value in (('running',True),('exit_code',0),('memory',4*1024**3),('cmd_sha256','f'*64)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                validate_r1_chain(reg,failure,checkpoint,dict(observation,**{key:value}),base)
        with self.assertRaises(QualificationError):
            validate_r1_chain(reg,dict(failure,total_cpu_seconds_charged=414),checkpoint,observation,base)
        with self.assertRaises(QualificationError):
            validate_r1_chain(reg,failure,dict(checkpoint,files=[]),observation,base)
    def test_only_two_explicit_source_entrypoints(self):
        self.assertNotEqual(recovery_cmd('r1','a'*64),recovery_cmd('r2','a'*64))
        with self.assertRaises(QualificationError):recovery_cmd('r3','a'*64)


class R2MonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'monitor.json';self.epoch=1794471000;self.elapsed=0
        self.events=[];self.hard_calls=[];self.forward=[]
    def state(self,healthy):
        self.path.write_text(json.dumps(dict(status='pass',updated_at=dt.datetime.fromtimestamp(
            self.epoch+self.elapsed,dt.timezone.utc).isoformat(),blocked_checks=[] if healthy else ['expected_heartbeats'],
            webhook={'secret':'MUST_NOT_EMIT'})))
    def guard(self,hard=None,sleep=None):
        return RecoveryMonitor(self.path,hard or (lambda force:self.hard_calls.append((self.elapsed,force))),
            self.events.append,clock=lambda:self.epoch+self.elapsed,monotonic=lambda:self.elapsed,
            sleep=sleep or self.sleep)
    def sleep(self,seconds):
        self.assertFalse(self.forward);self.elapsed+=seconds
    def test_blocks_forward_work_then_recovers_same_live_guard(self):
        self.state(False)
        def sleep(seconds):
            self.sleep(seconds)
            if self.elapsed>=20:self.state(True)
        guard=self.guard(sleep=sleep);guard.check();self.forward.append('ONLY_AFTER_RECOVERY')
        self.assertEqual(self.elapsed,20)
        self.assertEqual([e['event'] for e in self.events],['MONITOR_PAUSED','MONITOR_RECOVERED'])
        self.assertGreaterEqual(len(self.hard_calls),4)
        self.assertNotIn('MUST_NOT_EMIT',json.dumps(self.events))
    def test_persistent_monitor_failure_stops_at_300_without_forward_work(self):
        self.state(False)
        with self.assertRaisesRegex(ArchiveError,'monitor blocked for300s'):self.guard().check()
        self.assertEqual(self.elapsed,300);self.assertFalse(self.forward)
        self.assertEqual(self.events[-1]['event'],'MONITOR_TIMEOUT')
    def test_hard_budget_interrupts_wait_before_recovery(self):
        self.state(False)
        def hard(force):
            if self.elapsed>=20:raise QualificationError('CPU_OR_ABSOLUTE_DEADLINE')
        with self.assertRaisesRegex(QualificationError,'CPU_OR_ABSOLUTE_DEADLINE'):self.guard(hard=hard).check()
        self.assertEqual(self.elapsed,20);self.assertFalse(self.forward)
    def test_forced_check_does_not_cache_a_failed_health_sample(self):
        self.state(True);guard=self.guard();guard.check();self.state(False)
        def hard(force):raise QualificationError('HARD_CHECK_STILL_REQUIRED')
        guard.hard_guard=hard
        with self.assertRaisesRegex(QualificationError,'HARD_CHECK'):guard.check(True)


class R2FlowTests(unittest.TestCase):
    encode=resume_fixtures.ResumeTests.encode
    crosscheck=resume_fixtures.ResumeTests.crosscheck
    def test_separate_namespace_retains_old_partial_and_qualifies_before_bulk(self):
        resume_fixtures.ResumeTests.setUp(self);self.review['new_numeric_relative']='numeric-recovery-v2'
        (self.root/'recovery-r1-checkpoint.json').write_bytes(b'IMMUTABLE R1 CHECKPOINT')
        outer=self
        class Ledger:
            def capture(self,key,url,**kwargs):
                if key not in outer.keys[:8]:outer.assertTrue((outer.root/'recovery-r2-qualification.json').exists())
                outer.calls.append(key);return dict(path='blobs/fixture.zip',content_sha256='e'*64)
            def summary(self):return dict(http_attempts=14,raw_deleted=0,consumer_released=False)
        refs=continue_files(self.root,self.plan,self.review,Ledger(),{k:k for k in self.keys},
            opener=object(),guard=lambda *args:None,encoder=self.encode,crosscheck=self.crosscheck,
            select_sample=lambda *args,**kwargs:{},now=lambda:1,emit=lambda text:None,attempt='r2')
        self.assertEqual(len(refs),248);self.assertEqual(self.calls,self.keys[5:]);self.assertEqual(self.checks,self.keys[6:8])
        self.assertEqual((self.root/'recovery-r1-checkpoint.json').read_bytes(),b'IMMUTABLE R1 CHECKPOINT')
        self.assertTrue((self.root/'recovery-r2-checkpoint.json').is_file())
        self.assertEqual((self.old/'partial.parquet').read_bytes(),b'KEEP FAILED PARTIAL')
        self.assertTrue(all(r['candidate_relative'].startswith('numeric-recovery-v2/') for r in refs[5:]))


if __name__=='__main__':unittest.main()
