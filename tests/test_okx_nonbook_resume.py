import copy
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_resume import continue_files,evidence_sha,require_retry_authority,EVIDENCE_FIELDS


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
        self.keys=[f'{n:064x}' for n in range(248)]
        self.plan=dict(pilot_file_keys=self.keys[:8],files=[dict(logical_file_key=k,module='1',
            inst_type='SWAP',scope='ETH-USDT',bucket_ms=1,filename=k) for k in self.keys])
        self.review={k:None for k in EVIDENCE_FIELDS}
        self.review.update(original_receipt_pins={'fixture':'a'*64},observed_ledger_sha256='b'*64,
            reusable_candidates=[dict(logical_file_key=k,candidate_relative='numeric/'+k,
                report_sha256='c'*64,rows=1,parts=1,duplicates=0,conflicting_revisions=0) for k in self.keys[:5]],
            reviewed_overlaps=[dict(logical_file_key=k,proof_sha256='d'*64,
                sample_membership_verified=True,review_basis='NEWLY_REVIEWED') for k in self.keys[:6]],
            redo_file_key=self.keys[5],new_numeric_relative='numeric-recovery-v1',cpu_seconds_charged=220,
            http_attempts_charged=14,response_bytes_charged=22808391,deadline_epoch=1000,
            deadline_expired=False,wall_seconds_remaining=100)
        self.calls=[];self.checks=[];self.conflict=False;self.fail_encode=False;self.fail_rest=False
        self.old=self.root/'numeric'/self.keys[5];self.old.mkdir(parents=True)
        (self.old/'partial.parquet').write_bytes(b'KEEP FAILED PARTIAL')
        (self.root/'capture-checkpoint.json').write_bytes(b'KEEP ORIGINAL CHECKPOINT')
        outer=self
        class Ledger:
            def capture(self,key,url,*,opener):
                if key not in outer.keys[:8]:
                    outer.assertTrue((outer.root/'recovery-r1-qualification.json').exists())
                outer.calls.append(key)
                return dict(path='blobs/fixture.zip',content_sha256='e'*64)
            def summary(self):return dict(http_attempts=14,raw_deleted=0,consumer_released=False)
        self.ledger=Ledger()
    def encode(self,raw,item,output,profile,**kwargs):
        if self.fail_encode:raise QualificationError('FIXTURE_ENCODE_FAILURE')
        self.assertGreater(kwargs['output_cap'],16*1024**2)
        output.mkdir(parents=True,exist_ok=False)
        report=dict(selected_rows=1,parts=[dict(rows=1)],same_value_duplicate_rows=0,
            conflicting_revision_rows=int(self.conflict))
        (output/'candidate.json').write_text(json.dumps(report));return report
    def crosscheck(self,root,item,sample,ledger,**kwargs):
        if self.fail_rest:raise QualificationError('FIXTURE_REST_FAILURE')
        key=item['logical_file_key'];self.checks.append(key)
        (root/f'overlap-{key}.json').write_text('{}')
    def run_files(self):
        return continue_files(self.root,self.plan,self.review,self.ledger,{k:k for k in self.keys},
            opener=object(),guard=lambda *args:None,encoder=self.encode,crosscheck=self.crosscheck,
            select_sample=lambda *args,**kwargs:{},now=lambda:1,emit=lambda text:None)
    def authority(self):
        return dict(status='OWNER_APPROVED_ONE_RETRY_T1_R1',deadline_epoch=1000,prior_cpu_seconds_charged=220,
            review_evidence_sha256=evidence_sha(self.review),old_budgets_reset=False,raw_deleted=0)
    def test_evidence_signature_pins_costs_but_not_elapsed_wall(self):
        other=copy.deepcopy(self.review);other['wall_seconds_remaining']=90
        self.assertEqual(evidence_sha(other),evidence_sha(self.review))
        other['http_attempts_charged']=0
        self.assertNotEqual(evidence_sha(other),evidence_sha(self.review))
    def test_authority_requires_exact_deadline_costs_and_review(self):
        grant=self.authority();require_retry_authority(grant,dict(deadline_epoch=1000),self.review,now=900)
        for key,value in (('deadline_epoch',1100),('prior_cpu_seconds_charged',0),('old_budgets_reset',True),
                          ('status','PENDING'),('review_evidence_sha256','f'*64)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                require_retry_authority(dict(grant,**{key:value}),dict(deadline_epoch=1000),self.review,now=900)
        with self.assertRaises(QualificationError):
            require_retry_authority(grant,dict(deadline_epoch=1000),self.review,now=941)
    def test_reuses_five_and_six_proofs_then_qualifies_before_all_bulk(self):
        refs=self.run_files();self.assertEqual(len(refs),248)
        self.assertEqual(self.calls,self.keys[5:]);self.assertEqual(self.checks,self.keys[6:8])
        self.assertTrue(all(r['reused'] for r in refs[:5]))
        self.assertTrue(all(not r['reused'] for r in refs[5:]))
        qualification=json.loads((self.root/'recovery-r1-qualification.json').read_text())
        self.assertEqual(len(qualification['numeric']),8);self.assertEqual(len(qualification['proofs']),8)
        self.assertEqual((self.old/'partial.parquet').read_bytes(),b'KEEP FAILED PARTIAL')
        self.assertEqual((self.root/'capture-checkpoint.json').read_bytes(),b'KEEP ORIGINAL CHECKPOINT')
    def test_failed_encode_never_opens_bulk_or_accepts_partial(self):
        self.fail_encode=True
        with self.assertRaises(QualificationError):self.run_files()
        self.assertEqual(self.calls,self.keys[5:6]);self.assertEqual(self.checks,[])
        self.assertFalse((self.root/'recovery-r1-qualification.json').exists())
        self.assertEqual(len(json.loads((self.root/'recovery-r1-checkpoint.json').read_text())['files']),5)
    def test_missing_new_rest_proof_stops_before_bulk(self):
        self.fail_rest=True
        with self.assertRaises(QualificationError):self.run_files()
        self.assertEqual(self.calls,self.keys[5:7]);self.assertFalse((self.root/'recovery-r1-qualification.json').exists())
    def test_conflicting_pilot_not_bulk_qualified(self):
        self.conflict=True
        with self.assertRaisesRegex(QualificationError,'ALL_EIGHT'):self.run_files()
        self.assertEqual(self.calls,self.keys[5:8]);self.assertFalse((self.root/'recovery-r1-qualification.json').exists())
    def test_does_not_overwrite_failed_or_previous_recovery_destination(self):
        (self.root/'numeric-recovery-v1').mkdir()
        with self.assertRaises(FileExistsError):self.run_files()
        self.assertEqual(self.calls,[])
    def test_scope_or_reused_proof_tamper_stops_before_io(self):
        self.review['reviewed_overlaps'][0]['sample_membership_verified']=False
        with self.assertRaises(QualificationError):self.run_files()
        self.assertEqual(self.calls,[]);self.assertFalse((self.root/'numeric-recovery-v1').exists())


if __name__=='__main__':unittest.main()
