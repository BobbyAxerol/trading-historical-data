"""Tiny stdlib-only fake receipts/transport; NOT a real Parquet/source audit."""
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_precision_resume import review_completed_prefix, continue_verified_prefix
from collectors.okx.numeric_archive import sha
from tests.test_okx_nonbook_archive import TRADE


class PrecisionResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name);self.keys = [f'{n:064x}' for n in range(248)]
        self.plan = dict(pilot_file_keys=self.keys[:8], files=[dict(logical_file_key=k,
            filename=k+'.zip', module='1', inst_type='SWAP', scope='ETH-USDT', bucket_ms=1)
            for k in self.keys])
        blobs = self.root/'download/blobs';blobs.mkdir(parents=True)
        self.raw_sha = hashlib.sha256(b'raw').hexdigest();(blobs/(self.raw_sha+'.zip')).write_bytes(b'raw')
        refs = []
        for item in self.plan['files'][:87]:
            relative = 'numeric-recovery-v2/'+item['logical_file_key'];folder = self.root/relative
            folder.mkdir(parents=True);(folder/'events.sqlite').write_bytes(b'ledger')
            (folder/'part-0.parquet').write_bytes(b'fake-part-not-parquet')
            report = dict(status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE', source=dict(item,content_sha256=self.raw_sha),
                profile=asdict(TRADE), profile_sha256=TRADE.sha256,
                members=[dict(crc_eof_checked=True)], consumer_released=False, raw_deleted=0,
                raw_sha256=self.raw_sha, private_ledger_bytes=6, private_ledger_sha256=sha(folder/'events.sqlite'),
                selected_rows=1, same_value_duplicate_rows=0, conflicting_revision_rows=0,
                parts=[dict(path='part-0.parquet',bytes=(folder/'part-0.parquet').stat().st_size,
                            sha256=sha(folder/'part-0.parquet'),rows=1)])
            (folder/'candidate.json').write_text(json.dumps(report))
            refs.append(dict(logical_file_key=item['logical_file_key'],candidate_relative=relative,reused=False,
                report_sha256=sha(folder/'candidate.json'),rows=1,parts=1,duplicates=0,conflicting_revisions=0))
        self.refs = refs
        checkpoint = self.root/'recovery-r2-checkpoint.json'
        checkpoint.write_text(json.dumps(dict(status='PRIVATE_FILES_COMMITTED',files=refs)))
        proofs=[]
        for key in self.keys[:8]:
            path = self.root/('overlap-'+key+'.json');path.write_text('{}')
            proofs.append(dict(logical_file_key=key,overlap_sha256=sha(path)))
        qualified = self.root/'recovery-r2-qualification.json'
        qualified.write_text(json.dumps(dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS',
            numeric=refs[:8],proofs=proofs,consumer_released=False,raw_deleted=0)))
        self.pins = dict(checkpoint_sha256=sha(checkpoint),qualification_sha256=sha(qualified))
        self.original = {p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
        self.captures = [];self.fail = False
        outer = self
        class Ledger:
            def summary(self): return dict(http_attempts=96,raw_deleted=0,consumer_released=False)
            def capture(self,key,url,*,opener):
                outer.captures.append(key)
                return dict(path='blobs/'+outer.raw_sha+'.zip',content_sha256=outer.raw_sha)
        self.ledger = Ledger()

    def review(self, **options):
        return review_completed_prefix(self.root,self.plan,guard=lambda:None,**dict(self.pins,**options))

    def encode(self, raw, item, output, profile, **kw):
        output.mkdir()
        if self.fail:
            (output/'part.partial').write_bytes(b'KEEP')
            raise QualificationError('FIXTURE_NUMERIC_FAILURE')
        self.assertEqual(kw['numeric_profile'],NONBOOK_NUMERIC_PROFILE)
        report = dict(selected_rows=1,parts=[{}],same_value_duplicate_rows=0,conflicting_revision_rows=0)
        (output/'candidate.json').write_text(json.dumps(report));return report

    def resume(self, review):
        return continue_verified_prefix(self.root,self.plan,review,self.ledger,{k:k for k in self.keys},
            opener=object(),guard=lambda *args:None,encoder=self.encode,emit=lambda x:None,now=lambda:1)

    def test_complete_review_hashes_all_inputs_is_read_only_not_authority(self):
        result = self.review()
        self.assertEqual(len(result['files']),87)
        self.assertFalse(result['execution_approved'])
        self.assertGreater(result['read_charged_bytes'],sum(len(v) for v in self.original.values()))
        self.assertEqual({p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()},self.original)

    def test_wrong_pin_or_mutation_never_adopts_complete_or_partial(self):
        with self.assertRaisesRegex(QualificationError,'RECEIPT_PIN'):
            self.review(checkpoint_sha256='0'*64)
        part = self.root/self.refs[30]['candidate_relative']/'part-0.parquet'
        part.write_bytes(b'corrupt')
        with self.assertRaises(QualificationError): self.review()
        self.assertFalse((self.root/'numeric-recovery-v3').exists())

    def test_read_cap_and_complete_prefix_count_refused(self):
        with self.assertRaisesRegex(QualificationError,'READ_CAP'): self.review(read_cap=1)
        with self.assertRaisesRegex(QualificationError,'SCOPE_CAP'): self.review(expected_files=86)

    def test_resume_skips_all87_and_keeps_old_files_byte_identical(self):
        result = self.resume(self.review())
        self.assertEqual(self.captures,self.keys[87:])
        self.assertEqual(len(result),248)
        self.assertTrue(all(r['reused'] for r in result[:87]))
        self.assertEqual({p:p.read_bytes() for p in self.original},self.original)
        with self.assertRaises(FileExistsError): self.resume(self.review())
        self.assertEqual(len(self.captures),161)

    def test_failure_keeps87_checkpoint_and_partial_no_automatic_next_file(self):
        reviewed = self.review();self.fail=True
        with self.assertRaisesRegex(QualificationError,'FIXTURE_NUMERIC_FAILURE'): self.resume(reviewed)
        checkpoint=json.loads((self.root/'recovery-r3-checkpoint.json').read_bytes())
        self.assertEqual(len(checkpoint['files']),87)
        self.assertEqual(self.captures,self.keys[87:88])
        self.assertEqual((self.root/'numeric-recovery-v3'/self.keys[87]/'part.partial').read_bytes(),b'KEEP')
        self.assertEqual({p:p.read_bytes() for p in self.original},self.original)

    def test_missing_qualification_or_wrong_prefix_stops_before_io(self):
        reviewed = self.review();reviewed['files'] = reviewed['files'][::-1]
        with self.assertRaisesRegex(QualificationError,'REVIEW_REQUIRED'): self.resume(reviewed)
        self.assertEqual(self.captures,[])
        self.assertFalse((self.root/'numeric-recovery-v3').exists())
