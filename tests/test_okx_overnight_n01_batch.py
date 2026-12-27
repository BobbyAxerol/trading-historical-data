"""Tiny183-prefix/no-reset continuation fixtures, no real runtime grant."""
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_input import BATCH_STATUS,BATCH_TRANSPORT
from collectors.okx.supplement_plan import END
from tools.okx_overnight.n01_batch import CHECKPOINT_SHA,RAW184_SHA,continue183


class BatchResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.keys=[f'{i:064x}' for i in range(248)]
        self.plan=dict(pilot_file_keys=self.keys[:8],files=[dict(logical_file_key=k,
            module='1',inst_type='SWAP',scope='ETH-USDT') for k in self.keys])
        self.refs=[dict(logical_file_key=k,rows=1,parts=1) for k in self.keys[:183]]
        self.review=dict(status='VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY',
            execution_approved=False,checkpoint_sha256=CHECKPOINT_SHA,files=self.refs)
        self.raw=self.root/'download/blobs/raw.zip';self.raw.parent.mkdir(parents=True);self.raw.write_bytes(b'keep')
        self.old=self.root/'numeric-n01-a1/failed/part.partial';self.old.parent.mkdir(parents=True);self.old.write_bytes(b'keep')
        self.calls=[];self.fail=False;self.conflict=False;outer=self
        class Ledger:
            def recover(self,key):
                outer.calls.append(('recover',key));return dict(path='blobs/raw.zip',content_sha256=RAW184_SHA)
            def capture(self,key,url,*,opener):
                outer.calls.append(('capture',key));return dict(path='blobs/raw.zip',content_sha256='a'*64)
            def summary(self):return dict(http_attempts=192,raw_deleted=0,consumer_released=False)
        self.ledger=Ledger()

    def encoder(self,raw,item,output,profile,**options):
        self.assertEqual(options['ledger_cap_bytes'],1024**3)
        self.assertLessEqual(options['output_cap'],4*1024**3)
        output.mkdir()
        if self.fail:
            (output/'part.partial').write_bytes(b'keep')
            raise QualificationError('FIXTURE_STOP')
        report=dict(status=BATCH_STATUS,transport_profile=BATCH_TRANSPORT,selected_rows=1,parts=[{}],
            all_source_rows_validated=True,same_value_duplicate_rows=0,
            conflicting_revision_rows=int(self.conflict),consumer_released=False,raw_deleted=0)
        (output/'candidate.json').write_text(json.dumps(report));return report

    def run_resume(self,**options):
        return continue183(self.root,self.plan,self.review,self.ledger,{k:k for k in self.keys},
            opener=object(),guard=lambda *args:None,observed_ms=END,emit=lambda value:None,
            encoder=self.encoder,**dict(dict(remaining_output_bytes=lambda:48*1024**3),**options))

    def test_skips183_recovers184_no_get_keeps_partials_and_uses_new_checkpoint(self):
        result=self.run_resume()
        self.assertEqual(len(result),248)
        self.assertEqual(self.calls,[('recover',self.keys[183])]+[('capture',k) for k in self.keys[184:]])
        self.assertEqual(self.review['files'],self.refs)
        self.assertEqual(self.old.read_bytes(),b'keep');self.assertEqual(self.raw.read_bytes(),b'keep')
        self.assertFalse((self.root/'n01-a1-checkpoint.json').exists())
        new=json.loads((self.root/'n01-b1-checkpoint.json').read_bytes())
        self.assertEqual(new['http_attempts'],192)
        with self.assertRaises(QualificationError):self.run_resume()
        self.assertEqual(len(self.calls),65)

    def test_error_or_conflict_keeps183_without_advance_or_automatic_retry(self):
        for attribute in ('fail','conflict'):
            with self.subTest(attribute=attribute):
                # Independent fixture generation; never reuse failed destination.
                other=BatchResumeTests();other.setUp()
                try:
                    setattr(other,attribute,True)
                    with self.assertRaises(QualificationError):other.run_resume()
                    doc=json.loads((other.root/'n01-b1-checkpoint.json').read_bytes())
                    self.assertEqual(len(doc['files']),183);self.assertEqual(len(other.calls),1)
                    self.assertEqual(other.old.read_bytes(),b'keep')
                finally:other.doCleanups()

    def test_prefix_order_or_pin_rejected_before_writes(self):
        self.review['checkpoint_sha256']='0'*64
        with self.assertRaises(QualificationError):self.run_resume()
        self.assertEqual(self.calls,[]);self.assertFalse((self.root/'numeric-n01-b1').exists())

    def test_output_cap_is_remainder_not_new48gib(self):
        with self.assertRaisesRegex(QualificationError,'NO_OUTPUT_QUOTA_RESET'):
            self.run_resume(remaining_output_bytes=lambda:2*1024**3)
        self.assertEqual(len(self.calls),0)
        self.assertEqual(len(json.loads((self.root/'n01-b1-checkpoint.json').read_bytes())['files']),183)


if __name__=='__main__':unittest.main()
