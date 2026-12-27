"""Real-codec private-harness fixtures; NOT_RUN until writer clean-exit gate."""
from dataclasses import asdict
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_benchmark import PrivateA1Harness,benchmark
from tools.okx_overnight.a1_pipeline import build


class A1BenchmarkTests(unittest.TestCase):
    def fixture(self,root):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests();artifacts=[]
        for name,kind,rows in [('dense','SWAP',[helper.trade(trade=str(n+1)) for n in range(1026)]),
            ('sparse','OPTION',[helper.trade(identity='ETH-USD-261225-2500-C',trade=str(n+1)) for n in range(2)])]:
            folder=root/name;folder.mkdir()
            helper.run_fixture(folder,rows,kind=kind,scope='ETH-USDT' if kind=='SWAP' else 'ETH-USD',
                encode_options=dict(numeric_profile=NONBOOK_NUMERIC_PROFILE))
            artifacts.append(dict(root=folder/'candidate',report_sha256=sha(folder/'candidate/candidate.json')))
        report=build(artifacts,root/'shadow',prefix='r',guard=lambda:None)
        return report,root/'shadow/r/candidate.json'

    def test_exact_sql_page_resume_all_six_windows_without_public_manifest(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);report,path=self.fixture(root);(root/'spill').mkdir();charges=[]
            actual=benchmark(root/'shadow','r/candidate.json',sha(path),scratch=root/'spill',
                guard=lambda:None,charge=charges.append)
            self.assertEqual(len(actual['queries']),6)
            self.assertTrue(all(q['exact_rows_compared']==1024 and q['cursor_resume_tested']
                for q in actual['queries'] if q['series_density']=='dense'))
            self.assertTrue(all(q['matching_rows']==2 for q in actual['queries'] if q['series_density']=='sparse'))
            self.assertTrue(all(q['owned_bytes_peak']<=1024**2 for q in actual['queries']))
            self.assertGreater(sum(charges),0);self.assertFalse(actual['consumer_released'])
            self.assertFalse(actual['accepted_manifest_fabricated'])
            self.assertFalse((root/'shadow/_primus_metadata/release_manifest.json').exists())
            reader=PrivateA1Harness(root/'shadow','r/candidate.json',sha(path))
            self.assertTrue(reader.snapshot_id.startswith('PRIVATE_A1_UNPUBLISHED_'))

    def test_pin_and_synthetic_public_label_are_rejected_not_used_as_authority(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);report,path=self.fixture(root)
            with self.assertRaisesRegex(QualificationError,'RECEIPT_PIN'):
                PrivateA1Harness(root/'shadow','r/candidate.json','0'*64)
            # Negative synthetic fixture only: an accepted-looking label may
            # not turn this deliberately private harness into a public reader.
            report.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT',consumer_released=True,source_proof_verified=True)
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(QualificationError,'NOT_PUBLIC_AUTHORITY'):
                PrivateA1Harness(root/'shadow','r/candidate.json',sha(path))


if __name__=='__main__':unittest.main()
