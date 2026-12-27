"""Native whole-pipeline measurement fixtures; ordinary slot only, NOT_RUN."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from tests import test_okx_a1_batched_pipeline_native as fixtures
from tests import test_okx_nonbook_archive as archive_fixture
from tools.okx_overnight.a1_combined_measurement import measure,measure_joint,PartialA1Harness


class CombinedMeasurementTests(unittest.TestCase):
    def test_original_whole_part_all_variants_and_fields_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=fixtures.BatchedPipelineNativeTests().artifact(root,'input')
            item=dict(artifact=artifact,part=report['parts'][0]);charges=[]
            actual=measure(item,output=root/'measure',guard=lambda:None,charge=charges.append)
            self.assertEqual(actual['rows'],report['parts'][0]['rows'])
            self.assertEqual(set(actual['variants']),{'reference','batched_original_checker','batched_prepared_checker'})
            for value in actual['comparisons'].values():
                self.assertTrue(value['all_canonical_fields_compared'])
                self.assertTrue(value['all_staging_fields_digest_ordinal_compared'])
            self.assertTrue(charges);self.assertFalse(actual['original_db_access'])
            self.assertFalse(actual['data_accepted']);self.assertFalse(actual['consumer_released'])
            self.assertEqual(sha(artifact['root']/'candidate.json'),artifact['report_sha256'])

    def test_joint_partial_benchmark_never_becomes_full_candidate(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);fixture=fixtures.BatchedPipelineNativeTests();helper=archive_fixture.NonbookArchiveTests()
            dense,a=fixture.artifact(root,'dense',rows=[helper.trade(trade=str(i+1)) for i in range(1026)],group_rows=2048)
            sparse,b=fixture.artifact(root,'sparse',kind='OPTION',scope='ETH-USD',instrument='ETH-USD-261127-2500-C',
                rows=[helper.trade(identity='ETH-USD-261127-2500-C',trade=str(i+1)) for i in range(2)],group_rows=2)
            items=[dict(artifact=dense,part=a['parts'][0]),dict(artifact=sparse,part=b['parts'][0])]
            result=measure_joint(items,output=root/'joint',guard=lambda:None,charge=lambda n:None)
            self.assertEqual(result['pipeline']['source_rows'],1028)
            self.assertEqual(len(result['benchmark']['queries']),6)
            self.assertTrue(result['full_day_density_not_represented']);self.assertFalse(result['data_accepted'])
            self.assertFalse((root/'joint/r/candidate.json').exists())
            with self.assertRaisesRegex(QualificationError,'RECEIPT_PIN'):
                PartialA1Harness(root/'joint','r/measurement.json','0'*64)

    def test_wrong_receipt_or_part_pin_stops_before_measurement_database(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=fixtures.BatchedPipelineNativeTests().artifact(root,'input')
            item=dict(artifact=artifact,part=report['parts'][0]);bad=deepcopy(item);bad['part']['rows']+=1
            with self.assertRaises(QualificationError):
                measure(bad,output=root/'bad',guard=lambda:None,charge=lambda n:None)
            self.assertFalse((root/'bad').exists())
