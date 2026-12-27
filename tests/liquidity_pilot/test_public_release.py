"""Pure packet L authority/additive manifest tests; no runtime writes."""
import copy
import unittest
from tools.liquidity_pilot.release_public_20261111 import additive_manifest,execution_deadline
from tests.test_storage_manifest import manifest
from loaders.okx_liquidity import CONTRACT,RFQ_ID,NITRO_ID


class PublicReleaseTests(unittest.TestCase):
    def test_recovery_never_refreshes_original_deadline(self):
        self.assertEqual(execution_deadline(0,recovery=True),execution_deadline(9999999999,recovery=True))
        self.assertEqual(execution_deadline(100),1300)

    def test_adds_exactly_two_preserving_old_authority(self):
        prior=manifest();saved=copy.deepcopy(prior)
        result=additive_manifest(prior,reference={'path':'release.json','sha256':'0'*64},
            wheel={'path':'reader.whl','sha256':'1'*64},stamp='fixture')
        self.assertEqual(prior,saved)
        self.assertEqual(result['datasets'][:-2],prior['datasets'])
        self.assertEqual([d['dataset_id'] for d in result['datasets'][-2:]],[RFQ_ID,NITRO_ID])
        self.assertEqual(result['build'],prior['build']);self.assertEqual(result['git'],prior['git'])
        self.assertIn(CONTRACT,result['storage']['supported_loader_contract_versions'])

    def test_existing_dataset_refuses_repeat(self):
        prior=manifest();prior['datasets'][0]['dataset_id']=RFQ_ID
        with self.assertRaisesRegex(ValueError,'already declared'):
            additive_manifest(prior,reference={},wheel={},stamp='fixture')

    def test_draft_manifest_refuses_publication(self):
        prior=manifest();prior['status']='draft'
        with self.assertRaises(RuntimeError):
            additive_manifest(prior,reference={},wheel={},stamp='fixture')
