"""Publication policy tests; these fixtures are not real source acceptance."""
import copy
import importlib.util
import tempfile
from pathlib import Path
import unittest

from collectors.okx.native_release import accepted_manifest, promote
from collectors.okx.numeric_archive import sha
from loaders.okx_profile import profile_body, validate_profile
from loaders.okx_replay import CONTRACT, DATASET_ID
from storage_manifest import read_release_manifest, write_release_manifest
from tests.test_storage_manifest import manifest


class NativePolicyTests(unittest.TestCase):
    def test_profile_keeps_units_and_guarantees_separate(self):
        for product, unit in (('BETH-ETH', 'BETH'), ('ETH-USDT', 'ETH'), ('ETH-USD-SWAP', 'CONTRACTS'), ('ETH-USDT-SWAP', 'CONTRACTS')):
            profile=dict(profile_body(product), evidence_sha256='a'*64)
            validate_profile(profile, product)
            self.assertEqual(profile['native_quantity_unit'], unit)
            self.assertFalse(profile['economic_conversion']); self.assertFalse(profile['producer_certified'])
            self.assertEqual(profile['continuity'], 'UNVERIFIABLE_NO_SEQUENCE')
        with self.assertRaises(ValueError): profile_body('BTC-USDT')

    def test_profile_cannot_enable_conversion_or_sequence_guarantee(self):
        original=dict(profile_body('ETH-USDT'), evidence_sha256='a'*64)
        for changes in (dict(economic_conversion=True), dict(continuity='VERIFIED'), dict(extra='unknown'), dict(native_quantity_unit='USD')):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate_profile(dict(original, **changes), 'ETH-USDT')

    def test_manifest_is_additive_and_does_not_relabel_legacy_build(self):
        previous=manifest(); original=copy.deepcopy(previous)
        entry=dict(dataset_id=DATASET_ID, canonical_schema_version='native-v1', partition_layout_version='day-v1',
            supported_loader_contract_versions=[CONTRACT], source_report_reference='policy')
        result=accepted_manifest(previous, entry)
        self.assertEqual(previous, original)
        self.assertEqual(result['datasets'][:-1], original['datasets'])
        self.assertEqual(result['build'], original['build']); self.assertEqual(result['git'], original['git'])
        self.assertEqual(result['storage']['supported_loader_contract_versions'], ['hmd-loader-v1', CONTRACT])
        with self.assertRaises(ValueError): accepted_manifest(result, entry)

    def test_atomic_promotion_refuses_changed_authority(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); path=write_release_manifest(root, manifest()); before=sha(path)
            entry=dict(dataset_id=DATASET_ID, canonical_schema_version='native-v1', partition_layout_version='day-v1',
                supported_loader_contract_versions=[CONTRACT], source_report_reference='policy')
            with self.assertRaisesRegex(ValueError, 'authority changed'):
                promote(root, entry=entry, expected_manifest_sha256='b'*64)
            self.assertEqual(sha(path), before)
            evidence=promote(root, entry=entry, expected_manifest_sha256=before)
            self.assertEqual(evidence['datasets'], 2)
            self.assertEqual(read_release_manifest(root)['datasets'][-1], entry)


@unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'requires pinned reader runtime')
class ParquetSchemaTests(unittest.TestCase):
    def test_anonymous_list_child_name_is_not_a_native_field_change(self):
        import pyarrow as pa
        from collectors.okx.native_release_check import schemas_equivalent
        original=pa.schema([('bids',pa.list_(pa.int64()))],metadata={b'profile':b'native'})
        parquet=pa.schema([('bids',pa.list_(pa.field('element',pa.int64())))],metadata=original.metadata)
        self.assertFalse(parquet.equals(original,check_metadata=True))
        self.assertTrue(schemas_equivalent(parquet,original))
        self.assertFalse(schemas_equivalent(parquet.with_metadata({b'profile':b'changed'}),original))
        self.assertFalse(schemas_equivalent(pa.schema([('bids',pa.list_(pa.float64()))],metadata=original.metadata),original))
