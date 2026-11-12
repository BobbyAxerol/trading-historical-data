"""Pure additive publication projection; fixtures never qualify production."""
import copy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import atomic_json
from collectors.okx.reference_release import BOOK_SNAPSHOT,additive_manifest,stage_q
from tests.test_storage_manifest import manifest


class ReferenceReleaseTests(unittest.TestCase):
    def prior(self):
        prior=manifest()
        entry=copy.deepcopy(prior['datasets'][0])
        entry.update(dataset_id='okx_eth_coin_derivatives_v1',
            release_index_reference=dict(path='books/bundle.json',sha256=BOOK_SNAPSHOT))
        prior['datasets'].append(entry)
        return prior

    def call(self,prior):
        return additive_manifest(prior,reference=dict(path='reference/bundle.json',sha256='a'*64),
            wheel=dict(path='reference/reader.whl',sha256='b'*64),stamp='2026-11-12T00:00:00Z')

    def test_only_one_additive_dataset_no_old_build_or_dataset_mutation(self):
        prior=self.prior();before=copy.deepcopy(prior);result=self.call(prior)
        self.assertEqual(prior,before)
        self.assertEqual(result['datasets'][:-1],prior['datasets'])
        self.assertEqual(result['build'],prior['build']);self.assertEqual(result['git'],prior['git'])
        self.assertEqual(result['datasets'][-1]['dataset_id'],'okx_core_history_v1')

    def test_no_duplicate_publication_or_native_book_pin_refresh(self):
        with self.assertRaisesRegex(QualificationError,'already released'):
            self.call(self.call(self.prior()))
        prior=self.prior();prior['datasets'][-1]['release_index_reference']['sha256']='c'*64
        with self.assertRaisesRegex(QualificationError,'snapshot differs'):
            self.call(prior)

    def test_bad_source_pin_stops_before_any_public_directory(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source=root/'source';source.mkdir()
            atomic_json(source/'result.json',{'status':'not accepted'})
            with self.assertRaisesRegex(QualificationError,'evidence changed'):
                stage_q(source,root/'shadow',prefix='reference/snapshot=v1',guard=lambda:None)
            self.assertFalse((root/'shadow').exists())
