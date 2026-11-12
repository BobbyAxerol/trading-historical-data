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
    def test_recovery_debits_old_budget_without_arbitrary_unit_or_scope(self):
        from tools.reference_release_worker import validate_budget,RUNTIME
        registration=dict(unit='primus-hmd-reference-qr-20261112-r1',
            previous=dict(job=str(RUNTIME/'state/okx_historical/phase_reference_release/20261112-QR-v1'),
                cpu_seconds=1,wall_seconds=1),
            limits=dict(wall_seconds=899,cpu_seconds=599,metadata_bytes=256*1024**2))
        self.assertEqual(validate_budget(registration)['cpu_seconds'],1)
        registration['limits']['cpu_seconds']=600
        with self.assertRaises(AssertionError):validate_budget(registration)
        registration['limits']['cpu_seconds']=599;registration['previous']['cpu_seconds']=0
        with self.assertRaises(AssertionError):validate_budget(registration)

    def test_offline_guard_only_reads_own_namespace_not_privileged_pid1(self):
        from tools.reference_release_worker import verify_network_namespace
        from unittest.mock import Mock
        read=Mock(return_value='net:[101]')
        verify_network_namespace({'host_network_namespace':'net:[100]'},readlink=read)
        read.assert_called_once_with('/proc/self/ns/net')

    def test_offline_guard_rejects_host_namespace_or_missing_registration(self):
        from tools.reference_release_worker import verify_network_namespace
        with self.assertRaises(AssertionError):
            verify_network_namespace({'host_network_namespace':'net:[100]'},readlink=lambda _:'net:[100]')
        with self.assertRaises(KeyError):
            verify_network_namespace({},readlink=lambda _:'net:[101]')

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
