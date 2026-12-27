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
    def test_missing_optional_memory_peak_does_not_invent_zero_or_fail_acceptance(self):
        from tools.reference_release_worker import optional_memory_peak
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            self.assertIsNone(optional_memory_peak(root))
            (root/'memory.peak').write_text('193756000\n')
            self.assertEqual(optional_memory_peak(root),193756000)

    def test_cas_pins_writer_bytes_not_newline_different_receipt_serialization(self):
        from storage_manifest import write_release_manifest
        from collectors.okx.numeric_archive import sha
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);doc=manifest()
            actual=write_release_manifest(root/'shadow',doc)
            receipt=root/'proposed-manifest.json';atomic_json(receipt,doc)
            self.assertEqual(__import__('json').loads(actual.read_text()),__import__('json').loads(receipt.read_text()))
            self.assertNotEqual(sha(actual),sha(receipt))

    def test_finalization_budget_never_resets_prior_or_changes_receipt_pins(self):
        from tools.finalize_okx_reference_20261112 import validate_limits,UNIT,PRIOR,PINS
        registration=dict(unit=UNIT,prior_sha256=PRIOR,charged_previous=dict(cpu_seconds=18,wall_seconds=20),
            limits=dict(wall_seconds=880,cpu_seconds=582,metadata_bytes=256*1024**2),
            previous_receipts=copy.deepcopy(PINS),network_requests=0)
        validate_limits(registration)
        for key in ('cpu_seconds','wall_seconds'):
            changed=copy.deepcopy(registration);changed['charged_previous'][key]=0
            with self.assertRaises(AssertionError):validate_limits(changed)
        changed=copy.deepcopy(registration);changed['limits']['cpu_seconds']=600
        with self.assertRaises(AssertionError):validate_limits(changed)
        changed=copy.deepcopy(registration);changed['previous_receipts']['audit.json']='a'*64
        with self.assertRaises(AssertionError):validate_limits(changed)

    def test_finalization_preserves_every_old_entry_and_exact_rc10_bundle(self):
        from tools.finalize_okx_reference_20261112 import validate_projection,PREFIX,BUNDLE_SHA,WHEEL,WHEEL_SHA
        previous=manifest();template=previous['datasets'][0]
        previous['datasets']=[dict(copy.deepcopy(template),dataset_id='legacy_'+str(i)) for i in range(15)]
        proposed=copy.deepcopy(previous)
        proposed['datasets'].append(dict(dataset_id='okx_core_history_v1',
            release_index_reference=dict(path=PREFIX+'/bundle.json',sha256=BUNDLE_SHA),
            reader_artifact_reference=dict(path=PREFIX+'/'+WHEEL,sha256=WHEEL_SHA,version='0.1.0rc10')))
        validate_projection(previous,proposed)
        changed=copy.deepcopy(proposed);changed['datasets'][0]['dataset_id']='replaced'
        with self.assertRaises(AssertionError):validate_projection(previous,changed)
        changed=copy.deepcopy(proposed);changed['datasets'][-1]['reader_artifact_reference']['sha256']='a'*64
        with self.assertRaises(AssertionError):validate_projection(previous,changed)

    def test_metadata_link_uses_verified_physical_roots_without_copy_or_overwrite(self):
        from unittest.mock import patch
        import tools.reference_release_worker as worker
        from collectors.okx.numeric_archive import sha
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);storage=root/'storage';storage.mkdir()
            source=storage/'bundle.json';source.write_text('{}')
            shadow=root/'state/okx_historical/job/shadow';shadow.mkdir(parents=True)
            ref=dict(path='bundle.json',sha256=sha(source))
            with patch.object(worker,'RUNTIME',root),patch.object(worker,'PHYSICAL',root):
                worker.link_public_metadata(shadow,ref)
                self.assertTrue((shadow/'bundle.json').samefile(source))
                with self.assertRaisesRegex(AssertionError,'never overwrite'):
                    worker.link_public_metadata(shadow,ref)
                with self.assertRaises(AssertionError):
                    worker.link_public_metadata(shadow,dict(path='../escape',sha256='a'*64))

    def test_metadata_link_rejects_unverified_physical_root_before_mutation(self):
        from unittest.mock import patch
        import tools.reference_release_worker as worker
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);runtime=root/'runtime';physical=root/'physical'
            for base in (runtime,physical):
                (base/'storage').mkdir(parents=True)
                (base/'state/okx_historical/job/shadow').mkdir(parents=True)
            shadow=runtime/'state/okx_historical/job/shadow'
            with patch.object(worker,'RUNTIME',runtime),patch.object(worker,'PHYSICAL',physical):
                with self.assertRaisesRegex(AssertionError,'exact physical root aliases'):
                    worker.link_public_metadata(shadow,dict(path='new/bundle.json',sha256='a'*64))
            self.assertFalse((shadow/'new').exists())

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
