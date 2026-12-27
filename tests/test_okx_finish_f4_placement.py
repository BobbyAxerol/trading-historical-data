"""Generated metadata/file mechanics ONLY; NOT native/user/live CAS proof."""
from copy import deepcopy
import fcntl
import os
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tests import test_okx_finish_f4_shadow as fixtures
from tools.okx_overnight import f_finish_f4_placement as p
from tools.okx_overnight import f_finish_f4_release as r

CYCLE=fixtures.CYCLE


class PlacementTests(unittest.TestCase):
    def setUp(self):
        # Reuse the exact fixed-layout generated fixture, not a parallel fake
        # release layout. Payloads explicitly ARE NOT native Parquet.
        self.fixture=fixtures.ShadowAssemblyTests('test_all_six_fixed_layouts_old_new_inodes_and_shared_locator')
        self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.base=self.fixture.base;self.storage=self.fixture.storage
        self.fixture.add_changes();self.assembly=self.fixture.assembly()
        self.assembly.register();self.shadow=self.base/'shadow'
        self.report=self.assembly.stage(self.shadow,stamp='2026-11-17T21:00:00Z')
        self.assembly.close();self.work=self.base/'placement';self.work.mkdir()
        self.inventory=self.fixture.work/'inventory.sqlite'
        self.lock=self.storage.parent/'state/locks/manifest__storage_release.lock'
        self.lock.parent.mkdir(parents=True);self.lock.touch()
        for change in self.report['changes']:
            (self.storage/Path(change['next_reference']['path']).parent.parent).mkdir(parents=True,exist_ok=True)
        self.charges=[]

    def placement(self,**kwargs):
        return p.Placement(self.storage,self.shadow,self.work,cycle=CYCLE,
            report=kwargs.get('report',self.report),inventory_path=self.inventory,
            inventory_sha256=kwargs.get('inventory_pin',sha(self.inventory)),
            guard=kwargs.get('guard',lambda:None),charge=lambda *args:self.charges.append(args))

    def test_derived_prefixes_dedupe_liquidity_and_do_not_adopt_supplied_paths(self):
        obj=self.placement();self.assertEqual(len(obj.prefixes),5)
        self.assertTrue(all(name.endswith('/snapshot=f4-'+CYCLE) for name in obj.prefixes))
        for dataset in (r.RFQ_ID,r.NITRO_ID):self.assertIn(p.prefix(dataset,CYCLE),obj.prefixes)
        with self.assertRaises(QualificationError):p.prefix('okx_nonbook_history_v1',CYCLE)

    def test_modeled_place_query_boundary_cas_preserves_old_inodes_all_six_provenance(self):
        old={name:(self.storage/ref['path']).stat().st_ino for name,ref in self.fixture.oldparts.items()}
        with self.placement() as obj:
            report=obj.place();self.assertFalse(report['consumer_released'])
            self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)
            # This is explicitly a MODELED query boundary, not an actual
            # installed-user acceptance: only the mechanics are invoked.
            self.assertGreater(obj.unchanged(),0)
            receipt=obj.commit();self.assertTrue(receipt['real_post_users_required'])
            self.assertFalse(receipt['consumer_released'])
            self.assertEqual(sha(release_manifest_path(self.storage)),self.report['manifest_sha256'])
            with self.assertRaisesRegex(QualificationError,'SECOND_CAS'):obj.commit()
        for name,ref in self.fixture.oldparts.items():
            self.assertEqual((self.storage/ref['path']).stat().st_ino,old[name])
            self.assertEqual((self.storage/ref['path']).read_bytes(),b'EXPLICIT_MODELED_NOT_PARQUET')
        self.assertEqual(read_release_manifest(self.storage),read_release_manifest(self.shadow))
        self.assertTrue(self.inventory.is_file());self.assertTrue((self.work/'placement-witness.sqlite').is_file())

    def test_original_manifest_flock_is_required_and_busy_lock_not_bypassed(self):
        obj=self.placement()
        with self.assertRaisesRegex(QualificationError,'LOCK_REQUIRED'):obj.place()
        with self.lock.open('r+') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            with self.assertRaises(BlockingIOError):
                with obj:pass
        self.assertIsNone(obj.lock)

    def test_symlink_existing_or_noncycle_target_refused_before_any_move(self):
        obj=self.placement();target=self.storage/obj.prefixes[-1];target.mkdir()
        with obj,self.assertRaisesRegex(QualificationError,'SAME_DEVICE_TARGETS'):obj.place()
        self.assertTrue(all((self.shadow/name).is_dir() for name in obj.prefixes))
        self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)

    def test_unknown_private_file_refused_before_any_acl_or_rename(self):
        obj=self.placement();path=self.shadow/obj.prefixes[-1]/'private-raw.json';path.write_bytes(b'{}')
        before=path.stat().st_mode
        with obj,self.assertRaisesRegex(QualificationError,'EXTRA_FILE'):obj.place()
        self.assertEqual(path.stat().st_mode,before)
        self.assertTrue(all((self.shadow/name).is_dir() for name in obj.prefixes))

    def test_missing_inventory_payload_not_silently_accepted(self):
        node=next(self.shadow.rglob('new.parquet'));node.unlink()
        with self.placement() as obj,self.assertRaisesRegex(QualificationError,'ALL_INVENTORY'):obj.place()
        self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)

    def test_old_canonical_origin_cannot_be_acl_widened_as_new(self):
        with sqlite3.connect(self.inventory) as db:
            db.execute("UPDATE files SET origin='canonical' WHERE public LIKE ?",('%/snapshot=f4-'+CYCLE+'/%',))
        with self.placement() as obj,self.assertRaisesRegex(QualificationError,'OLD_CANONICAL'):obj.place()

    def test_inventory_hash_or_sidecar_drift_refused_before_sql(self):
        with self.assertRaisesRegex(QualificationError,'HASH_OR_IDENTITY'):self.placement(inventory_pin='f'*64)
        Path(str(self.inventory)+'-wal').touch()
        with self.assertRaisesRegex(QualificationError,'FROZEN_SEPARATE'):self.placement()

    def test_proposed_semantics_or_fixed_reference_cannot_expand_scope(self):
        report=deepcopy(self.report);report['changes'][0]['next_reference']['path']='foreign/release.json'
        with self.assertRaises(QualificationError):self.placement(report=report)
        report=deepcopy(self.report);report['consumer_released']=True
        with self.assertRaisesRegex(QualificationError,'NOT_ACCEPTANCE'):self.placement(report=report)

    def test_fresh_manifest_drift_before_enter_refuses_without_repin(self):
        obj=self.placement();doc=read_release_manifest(self.storage);doc['updated_at']='2026-11-17T22:00:00Z'
        write_release_manifest(self.storage,doc)
        with self.assertRaisesRegex(QualificationError,'HASH_OR_IDENTITY'):
            with obj:pass

    def test_payload_or_acl_change_after_placement_blocks_cas_keeps_inactive_data(self):
        with self.placement() as obj:
            obj.place();node=next((self.storage/obj.prefixes[0]).rglob('*.json'))
            node.write_bytes(node.read_bytes()+b' ')
            with self.assertRaisesRegex(QualificationError,'WITNESS_CHANGED'):obj.commit()
            self.assertFalse(obj.committed)
        self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)
        self.assertTrue(all((self.storage/name).is_dir() for name in obj.prefixes))

    def test_added_or_missing_node_after_placement_blocks_cas(self):
        with self.placement() as obj:
            obj.place();(self.storage/obj.prefixes[0]/'late-file').touch()
            with self.assertRaisesRegex(QualificationError,'WITNESS_CHANGED'):obj.commit()
        self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)

    def test_lock_replacement_while_held_is_not_accepted(self):
        with self.placement() as obj:
            self.lock.rename(self.lock.with_suffix('.old'));self.lock.touch()
            with self.assertRaisesRegex(QualificationError,'LOCK_NOT_REPLACED'):obj.place()

    def test_public_pointer_drift_between_real_probe_boundary_and_commit_is_retained(self):
        with self.placement() as obj:
            obj.place();doc=read_release_manifest(self.storage);doc['updated_at']='2026-11-17T22:00:00Z'
            write_release_manifest(self.storage,doc);pin=sha(release_manifest_path(self.storage))
            with self.assertRaisesRegex(QualificationError,'HASH_OR_IDENTITY'):obj.commit()
            self.assertEqual(sha(release_manifest_path(self.storage)),pin)

    def test_atomic_noreplace_refuses_even_an_empty_destination_directory(self):
        source=self.base/'rename-source';target=self.base/'rename-target'
        source.mkdir();target.mkdir();before=target.stat().st_ino
        with self.assertRaises(FileExistsError):p.rename_new_directory(source,target)
        self.assertTrue(source.is_dir());self.assertEqual(target.stat().st_ino,before)

    def test_cas_attempt_failure_cannot_be_retried_or_hidden_as_unattempted(self):
        with self.placement() as obj:
            obj.place()
            with patch.object(p,'write_release_manifest',side_effect=OSError('modeled fsync failure')):
                with self.assertRaisesRegex(OSError,'modeled'):obj.commit()
            self.assertTrue(obj.cas_attempted);self.assertFalse(obj.committed)
            with self.assertRaisesRegex(QualificationError,'SECOND_CAS'):obj.commit()
        self.assertEqual(sha(release_manifest_path(self.storage)),self.fixture.pin)

    def test_rejected_placement_cannot_be_retried_in_same_transaction(self):
        obj=self.placement();target=self.storage/obj.prefixes[-1];target.mkdir()
        with obj:
            with self.assertRaisesRegex(QualificationError,'SAME_DEVICE_TARGETS'):obj.place()
            with self.assertRaisesRegex(QualificationError,'PARTIAL_RETRY'):obj.place()


if __name__=='__main__':unittest.main()
