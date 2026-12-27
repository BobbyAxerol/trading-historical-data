"""Synthetic SQLite/byte fixtures; no Arrow or real payload/publication."""
import copy
import errno
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n03_shadow as n

PREFIX='crypto/okx/nonbook/version=v1/snapshot=synthetic'


class N03ShadowTests(unittest.TestCase):
    def fixture(self,root):
        source=root/'source';folder=source/PREFIX;folder.mkdir(parents=True);index=folder/'index.sqlite'
        values=[b'NOT-PARQUET-synthetic-one',b'NOT-PARQUET-synthetic-two']
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE parts(path TEXT,sha TEXT,bytes INTEGER,rows INTEGER)')
            for i,raw in enumerate(values,1):
                name=f'{PREFIX}/part-{i:08d}.parquet';(source/name).write_bytes(raw)
                db.execute('INSERT INTO parts VALUES(?,?,?,?)',(name,hashlib.sha256(raw).hexdigest(),len(raw),2))
        candidate=dict(status='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE',contract=n.CONTRACT,dataset_id=n.DATASET_ID,
            numeric_profile=n.NONBOOK_NUMERIC_PROFILE,consumer_released=False,source_proof_verified=False,
            parts=2,rows=4,canonical_payload_bytes=sum(map(len,values)),
            index=dict(path=PREFIX+'/index.sqlite',sha256=hashlib.sha256(index.read_bytes()).hexdigest(),bytes=index.stat().st_size))
        return source,candidate

    def stage(self,source,target,candidate,**overrides):
        raw=json.dumps(candidate).encode();options=dict(candidate_bytes=raw,candidate_sha256=hashlib.sha256(raw).hexdigest(),
            guard=lambda:None,charge=lambda size:None);options.update(overrides)
        return n.stage(source,target,**options)

    def test_every_shard_and_index_are_same_inodes_no_copy_release_or_delete(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow';charges=[]
            before={p.relative_to(source):p.read_bytes() for p in source.rglob('*') if p.is_file()}
            result=self.stage(source,target,candidate,charge=charges.append)
            self.assertEqual(result['parts'],2);self.assertEqual(result['rows'],4)
            self.assertEqual(result['new_payload_bytes'],0);self.assertFalse(result['consumer_released'])
            self.assertFalse(result['manifest_changed']);self.assertEqual(result['raw_deleted'],0)
            self.assertEqual(sum(charges),3*candidate['index']['bytes']+candidate['canonical_payload_bytes'])
            for name,body in before.items():
                self.assertTrue((source/name).samefile(target/name));self.assertEqual((source/name).read_bytes(),body)
            self.assertFalse((target/PREFIX/'release.json').exists())

    def test_bad_candidate_hash_or_source_index_does_not_create_shadow(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow'
            with self.assertRaisesRegex(QualificationError,'CANDIDATE_BYTES_PIN'):
                self.stage(source,target,candidate,candidate_sha256='0'*64)
            self.assertFalse(target.exists())
            candidate['index']['sha256']='0'*64
            with self.assertRaisesRegex(QualificationError,'SOURCE_HASH'):self.stage(source,target,candidate)
            self.assertFalse(target.exists())

    def test_corrupt_later_shard_retains_first_link_without_false_success(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow'
            path=source/PREFIX/'part-00000002.parquet';path.write_bytes(b'X'*path.stat().st_size)
            with self.assertRaisesRegex(QualificationError,'SOURCE_HASH'):self.stage(source,target,candidate)
            self.assertTrue((source/PREFIX/'part-00000001.parquet').samefile(target/PREFIX/'part-00000001.parquet'))
            self.assertFalse((target/PREFIX/'index.sqlite').exists());self.assertTrue(path.exists())

    def test_counts_or_payload_bytes_cannot_be_downgraded_to_partial_pass(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root)
            for key in ('parts','rows','canonical_payload_bytes'):
                changed=copy.deepcopy(candidate);changed[key]+=1
                with self.assertRaisesRegex(QualificationError,'FULL_SHARD_COUNTS'):
                    self.stage(source,root/('shadow-'+key),changed)

    def test_exdev_never_falls_back_to_payload_copy(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow'
            with patch.object(n.os,'link',side_effect=OSError(errno.EXDEV,'synthetic cross mount')):
                with self.assertRaises(OSError):self.stage(source,target,candidate)
            self.assertEqual(list(target.rglob('*.parquet')),[])
            self.assertEqual(len(list(source.rglob('*.parquet'))),2)

    def test_existing_shadow_or_source_parent_symlink_cannot_be_overwritten(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow';target.mkdir()
            keep=target/'owner-file';keep.write_bytes(b'keep')
            with self.assertRaisesRegex(QualificationError,'NEW_SEPARATE_PHYSICAL_ROOT'):
                self.stage(source,target,candidate)
            self.assertEqual(keep.read_bytes(),b'keep')
            alias=root/'alias';alias.symlink_to(source,target_is_directory=True)
            with self.assertRaisesRegex(QualificationError,'NEW_SEPARATE_PHYSICAL_ROOT'):
                self.stage(alias,root/'new',candidate)

    def test_path_escape_or_unexpected_shard_name_not_linked(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);index=source/candidate['index']['path']
            with sqlite3.connect(index) as db:db.execute('UPDATE parts SET path=? WHERE rowid=1',('../outside',))
            candidate['index']['sha256']=hashlib.sha256(index.read_bytes()).hexdigest()
            with self.assertRaisesRegex(QualificationError,'EXACT_SORTED_SHARD_INVENTORY'):
                self.stage(source,root/'shadow',candidate)
            self.assertFalse((root/'outside').exists());self.assertEqual(list((root/'shadow').rglob('*.parquet')),[])

    def test_guard_failure_stops_before_creating_output(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source,candidate=self.fixture(root);target=root/'shadow'
            def stop():raise TimeoutError('synthetic finite guard')
            with self.assertRaises(TimeoutError):self.stage(source,target,candidate,guard=stop)
            self.assertFalse(target.exists())


if __name__=='__main__':unittest.main()
