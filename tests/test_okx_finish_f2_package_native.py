"""Real generated Arrow/Parquet+ACL fixtures; ONLY ordinary native admission.

No fixture is actual market-data/user/publication proof. No missing-codec
skip/fallback: qualification must fail if its actual platform cannot run it.
"""
import hashlib
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_writer import write_canonical_rows
from tests.test_okx_finish_f2_package import fixture
from tests.test_okx_venue_reader import bar
from tools.okx_overnight import f_finish_f2_package as p


class F2PackageNativeTests(unittest.TestCase):
    def prepare(self,root):
        shadow=root/'shadow';shadow.mkdir();prepared=fixture(shadow)
        folder=shadow/p.PREFIX
        import sqlite3
        with sqlite3.connect(folder/'index.sqlite') as db:
            for number,first in enumerate((0,120000)):
                # The synthetic non-Parquet stub belongs ONLY to this fixture.
                # Preserve it as evidence; write real shards into a new child.
                relative=f'native/part-{number:08d}.parquet';(folder/'native').mkdir(exist_ok=True)
                value=write_canonical_rows(folder,relative,[bar(first),bar(first+60000)],guard=lambda:None,charge=lambda *a:None)
                db.execute('UPDATE parts SET path=?,sha=?,bytes=? WHERE first_ms=?',
                    (p.PREFIX+'/'+relative,value['sha256'],value['bytes'],first))
        # The obsolete stub is kept OUTSIDE the declared generation, not deleted.
        (folder/'fixture').rename(root/'retained-generated-stubs')
        pins={name:hashlib.sha256((folder/name).read_bytes()).hexdigest() for name in p.META}
        prepared.update(index_sha256=pins['index.sqlite'],qualification_sha256=pins['qualification.json'],
            snapshot_reference=dict(sha256=pins['release.json']),catalogue_reference=dict(sha256=pins['snapshots.jsonl']),
            index_audit=dict(parts=2,rows=4))
        p.shadow_reader(shadow,prepared,guard=lambda:None,charge=lambda *a:None)
        return shadow,prepared

    def test_all_native_shards_post_acl_schema_rows_hash_then_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);shadow,prepared=self.prepare(root);path=root/'post-acl.jsonl';charges=[]
            report=p.verify_and_acl(shadow,prepared,path,guard=lambda:None,charge=lambda k,n:charges.append((k,n)))
            self.assertEqual((report['parts'],report['rows'],report['witness_records']),(2,4,7))
            self.assertFalse(report['consumer_released']);self.assertTrue(any(k=='decode_bytes' for k,n in charges))
            checked=p.witnesses_unchanged(shadow/p.PREFIX,path,report,guard=lambda:None,charge=lambda *a:None)
            self.assertEqual(checked['rows'],4)

    def test_changed_real_payload_is_not_hidden_by_matching_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);shadow,prepared=self.prepare(root)
            path=shadow/p.PREFIX/'native/part-00000000.parquet'
            with path.open('ab') as stream:stream.write(b'changed')
            with self.assertRaises(ValueError):p.verify_and_acl(shadow,prepared,root/'post-acl.jsonl',guard=lambda:None,charge=lambda *a:None)

    def test_wrong_private_metadata_hash_fails_even_with_valid_payloads(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);shadow,prepared=self.prepare(root);prepared['qualification_sha256']='0'*64
            with self.assertRaises(QualificationError):p.verify_and_acl(shadow,prepared,root/'post-acl.jsonl',guard=lambda:None,charge=lambda *a:None)


if __name__=='__main__':unittest.main()
