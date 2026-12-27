"""Bounded generated metadata/link/witness fixtures, no native imports."""
import hashlib
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f2_package as p
from tools.okx_overnight.n03_shadow import identity
from tools.okx_overnight.night_n2_release_data import create_index


def fixture(root):
    folder=root/p.PREFIX;folder.mkdir(parents=True)
    db=create_index(folder/'index.sqlite')
    db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (1,'SWAP','ETH-USDT-SWAP','bars','1m',4,0,180000,'ETH','USDT',None,0,'FIXTURE_NOT_FULL_HISTORY'))
    group=folder/'fixture';group.mkdir()
    for number,first in enumerate((0,120000)):
        relative=p.PREFIX+f'/fixture/part-{number:08d}.parquet';path=root/relative
        path.write_bytes(b'not_native_fixture_only')
        db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',(1,relative,hashlib.sha256(path.read_bytes()).hexdigest(),
            path.stat().st_size,2,first,first+60000))
    db.commit();db.close()
    for name in p.META[1:]:(folder/name).write_bytes(b'{}\n')
    (root/'_primus_metadata').mkdir();manifest=root/'_primus_metadata/release_manifest.json';manifest.write_bytes(b'{}\n')
    return dict(proposed_manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest())


class F2PackageTests(unittest.TestCase):
    def test_reader_shadow_only_links_declared_payload_and_metadata_once(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);prepared=fixture(root);charges=[]
            report=p.shadow_reader(root,prepared,guard=lambda:None,charge=lambda k,n:charges.append((k,n)))
            self.assertFalse(report['payload_copied']);self.assertEqual(report['linked_files'],6)
            folder=root/p.PREFIX;shadow=folder/'_reader_shadow'
            self.assertTrue((folder/'fixture/part-00000000.parquet').samefile(shadow/p.PREFIX/'fixture/part-00000000.parquet'))
            files,directories=p.owned_nodes(root,guard=lambda:None)
            self.assertEqual(len(files),13);self.assertIn(shadow,directories)
            self.assertEqual((shadow/'_primus_metadata/release_manifest.json').read_bytes(),b'{}\n')
            with self.assertRaises(QualificationError):p.shadow_reader(root,prepared,guard=lambda:None,charge=lambda *a:None)

    def test_unindexed_public_file_or_directory_and_symlink_refuse(self):
        for extra in ('file','directory','symlink'):
            with self.subTest(extra=extra),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);prepared=fixture(root)
                p.shadow_reader(root,prepared,guard=lambda:None,charge=lambda *a:None)
                path=root/p.PREFIX/'unapproved'
                if extra=='file':path.write_bytes(b'private state must not become public')
                elif extra=='directory':path.mkdir()
                else:path.symlink_to('/etc/passwd')
                with self.assertRaises(QualificationError):p.owned_nodes(root,guard=lambda:None)

    def test_part_path_count_span_and_size_bounds_refuse(self):
        for sql in ("UPDATE parts SET path='../secret'",'UPDATE parts SET rows=4097',
                    'UPDATE parts SET bytes=0','UPDATE parts SET first_ms=1',
                    "UPDATE parts SET sha='invalid'","UPDATE parts SET path=replace(path,'part-00000000','arbitrary')"):
            with self.subTest(sql=sql),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);fixture(root);index=root/p.PREFIX/'index.sqlite'
                with __import__('sqlite3').connect(index) as db:db.execute(sql)
                with self.assertRaises(QualificationError):list(p.index_rows(index,guard=lambda:None))

    def witness(self,folder,path):
        payload=folder/'fixture.parquet';payload.write_bytes(b'fixture')
        raw=encoded(dict(path='fixture.parquet',sha256=hashlib.sha256(b'fixture').hexdigest(),bytes=7,
            identity=list(identity(payload.stat())),kind='payload',rows=3))+b'\n';path.write_bytes(raw)
        return dict(witness_bytes=len(raw),witness_records=1,parts=1,rows=3,witness_sha256=hashlib.sha256(raw).hexdigest())

    def test_final_witness_tracks_generation_rename_without_payload_read(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);folder=root/'private';folder.mkdir();path=root/'witnesses.jsonl'
            report=self.witness(folder,path);folder.rename(root/'public');charges=[]
            value=p.witnesses_unchanged(root/'public',path,report,guard=lambda:None,charge=lambda k,n:charges.append(n))
            self.assertEqual(value['rows'],3);self.assertEqual(sum(charges),path.stat().st_size)

    def test_post_hash_identity_or_witness_changes_cannot_be_trusted(self):
        for mode in ('payload','witness','count','hash'):
            with self.subTest(mode=mode),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);folder=root/'snapshot';folder.mkdir();path=root/'witnesses.jsonl'
                report=self.witness(folder,path)
                if mode=='payload':(folder/'fixture.parquet').write_bytes(b'drift!!!')
                elif mode=='witness':path.write_bytes(path.read_bytes()+b'{}\n')
                elif mode=='count':report['rows']+=1
                else:report['witness_sha256']='0'*64
                with self.assertRaises(QualificationError):p.witnesses_unchanged(folder,path,report,guard=lambda:None,charge=lambda *a:None)

    def test_exact_wheel_regression_program_compiles_and_keeps_contract(self):
        code=p.reader_program(Path('/public/existing.whl'),Path('/private/frozen-source'))
        compile(code,'<F2 reader regression>','exec')
        self.assertIn("r.testsRun>=40",code);self.assertIn("startswith('/public/existing.whl/')",code)
        self.assertIn('tests.test_okx_venue_reader',code);self.assertNotIn('pip install',code)


if __name__=='__main__':unittest.main()
