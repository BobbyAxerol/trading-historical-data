import importlib.util
import os
from pathlib import Path
import tempfile
import sqlite3
import unittest

SPEC=importlib.util.spec_from_file_location('cutover',Path(__file__).resolve().parents[1]/'tools/hmd_volume_cutover.py')
c=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(c)


class CutoverTests(unittest.TestCase):
    def test_unknown_writer_blocks_but_reader_does_not(self):
        info=dict(Name='/unexpected',Mounts=[dict(Source=str(c.LOCAL/'storage'),RW=True)])
        self.assertEqual(c.unknown_writers([info],{}),['/unexpected'])
        self.assertEqual(c.unknown_writers([info],{'unexpected':{}}),[])
        info['Mounts'][0]['RW']=False
        self.assertEqual(c.unknown_writers([info],{}),[])
    def test_sqlite_stopped_copy_check_without_target_mutation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/'ledger.sqlite'
            with sqlite3.connect(str(p)) as db:db.execute('CREATE TABLE proof (v INTEGER)')
            before=p.read_bytes()
            result=c.sqlite_checks(dict(files={'ledger.sqlite':{}}),root/'evidence',root)
            self.assertEqual(result,[dict(path='ledger.sqlite',quick_check='ok')])
            self.assertEqual(p.read_bytes(),before)
    def test_bad_database_not_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'bad.sqlite').write_bytes(b'not a database')
            with self.assertRaises(sqlite3.DatabaseError):
                c.sqlite_checks(dict(files={'bad.sqlite':{}}),root/'evidence',root)
    def test_unchanged_cached_inode_avoids_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/'part';p.write_bytes(b'a');ident=c.list_key(p.stat())
            snapshot=dict(files={'part':dict(identity=ident)},links=[])
            cache={'part':dict(source_identity=ident,target_identity=ident)}
            self.assertEqual(c.changed_paths(snapshot,cache,volume=root),set())
    def test_missing_or_changed_files_force_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/'part';p.write_bytes(b'a');ident=c.list_key(p.stat())
            snapshot=dict(files={'part':dict(identity=ident),'missing':dict(identity=ident)},links=[])
            self.assertEqual(c.changed_paths(snapshot,{},volume=root),{'part','missing'})
    def test_link_mismatch_reprocesses_whole_class(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for n in ('a','b'):(root/n).write_bytes(b'same')
            files={n:dict(identity=c.list_key((root/n).stat())) for n in ('a','b')}
            cache={n:dict(source_identity=v['identity'],target_identity=v['identity']) for n,v in files.items()}
            snapshot=dict(files=files,links=[['a','b']])
            self.assertEqual(c.changed_paths(snapshot,cache,volume=root),{'a','b'})
    def test_unit_guard_dependency_and_no_forced_kill(self):
        root=Path(__file__).resolve().parents[1]
        text=(root/'configs/systemd/primus-hmd-volume-services.service').read_text()
        self.assertIn('ExecStartPre=',text);self.assertIn('--require-active',text)
        self.assertIn('BindsTo=',text);self.assertIn('SendSIGKILL=no',text)
        self.assertIn('After=docker.service',text)


if __name__=='__main__':unittest.main()
