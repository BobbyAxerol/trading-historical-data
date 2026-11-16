"""Exact allocated-byte equivalence, not a performance/admission claim."""
import os
from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight import a1_meter as old,f_finish_f2m_metadata as new


class MetadataTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.a=self.root/'a';self.b=self.root/'b'
        self.a.mkdir();self.b.mkdir()
    def compare(self):
        expected=old.allocation_many([self.a,self.b])
        self.assertEqual(new.allocation_many([self.a,self.b]),expected['output_bytes']+expected['temp_bytes'])
    def test_empty(self):self.compare()
    def test_nested_allocated_sparse_temporary_and_shared_inode(self):
        for index in range(20):
            (self.a/str(index)).write_bytes(b'x'*(index*1000))
        (self.a/'_scratch').mkdir();(self.a/'_scratch/x').write_bytes(b'abc')
        (self.b/'candidate.sqlite').write_bytes(b'sqlite')
        with (self.b/'sparse').open('wb') as stream:stream.truncate(10**7)
        os.link(self.a/'1',self.b/'same-inode');self.compare()
    def test_512_diagnostic_files(self):
        (self.a/'events').mkdir()
        for index in range(512):(self.a/'events'/str(index)).write_bytes(b'{}')
        self.compare()
    def test_file_symlink_refused(self):
        (self.a/'target').write_bytes(b'x');(self.a/'link').symlink_to('target')
        with self.assertRaises(ValueError):new.allocation_many([self.a,self.b])
    def test_directory_symlink_refused(self):
        (self.a/'link').symlink_to(self.b,target_is_directory=True)
        with self.assertRaises(ValueError):new.allocation_many([self.a,self.b])
    def test_root_symlink_refused(self):
        path=self.root/'link';path.symlink_to(self.a,target_is_directory=True)
        with self.assertRaises(ValueError):new.allocation_many([path])
    def test_direct_selection_and_hardlink_charged_twice(self):
        (self.a/'x-receipt.json').write_bytes(b'{}')
        os.link(self.a/'x-receipt.json',self.a/'y-receipt.json')
        (self.a/'other').write_bytes(b'x'*9000);(self.a/'folder').mkdir()
        expected=sum(max(path.stat().st_size,path.stat().st_blocks*512)
            for path in self.a.iterdir() if path.name.endswith('-receipt.json'))
        self.assertEqual(new.direct_files(self.a,lambda name:name.endswith('-receipt.json')),expected)
    def test_direct_symlink_refused(self):
        (self.a/'link').symlink_to(self.b,target_is_directory=True)
        with self.assertRaises(ValueError):new.direct_files(self.a)


if __name__=='__main__':unittest.main()
