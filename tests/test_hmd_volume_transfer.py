import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC=importlib.util.spec_from_file_location('transfer',Path(__file__).resolve().parents[1]/'tools/hmd_volume_transfer.py')
t=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(t)


class TransferTests(unittest.TestCase):
    def roots(self,root):
        for rel in t.ROOTS:(root/rel).mkdir(parents=True)
    def test_inventory_joint_cross_root_hardlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.roots(root);a=root/'storage/a';a.write_bytes(b'proof')
            os.link(a,root/'state/okx_historical/b')
            doc=t.inventory(root)
            self.assertEqual(doc['unique_bytes'],5)
            self.assertEqual(doc['links'],[['state/okx_historical/b','storage/a']])
    def test_external_link_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.roots(root);a=root/'storage/a';a.write_bytes(b'proof');os.link(a,root/'external')
            with self.assertRaisesRegex(RuntimeError,'external'):t.inventory(root)
    def test_symlink_rejected_without_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.roots(root);(root/'storage/link').symlink_to('/tmp')
            with self.assertRaisesRegex(RuntimeError,'symlink'):t.inventory(root)
    def test_hash_and_identity_detect_mutation(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'part';p.write_bytes(b'a');before=t.filekey(p.stat());digest=t.sha(p)
            p.write_bytes(b'b');self.assertNotEqual(t.sha(p),digest)
            # Some filesystems coalesce immediate writes into one timestamp
            # tick; explicitly advance fixture mtime rather than sleep.
            os.utime(p,ns=(before[3],before[3]+1000000))
            self.assertNotEqual(t.filekey(p.stat()),before)
    def test_compressed_inventory_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'manifest.gz';doc={'path':'state/okx_historical','groups':[['a','b']]}
            t.gzwrite(p,doc);self.assertEqual(t.gzread(p),doc)
    def test_no_destructive_or_unbounded_rsync_interface(self):
        text=Path(t.__file__).read_text()
        self.assertNotIn("'--delete'",text);self.assertNotIn("'--remove-source-files'",text)
        self.assertIn("'--bwlimit=40960'",text);self.assertIn("'--numeric-ids'",text)


if __name__=='__main__':unittest.main()
