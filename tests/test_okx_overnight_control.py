"""Pure launch/security and safe metadata accounting fixtures."""
from pathlib import Path
import tempfile
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import control as c
from tools.okx_overnight.n01_worker import tree_bytes


class ControlTests(unittest.TestCase):
    def test_frozen_bootstrap_has_hash_path_and_expansion_cap(self):
        result=c.bootstrap('a'*64)
        self.assertEqual(result[:3],['-I','-B','-c'])
        self.assertIn("/n/n01-a1-source.zip",result[3]);self.assertIn('4194304',result[3])
        with self.assertRaises(QualificationError):c.bootstrap('not-a-hash')

    def test_argv_preserves_resources_no_build_pull_or_checkout_mount(self):
        args=c.argv('a'*64)
        for flag,value in (('--pull','never'),('--restart','no'),('--cpus','2'),('--memory','2g'),
            ('--memory-swap','2g'),('--pids-limit','128'),('--user','1000:1000')):
            self.assertEqual(args[args.index(flag)+1],value)
        self.assertIn('--read-only',args)
        self.assertFalse(any('src=/srv/primus/src' in arg for arg in args))
        self.assertEqual(args[args.index('--entrypoint')+1],'python')

    def test_source_and_tests_exactly_include_new_authority_dispatch(self):
        self.assertIn('tools/okx_overnight/n01.py',c.SOURCES)
        self.assertIn('collectors/okx/nonbook_deadline.py',c.SOURCES)
        self.assertIn('collectors/okx/nonbook_a1_gate.py',c.SOURCES)
        self.assertEqual(len(c.SOURCES),len(set(c.SOURCES)))

    def test_tree_counts_partial_output_and_refuses_symlink(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'partial').write_bytes(b'123')
            (root/'child').mkdir();(root/'child/x').write_bytes(b'45')
            self.assertEqual(tree_bytes(root),5)
            (root/'alias').symlink_to(root/'partial')
            with self.assertRaises(QualificationError):tree_bytes(root)


if __name__=='__main__':unittest.main()
