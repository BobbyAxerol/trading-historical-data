"""Tiny synthetic AST/ZIP fixtures; not dependency install/data acceptance."""
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.n02_bundle import closure,pack,CAP


class N02BundleTests(unittest.TestCase):
    def fixture(self,root,name,body):
        path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text(body)

    def test_relative_and_absolute_local_dependencies_including_package_init(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            self.fixture(root,'tools/one.py','from collectors.okx import leaf\nimport json\n')
            self.fixture(root,'collectors/__init__.py','')
            self.fixture(root,'collectors/okx/__init__.py','')
            self.fixture(root,'collectors/okx/leaf.py','from .other import value\n')
            self.fixture(root,'collectors/okx/other.py','value=1\n')
            actual=closure(root,['tools/one.py'])
            self.assertEqual(set(actual),{'tools/one.py','collectors/__init__.py',
                'collectors/okx/__init__.py','collectors/okx/leaf.py','collectors/okx/other.py'})
            self.assertNotIn('json.py',actual)

    def test_does_not_import_selected_source_and_pack_is_deterministic(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.fixture(root,'tools/one.py','raise RuntimeError("do not execute")\n')
            actual=closure(root,['tools/one.py']);first,pins=pack(actual);second,_=pack(actual)
            self.assertEqual(first,second);self.assertEqual(len(pins['tools/one.py']),64)

    def test_missing_dynamic_root_path_escape_or_symlink_blocked(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);self.fixture(root,'tools/one.py','')
            (root/'tools/link.py').symlink_to(root/'tools/one.py')
            for name in ('tools/missing.py','../escape.py','/absolute.py','tools/link.py'):
                with self.assertRaises(QualificationError):closure(root,[name])
            with self.assertRaises(QualificationError):pack({'../escape.py':b''})

    def test_expansion_cap_applies_before_zip_compression(self):
        with self.assertRaisesRegex(QualificationError,'EXPANSION_CAP'):
            pack({'tools/large.py':b'x'*(CAP+1)})


if __name__=='__main__':unittest.main()
