"""Tiny synthetic package ZIP fixtures; no build, codec or runtime access."""
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n03_bundle as n

PROJECT=b'''[build-system]
requires = ["setuptools>=80"]
build-backend = "setuptools.build_meta"
[project]
name = "primus-historical-market-data"
version = "0.1.0rc11"
requires-python = ">=3.12,<3.14"
dependencies = ["duckdb==1.5.5", "pandas==2.3.3", "pyarrow==24.0.0"]
[tool.setuptools]
py-modules = ["data_loader", "storage_manifest"]
[tool.setuptools.packages.find]
include = ["primus*", "loaders*"]
'''


class N03BundleTests(unittest.TestCase):
    def files(self):
        return {'pyproject.toml':PROJECT,'README.md':b'fixture\n','requirements-build.lock':b'fixture lock\n',
            'data_loader.py':b'# fixture\n','storage_manifest.py':b'# fixture\n',
            'loaders/__init__.py':b'','primus/historical_market_data/__init__.py':b'',
            'tools/one.py':b'raise RuntimeError("NEVER EXECUTE DURING PACK")\n'}

    def test_deterministic_zip_all_assets_and_dynamic_reader_pins_without_import(self):
        files=self.files();first,proof=n.pack(files,version='0.1.0rc11');second,again=n.pack(files,version='0.1.0rc11')
        self.assertEqual(first,second);self.assertEqual(proof,again)
        with zipfile.ZipFile(io.BytesIO(first)) as archive:
            self.assertEqual(set(archive.namelist()),set(files))
            for name,raw in files.items():
                self.assertEqual(archive.read(name),raw)
                self.assertEqual(proof['source_sha256'][name],hashlib.sha256(raw).hexdigest())
        self.assertEqual(set(proof['reader_sha256']),{'data_loader.py','storage_manifest.py',
            'loaders/__init__.py','primus/historical_market_data/__init__.py'})

    def test_missing_asset_or_dynamic_namespace_refused(self):
        for name in (*n.ASSETS,'primus/historical_market_data/__init__.py'):
            files=self.files();files.pop(name)
            with self.subTest(name=name),self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')

    def test_secrets_runtime_data_path_escape_or_binary_are_not_assets(self):
        for name in ('.env','state/data.json','storage/x.parquet','../../escape.py','/absolute.py','loaders/extension.so','.ssh/key.py'):
            files=self.files();files[name]=b'not read from real host'
            with self.subTest(name=name),self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')

    def test_wrong_project_version_python_backend_dependency_or_package_scope_refused(self):
        for first,second in ((b'0.1.0rc11',b'0.1.0rc10'),(b'duckdb==1.5.5',b'duckdb>=1'),
            (b'<3.14',b'<4'),(b'setuptools.build_meta',b'other.backend'),(b'"loaders*"',b'"collectors*"')):
            files=self.files();files['pyproject.toml']=PROJECT.replace(first,second)
            with self.subTest(value=second),self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')

    def test_oversized_declared_member_or_total_refused_before_compression(self):
        files=self.files();files['README.md']=b'x'*(1024**2+1)
        with self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')
        files=self.files();files.update({f'tools/x{i}.py':b'x'*1024**2 for i in range(4)})
        with self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')

    def test_dynamic_build_hook_or_entrypoint_cannot_hide_in_an_otherwise_valid_project(self):
        for trailer in (b'\n[tool.setuptools.cmdclass]\nwheel = "private.run"\n',
            b'\n[project.scripts]\nunsafe = "private:main"\n'):
            files=self.files();files['pyproject.toml']+=trailer
            with self.assertRaises(QualificationError):n.pack(files,version='0.1.0rc11')

    def test_source_reads_explicit_assets_and_reader_roots_without_importing_modules(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);files=self.files()
            for name,raw in files.items():
                path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
            with patch.object(n,'closure',return_value={key:raw for key,raw in files.items() if key.endswith('.py')}) as ast:
                n.source(root,version='0.1.0rc11')
            roots=ast.call_args.args[1]
            self.assertIn('primus/historical_market_data/__init__.py',roots)
            self.assertIn('tools/okx_overnight/n03_package.py',roots)
            (root/'README.md').unlink();(root/'README.md').symlink_to(root/'requirements-build.lock')
            with self.assertRaises(QualificationError):n.source(root,version='0.1.0rc11')


if __name__=='__main__':unittest.main()
