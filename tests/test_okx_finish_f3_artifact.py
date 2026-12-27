"""Generated F3 packaging fixtures; never build/install a wheel or use native codecs."""
import copy
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.catalog import QualificationError
from tests.test_storage_manifest import manifest
from tests.test_okx_overnight_n03_bundle import PROJECT
from tools.okx_overnight import f_finish_f3_artifact as p


class ArtifactTests(unittest.TestCase):
    def files(self):
        return {'pyproject.toml':PROJECT,'README.md':b'committed fixture only\n',
            'requirements-build.lock':b'fixture lock\n','data_loader.py':b'# fixture reader\n',
            'storage_manifest.py':b'# fixture manifest\n','loaders/__init__.py':b'',
            'primus/historical_market_data/__init__.py':b'','tools/never.py':b'raise RuntimeError("NOT_EXECUTED")\n'}

    def test_only_private_project_version_changes_and_original_mapping_survives(self):
        files=self.files();before=copy.deepcopy(files)
        prepared,raw,proof=p.inputs(files,previous=manifest(),version='0.1.0rc13')
        self.assertEqual(files,before);self.assertNotEqual(prepared['pyproject.toml'],files['pyproject.toml'])
        self.assertEqual(proof['transformed_paths'],['pyproject.toml'])
        for name,body in files.items():
            self.assertEqual(proof['original_source_sha256'][name],hashlib.sha256(body).hexdigest())
            if name!='pyproject.toml':self.assertEqual(prepared[name],body)
        self.assertEqual(proof['source_zip_sha256'],hashlib.sha256(raw).hexdigest())
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            self.assertEqual(z.read('pyproject.toml'),prepared['pyproject.toml'])
        self.assertFalse(proof['checkout_changed']);self.assertFalse(proof['consumer_released'])

    def test_exact_same_inputs_are_deterministic_and_different_code_is_not_same_pin(self):
        f=self.files();a=p.inputs(f,previous=manifest(),version='0.1.0rc13')
        self.assertEqual(a,p.inputs(f,previous=manifest(),version='0.1.0rc13'))
        f['data_loader.py']+=b'# changed fixture\n'
        self.assertNotEqual(a[2]['source_zip_sha256'],p.inputs(f,previous=manifest(),version='0.1.0rc13')[2]['source_zip_sha256'])

    def test_released_version_and_invalid_dependency_or_build_hook_refuse(self):
        previous=manifest();previous['datasets'][0]['reader_version']='0.1.0rc13'
        with self.assertRaises(QualificationError):p.inputs(self.files(),previous=previous,version='0.1.0rc13')
        for old,new in ((b'duckdb==1.5.5',b'duckdb>=1'),(b'setuptools.build_meta',b'other.backend')):
            f=self.files();f['pyproject.toml']=f['pyproject.toml'].replace(old,new)
            with self.assertRaises(QualificationError):p.inputs(f,previous=manifest(),version='0.1.0rc13')
        f=self.files();f['pyproject.toml']+=b'\n[project.scripts]\nunsafe="private:run"\n'
        with self.assertRaises(QualificationError):p.inputs(f,previous=manifest(),version='0.1.0rc13')

    def test_secret_runtime_or_unbounded_source_refused_before_build(self):
        for name in ('.env','state/x.json','storage/x.parquet','loaders/x.so','../escape.py'):
            f=self.files();f[name]=b'generated never actual secret'
            with self.subTest(name=name),self.assertRaises(QualificationError):p.inputs(f,previous=manifest(),version='0.1.0rc13')
        f=self.files();f['README.md']=b'x'*(p.MIB+1)
        with self.assertRaises(QualificationError):p.inputs(f,previous=manifest(),version='0.1.0rc13')

    def test_missing_dynamic_namespace_or_asset_refused(self):
        for name in ('README.md','requirements-build.lock','primus/historical_market_data/__init__.py'):
            f=self.files();f.pop(name)
            with self.subTest(name=name),self.assertRaises(QualificationError):p.inputs(f,previous=manifest(),version='0.1.0rc13')

    def test_unfrozen_input_pin_never_creates_work_or_starts_backend(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);work=root/'work'
            with patch.object(p.artifact,'extract_backend') as backend,patch.object(p.package,'child') as child:
                with self.assertRaisesRegex(QualificationError,'EXACT_FROZEN_BUILD_INPUTS'):
                    p.build(self.files(),previous=manifest(),version='0.1.0rc13',expected_input_sha256='0'*64,
                        wheelhouse=root,work=work,guard=lambda:None,charge=lambda n:None)
                backend.assert_not_called();child.assert_not_called();self.assertFalse(work.exists())

    def test_existing_or_symlinked_private_work_is_not_overwritten(self):
        files=self.files();_,_,proof=p.inputs(files,previous=manifest(),version='0.1.0rc13')
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);old=root/'old';old.mkdir();alias=root/'alias';alias.symlink_to(old)
            for work in (old,alias/'new'):
                with self.subTest(work=work),self.assertRaises(QualificationError):
                    p.build(files,previous=manifest(),version='0.1.0rc13',expected_input_sha256=proof['source_zip_sha256'],
                        wheelhouse=root,work=work,guard=lambda:None,charge=lambda n:None)


if __name__=='__main__':unittest.main()
