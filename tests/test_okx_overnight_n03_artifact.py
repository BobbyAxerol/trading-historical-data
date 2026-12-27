"""Tiny synthetic ZIP fixtures; do not build/import/install a real reader."""
import hashlib
from pathlib import Path
import stat
import tempfile
import unittest
import warnings
import zipfile

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n03_artifact as n

VERSION='0.1.0rc11'
PREFIX='primus_historical_market_data-'+VERSION+'.dist-info/'
MODULES={'data_loader.py':b'# synthetic reader\n','storage_manifest.py':b'# synthetic manifest\n',
    'loaders/__init__.py':b'','primus/historical_market_data/__init__.py':b'# synthetic namespace\n'}
PINS={key:hashlib.sha256(value).hexdigest() for key,value in MODULES.items()}
METADATA=('Metadata-Version: 2.4\nName: primus-historical-market-data\nVersion: '+VERSION
    +'\nRequires-Python: <3.14,>=3.12\n'+''.join('Requires-Dist: '+item+'\n' for item in sorted(n.DEPENDENCIES))+'\n').encode()
WHEEL=b'Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n'


class N03ArtifactTests(unittest.TestCase):
    def wheel(self,root,*,changes=None,remove=(),extras=()):
        files=dict(MODULES,**{PREFIX+'METADATA':METADATA,PREFIX+'WHEEL':WHEEL,PREFIX+'RECORD':b''})
        files.update(changes or {})
        for name in remove:files.pop(name)
        path=root/f'primus_historical_market_data-{VERSION}-py3-none-any.whl'
        with zipfile.ZipFile(path,'w',compression=zipfile.ZIP_DEFLATED) as archive:
            for name,raw in [*files.items(),*extras]:archive.writestr(name,raw)
        return path

    def audit(self,path,**options):
        args=dict(reader_pins=PINS,version=VERSION,guard=lambda:None,charge=lambda size:None);args.update(options)
        return n.audit_wheel(path,**args)

    def test_exact_code_pins_metadata_dependencies_and_pure_tag_without_execution(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=self.wheel(root);charges=[]
            result=self.audit(path,charge=charges.append)
            self.assertEqual(result['code_modules'],4)
            self.assertEqual(result['sha256'],hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertFalse(result['consumer_released']);self.assertFalse(result['user_environment_changed'])
            self.assertEqual(result['network_requests'],0);self.assertGreater(sum(charges),path.stat().st_size)
            self.assertEqual(list(root.iterdir()),[path])

    def test_missing_changed_or_extra_reader_code_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.assertRaisesRegex(QualificationError,'ALL_READER_MODULES'):
                self.audit(self.wheel(root,remove=['loaders/__init__.py']))
            for changes in ({'data_loader.py':b'# changed'}, {'loaders/hidden.py':b'print("NO")'}):
                with self.assertRaisesRegex(QualificationError,'CODE_EQUALS_REVIEWED_SOURCE'):
                    self.audit(self.wheel(root,changes=changes))

    def test_private_scripts_binaries_pth_traversal_or_console_entrypoint_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name in ('collectors/private.py','tools/install.py','startup.pth','loaders/extension.so',
                '../outside.py',PREFIX+'entry_points.txt',PREFIX+'licenses/evil.so'):
                with self.assertRaises(QualificationError):self.audit(self.wheel(root,changes={name:b'not executed'}))

    def test_wrong_version_dependency_python_or_platform_tag_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for original,replacement in ((b'Version: '+VERSION.encode(),b'Version: 99.0'),
                (b'duckdb==1.5.5',b'duckdb==0.0'),(b'<3.14,>=3.12',b'>=3.10')):
                with self.assertRaisesRegex(QualificationError,'METADATA_AND_DEPENDENCIES'):
                    self.audit(self.wheel(root,changes={PREFIX+'METADATA':METADATA.replace(original,replacement)}))
            with self.assertRaisesRegex(QualificationError,'PURE_PYTHON_WHEEL_TAG'):
                self.audit(self.wheel(root,changes={PREFIX+'WHEEL':WHEEL.replace(b'py3-none-any',b'cp312-linux_x86_64')}))

    def test_zip_duplicate_symlink_or_missing_record_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with warnings.catch_warnings():
                warnings.simplefilter('ignore',UserWarning)
                path=self.wheel(root,extras=[('data_loader.py',b'collision')])
            with self.assertRaisesRegex(QualificationError,'DUPLICATE_CAP'):self.audit(path)
            info=zipfile.ZipInfo('loaders/linked.py');info.external_attr=(stat.S_IFLNK|0o777)<<16
            with self.assertRaisesRegex(QualificationError,'SAFE_CODE_ONLY_ZIP'):
                self.audit(self.wheel(root,extras=[(info,b'/etc/passwd')]))
            with self.assertRaisesRegex(QualificationError,'ALL_READER_MODULES'):
                self.audit(self.wheel(root,remove=[PREFIX+'RECORD']))

    def backend(self,root,collision=False,wrong_project=False):
        wheelhouse=root/'wheelhouse';wheelhouse.mkdir();lock=b''
        for ordinal,name in enumerate(n.BACKENDS):
            path=wheelhouse/name
            with zipfile.ZipFile(path,'w') as archive:
                archive.writestr('same.py' if collision else f'backend{ordinal}/__init__.py',b'# synthetic backend only\n')
                project,version=name.split('-')[:2]
                archive.writestr(f'{project}-{version}.dist-info/METADATA',
                    f'Name: {"wrong-project" if wrong_project and ordinal==1 else project}\nVersion: {version}\n')
            lock+=b'--hash=sha256:'+hashlib.sha256(path.read_bytes()).hexdigest().encode()+b'\n'
        return wheelhouse,lock

    def test_three_hash_locked_backend_wheels_extract_only_into_new_private_directory(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);house,lock=self.backend(root);target=root/'backend';charges=[]
            proof=n.extract_backend(house,lock,target,guard=lambda:None,charge=charges.append)
            self.assertEqual(len(proof['wheels']),3);self.assertEqual(len(list(target.rglob('*.py'))),3)
            self.assertEqual(proof['network_requests'],0);self.assertFalse(proof['user_environment_changed'])
            self.assertGreater(sum(charges),0)
            with self.assertRaisesRegex(QualificationError,'NEW_PRIVATE_BACKEND'):
                n.extract_backend(house,lock,target,guard=lambda:None,charge=charges.append)

    def test_bad_backend_hash_stops_before_directory_creation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);house,lock=self.backend(root);target=root/'backend'
            with self.assertRaisesRegex(QualificationError,'OFFLINE_BACKEND_HASH'):
                n.extract_backend(house,b'--hash=sha256:'+b'0'*64,target,guard=lambda:None,charge=lambda count:None)
            self.assertFalse(target.exists())

    def test_backend_identity_must_match_name_and_version_not_any_hash_in_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);house,lock=self.backend(root,wrong_project=True);target=root/'backend'
            with self.assertRaisesRegex(QualificationError,'BACKEND_DISTRIBUTION_METADATA'):
                n.extract_backend(house,lock,target,guard=lambda:None,charge=lambda count:None)
            self.assertFalse(target.exists())

    def test_backend_collision_stops_before_directory_creation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);house,lock=self.backend(root,collision=True);target=root/'backend'
            with self.assertRaisesRegex(QualificationError,'COLLISION'):
                n.extract_backend(house,lock,target,guard=lambda:None,charge=lambda count:None)
            self.assertFalse(target.exists())

    def test_actual_byte_cap_or_symlink_is_rejected_without_extraction(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=self.wheel(root);link=root/'linked.whl';link.symlink_to(path)
            for candidate,cap in ((link,2*n.MIB),(path,1)):
                with self.assertRaisesRegex(QualificationError,'BOUNDED_PHYSICAL_WHEEL'):
                    n.load_zip(candidate,byte_cap=cap,expanded_cap=8*n.MIB,guard=lambda:None,charge=lambda count:None)


if __name__=='__main__':unittest.main()
