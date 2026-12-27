"""Frozen N03 package/test inputs, not execution or publication authority.

Add only the three declared packaging assets to the existing AST closure.
Include ALL reader modules explicitly (including dynamic namespace exports),
never collector runtime data, .env, private state or arbitrary config files.
"""
import hashlib
import io
from pathlib import Path
import re
import tomllib
import zipfile

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.n02_bundle import CAP,closure
from tools.okx_overnight.n03_artifact import reader_module

ASSETS=('pyproject.toml','README.md','requirements-build.lock')
TESTS=('tests.test_storage_manifest','tests.test_package_namespace','tests.test_data_loader_parquet',
    'tests.test_okx_nonbook_reader','tests.test_okx_nonbook_contract','tests.test_okx_nonbook_acceptance',
    'tests.test_okx_snapshot_catalog','tests.test_okx_reference_reader','tests.test_okx_archive_reader',
    'tests.test_okx_nonbook_io','tests.test_okx_overnight_n03_projection',
    'tests.test_okx_overnight_n03_artifact','tests.test_okx_overnight_n03_shadow',
    'tests.test_okx_overnight_n03_probe','tests.test_okx_overnight_n03_bundle',
    'tests.test_okx_overnight_n03_package','tests.test_okx_overnight_n03_authority',
    'tests.test_okx_overnight_n03_contract','tests.test_okx_overnight_n03_acl',
    'tests.test_okx_overnight_n03_worker','tests.test_okx_overnight_n03_control')


def validate_project(raw,*,version):
    require(type(raw) is bytes and 0<len(raw)<=65536
        and isinstance(version,str) and re.fullmatch(r'0\.1\.0rc[0-9]+',version),
        'N03_BOUNDED_VERSIONED_PROJECT_BYTES')
    doc=tomllib.loads(raw.decode('utf-8'));project=doc['project']
    require(set(doc)=={'build-system','project','tool'}
        and set(project)<={'name','version','description','requires-python','dependencies'}
        and set(doc['tool'])=={'setuptools'}
        and set(doc['tool']['setuptools'])=={'py-modules','packages'}
        and set(doc['tool']['setuptools']['packages'])=={'find'}
        and set(doc['tool']['setuptools']['packages']['find'])<={'include','exclude'}
        and project['name']=='primus-historical-market-data' and project['version']==version
        and project['requires-python']=='>=3.12,<3.14'
        and set(project['dependencies'])=={'duckdb==1.5.5','pandas==2.3.3','pyarrow==24.0.0'}
        and len(project['dependencies'])==3
        and doc['build-system']=={'requires':['setuptools>=80'],'build-backend':'setuptools.build_meta'}
        and doc['tool']['setuptools']['py-modules']==['data_loader','storage_manifest']
        and doc['tool']['setuptools']['packages']['find']['include']==['primus*','loaders*'],
        'N03_EXACT_READER_BUILD_CONTRACT')
    return doc


def pack(files,*,version):
    require(type(files) is dict and files and set(ASSETS)<=files.keys()
        and all(type(raw) is bytes for raw in files.values())
        and sum(map(len,files.values()))<=CAP,'N03_BUNDLE_EXPANSION_CAP')
    validate_project(files['pyproject.toml'],version=version)
    output=io.BytesIO();pins={};readers={}
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as archive:
        for name,raw in sorted(files.items()):
            path=Path(name)
            require(isinstance(name,str) and name==path.as_posix() and not path.is_absolute()
                and '..' not in path.parts and '\\' not in name and len(raw)<=1024**2
                and (name in ASSETS or path.suffix=='.py' and
                    (name in {'data_loader.py','storage_manifest.py'} or
                        path.parts[0] in {'loaders','primus','collectors','tests','tools'})),
                'N03_DECLARED_CODE_AND_BUILD_ASSETS_ONLY')
            info=zipfile.ZipInfo(name,date_time=(2026,11,13,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
            archive.writestr(info,raw);pins[name]=hashlib.sha256(raw).hexdigest()
            if reader_module(name):readers[name]=pins[name]
    require({'data_loader.py','storage_manifest.py','loaders/__init__.py',
        'primus/historical_market_data/__init__.py'}<=readers.keys() and len(readers)<=512,
        'N03_ALL_DYNAMIC_READER_MODULES_REQUIRED')
    body=output.getvalue();require(len(body)<=CAP,'N03_BUNDLE_COMPRESSED_CAP')
    return body,dict(source_sha256=pins,reader_sha256=readers,version=version)


def source(root,*,version,extra_roots=()):
    root=Path(root);require(root.is_absolute() and root.resolve()==root,'N03_PHYSICAL_CHECKOUT')
    readers=['data_loader.py','storage_manifest.py']
    for folder in ('loaders','primus'):
        readers.extend(path.relative_to(root).as_posix() for path in (root/folder).rglob('*.py'))
    files=closure(root,[*readers,'tools/okx_overnight/n03_package.py',
        *[name.replace('.','/')+'.py' for name in TESTS],*extra_roots])
    for name in ASSETS:
        path=root/name;require(path.resolve()==path and path.is_file() and path.stat().st_size<=1024**2,
            'N03_PHYSICAL_DECLARED_BUILD_ASSET')
        files[name]=path.read_bytes()
    return pack(files,version=version)
