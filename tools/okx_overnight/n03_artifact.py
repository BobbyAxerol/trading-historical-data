"""Bounded offline N03 artifact helpers, NOT a build/release/install grant.

Explicit approved callers own N02 PASS, phase/resource guards and matching
installed-wheel/user tests. No HTTP, shell, user environment or canonical write.
Backend extraction is only into a NEW private directory. Wheel auditing never
executes wheel code and requires every reader source module to match its pin.
"""
from email.parser import BytesParser
import hashlib
import io
from pathlib import Path,PurePosixPath
import re
import stat
import zipfile

from collectors.okx.nonbook_t1 import require

MIB=1024**2
BACKENDS=('setuptools-80.10.2-py3-none-any.whl','wheel-0.46.3-py3-none-any.whl',
    'packaging-26.3-py3-none-any.whl')
DEPENDENCIES={'duckdb==1.5.5','pandas==2.3.3','pyarrow==24.0.0'}


def member(info):
    path=PurePosixPath(info.filename)
    require(info.filename==str(path) and not path.is_absolute() and path.parts
        and '..' not in path.parts and '\\' not in info.filename
        and not any(ord(c)<32 for c in info.filename) and len(info.filename)<=512
        and not info.is_dir() and not info.flag_bits&1
        and stat.S_IFMT(info.external_attr>>16) in (0,stat.S_IFREG),'N03_SAFE_CODE_ONLY_ZIP_MEMBER')
    return info.filename


def reader_module(name):
    parts=PurePosixPath(name).parts
    return (name in {'data_loader.py','storage_manifest.py'} or
        (len(parts)>1 and parts[0] in {'loaders','primus'}
            and all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',p) for p in parts[:-1])
            and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*\.py',parts[-1]) is not None))


def load_zip(path,*,byte_cap,expanded_cap,guard,charge):
    path=Path(path)
    require(path.resolve()==path and path.is_file() and not path.is_symlink()
        and 0<path.stat().st_size<=byte_cap,'N03_BOUNDED_PHYSICAL_WHEEL')
    guard();before=path.stat();raw=path.read_bytes();charge(len(raw))
    after=path.stat()
    require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)
        ==(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns),'N03_WHEEL_CHANGED_DURING_READ')
    archive=zipfile.ZipFile(io.BytesIO(raw));infos=archive.infolist()
    try:
        require(0<len(infos)<=2048 and len({info.filename for info in infos})==len(infos)
            and sum(info.file_size for info in infos)<=expanded_cap,'N03_WHEEL_EXPANSION_OR_DUPLICATE_CAP')
        for info in infos:member(info)
    except BaseException:archive.close();raise
    return archive,hashlib.sha256(raw).hexdigest()


def extract_backend(wheelhouse,lock_bytes,destination,*,guard,charge):
    """Reuse exact hash-locked local build dependencies, never pip/network."""
    require(type(lock_bytes) is bytes and 0<len(lock_bytes)<=MIB,'N03_BUILD_LOCK_BYTES_REQUIRED')
    pins=set(re.findall(rb'--hash=sha256:([0-9a-f]{64})',lock_bytes))
    require(pins,'N03_HASH_LOCK_REQUIRED')
    target=Path(destination)
    require(target.is_absolute() and target.resolve()==target and not target.exists(),'N03_NEW_PRIVATE_BACKEND_ONLY')
    wheelhouse=Path(wheelhouse)
    require(wheelhouse.is_absolute() and wheelhouse.resolve()==wheelhouse and wheelhouse.is_dir(),'N03_PHYSICAL_BACKEND_WHEELHOUSE')
    prepared=[]
    # Verify ALL archive hashes/headers before creating the new directory.
    # EOF/CRC is checked when each member is read. This is a small
    # code-only memory bound, never market data or a payload-sized allocation.
    try:
        seen=set();total=0;used=[]
        for name in BACKENDS:
            archive,digest=load_zip(wheelhouse/name,byte_cap=8*MIB,expanded_cap=8*MIB,guard=guard,charge=charge)
            prepared.append(archive);require(digest.encode() in pins,'N03_PINNED_OFFLINE_BACKEND_HASH')
            project,version=name.split('-')[:2]
            metadata_name=f'{project}-{version}.dist-info/METADATA'
            require(metadata_name in archive.namelist()
                and archive.getinfo(metadata_name).file_size<=65536,'N03_EXACT_BACKEND_DISTRIBUTION_METADATA')
            metadata=archive.read(metadata_name);charge(len(metadata));fields=BytesParser().parsebytes(metadata)
            require(fields.get_all('Name')==[project] and fields.get_all('Version')==[version],
                'N03_EXACT_BACKEND_DISTRIBUTION_METADATA')
            for info in archive.infolist():
                guard();relative=member(info)
                require(relative not in seen and info.file_size<=MIB,'N03_BACKEND_COLLISION_OR_MEMBER_CAP')
                seen.add(relative);total+=info.file_size
                require(total<=24*MIB,'N03_AGGREGATE_BACKEND_EXPANSION_CAP')
            used.append(dict(filename=name,sha256=digest))
        target.mkdir(parents=True,mode=0o750)
        for archive in prepared:
            for info in archive.infolist():
                guard();raw=archive.read(info);charge(len(raw))
                require(len(raw)==info.file_size,'N03_BACKEND_EOF_AND_CRC')
                path=target/info.filename;path.parent.mkdir(parents=True,exist_ok=True,mode=0o750)
                with path.open('xb') as stream:stream.write(raw)
        return dict(status='OFFLINE_BACKEND_ONLY_NOT_WHEEL_OR_PUBLICATION',wheels=used,
            expanded_bytes=total,network_requests=0,user_environment_changed=False)
    finally:
        for archive in prepared:archive.close()


def audit_wheel(path,*,reader_pins,version,guard,charge):
    """Hash every code module/metadata; reject private code, pth or binaries."""
    require(re.fullmatch(r'0\.1\.0rc[0-9]+',version) is not None
        and type(reader_pins) is dict and 2<=len(reader_pins)<=512
        and {'data_loader.py','storage_manifest.py'}<=reader_pins.keys()
        and all(reader_module(name) and re.fullmatch('[0-9a-f]{64}',pin) is not None
            for name,pin in reader_pins.items()),'N03_EXACT_READER_SOURCE_INVENTORY')
    path=Path(path)
    require(path.name==f'primus_historical_market_data-{version}-py3-none-any.whl','N03_VERSIONED_READER_WHEEL_NAME')
    prefix=f'primus_historical_market_data-{version}.dist-info/'
    archive,digest=load_zip(path,byte_cap=2*MIB,expanded_cap=8*MIB,guard=guard,charge=charge)
    found=set();metadata=wheel_metadata=None;total=0;record=False
    with archive:
        for info in archive.infolist():
            guard();name=member(info);require(info.file_size<=MIB,'N03_READER_MEMBER_CAP')
            code=reader_module(name)
            require(code or (name.startswith(prefix) and
                (name[len(prefix):] in {'METADATA','WHEEL','RECORD','top_level.txt'}
                    or name[len(prefix):] in {'licenses/LICENSE','licenses/LICENSE.txt','licenses/LICENSE.md',
                        'licenses/NOTICE','licenses/COPYING'})),'N03_NO_PRIVATE_CODE_BINARY_PTH_OR_ENTRYPOINT')
            raw=archive.read(info);charge(len(raw));total+=len(raw)
            if code:
                require(name in reader_pins and hashlib.sha256(raw).hexdigest()==reader_pins[name],
                    'N03_WHEEL_CODE_EQUALS_REVIEWED_SOURCE')
                found.add(name)
            elif name==prefix+'METADATA':metadata=raw
            elif name==prefix+'WHEEL':wheel_metadata=raw
            elif name==prefix+'RECORD':record=True
        require(found==set(reader_pins) and metadata is not None and wheel_metadata is not None and record,
            'N03_ALL_READER_MODULES_PRESENT')
    fields=BytesParser().parsebytes(metadata)
    require(fields.get_all('Name')==['primus-historical-market-data'] and fields.get_all('Version')==[version]
        and len(fields.get_all('Requires-Python',[]))==1
        and set(fields['Requires-Python'].replace(' ','').split(','))=={'>=3.12','<3.14'}
        and len(fields.get_all('Requires-Dist',[]))==3
        and set(fields.get_all('Requires-Dist',[]))==DEPENDENCIES,'N03_EXACT_READER_METADATA_AND_DEPENDENCIES')
    wheel_fields=BytesParser().parsebytes(wheel_metadata)
    require(wheel_fields.get_all('Wheel-Version')==['1.0'] and wheel_fields.get_all('Root-Is-Purelib')==['true']
        and wheel_fields.get_all('Tag')==['py3-none-any'],'N03_EXACT_PURE_PYTHON_WHEEL_TAG')
    return dict(status='OFFLINE_CODE_ONLY_WHEEL_PIN_PASS_NOT_INSTALLED_OR_RELEASED',
        sha256=digest,version=version,code_modules=len(found),expanded_bytes=total,
        network_requests=0,user_environment_changed=False,consumer_released=False)
