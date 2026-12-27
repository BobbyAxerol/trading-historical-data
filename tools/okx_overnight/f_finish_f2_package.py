"""Finite F2 publication primitives, NOT a launcher or acceptance grant.

Only the future frozen native publication child may call these on the exact
clean worker's private public-layout candidate. Reuse immutable-link, ACL,
verified-shard, package-child and published-schema helpers. No provider IO,
new wheel, environment change, manifest CAS, overwrite or evidence deletion.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import time

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.numeric_archive import sync_dir
from tools.okx_overnight import n03_acl as acl,n03_package as package,n03_shadow as inode
from tools.okx_overnight.authority import exclusive_bytes
from tools.okx_overnight.f_finish_f2_union import PREFIX

MIB=1024**2
META=('index.sqlite','release.json','qualification.json','snapshots.jsonl')
READER_TESTS=('tests.test_storage_manifest','tests.test_package_namespace',
    'tests.test_okx_venue_reader','tests.test_okx_snapshot_catalog')
CODECS={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}


def index_rows(index,*,guard):
    """Metadata only, at most100k bounded exact canonical part references."""
    with closing(sqlite3.connect(Path(index).as_uri()+'?mode=ro&immutable=1',uri=True,timeout=1)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA cache_size=-4096');db.set_progress_handler(lambda:(guard(),0)[1],10000)
        count=0
        for sid,path,digest,size,rows,first,last in db.execute(
                'SELECT series_id,path,sha,bytes,rows,first_ms,last_ms FROM parts ORDER BY rowid'):
            guard();count+=1;name=Path(path)
            require(count<=100000 and isinstance(path,str) and name.as_posix()==path
                and not name.is_absolute() and '..' not in name.parts and '\\' not in path
                and path.startswith(PREFIX+'/') and len(name.parts)==len(Path(PREFIX).parts)+2
                and re.fullmatch('part-[0-9]{8}\\.parquet',name.name) is not None
                and not any(ord(c)<32 for c in path)
                and isinstance(digest,str) and re.fullmatch('[0-9a-f]{64}',digest) is not None
                and all(type(value) is int for value in (sid,size,rows,first,last))
                and sid>0 and 0<size<=16*MIB and 0<rows<=4096
                and first>=0 and first%60000==last%60000==0 and rows==(last-first)//60000+1,
                'F2_PACKAGE_BOUNDED_EXACT_PART_REFERENCE')
            yield dict(series_id=sid,path=path,sha256=digest,bytes=size,rows=rows,first_ms=first,last_ms=last)
        require(count>0,'F2_PACKAGE_NONEMPTY_INDEX')


def shadow_reader(root,prepared,*,guard,charge):
    """Exact indexed hardlinks, never rglob/self-recursion or payload copy.

    Create BEFORE the final ACL/hash pass: these new hardlinks deliberately
    change ctime. Later witnesses are collected only AFTER every such change.
    """
    root=Path(root);folder=root/PREFIX;destination=folder/'_reader_shadow'
    require(root.is_absolute() and root.resolve()==root and folder.resolve()==folder
        and folder.is_dir() and not destination.exists(),'F2_PACKAGE_NEW_OWNED_READER_SHADOW')
    index=folder/'index.sqlite';destination.mkdir(mode=0o700)
    manifest=root/'_primus_metadata/release_manifest.json';guard()
    raw=package.pinned(manifest,prepared['proposed_manifest_sha256'],maximum=4*MIB,
        guard=guard,charge=lambda size:charge('read_bytes',size))
    metadata=destination/'_primus_metadata';metadata.mkdir(mode=0o700)
    exclusive_bytes(metadata/'release_manifest.json',raw);charge('output_bytes',len(raw))
    count=0
    def link(relative):
        nonlocal count
        source=root/relative;before=source.lstat();target=destination/relative
        require(source.resolve()==source and not source.is_symlink()
            and stat.S_ISREG(before.st_mode) and before.st_uid==1000
            and before.st_dev==destination.stat().st_dev,'F2_PACKAGE_ONLY_NEW_SAME_VOLUME_OWNED_LINKS')
        target.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        inode.link(source,before,target);count+=1
    for value in index_rows(index,guard=guard):link(value['path'])
    for name in META:guard();link(PREFIX+'/'+name)
    sync_dir(metadata);sync_dir(destination/PREFIX);sync_dir(destination)
    return dict(status='F2_PRIVATE_EXPLICIT_READER_SHADOW_LINKS_REQUIRE_FINAL_ACL_AND_HASH',
        linked_files=count,payload_copied=False,consumer_released=False)


def owned_nodes(root,*,guard):
    """Finite NEW generation only; refuse symlinks and unindexed extra files.

    Sets hold bounded SHARD metadata, never events or month-sized Arrow. Empty
    retained-NNNN directories were created by the same union writer; they are
    allowed only for its five fixed products. No old-public ACL is changed.
    """
    root=Path(root);folder=root/PREFIX;shadow=folder/'_reader_shadow'
    require(root.is_absolute() and root.resolve()==root and folder.is_dir()
        and shadow.is_dir(),'F2_PACKAGE_EXACT_NEW_GENERATION_AND_SHADOW')
    files={folder/name for name in META}|{shadow/PREFIX/name for name in META}
    files.add(shadow/'_primus_metadata/release_manifest.json')
    for value in index_rows(folder/'index.sqlite',guard=guard):
        files.add(root/value['path']);files.add(shadow/value['path'])
    require(len(files)<=200009,'F2_PACKAGE_FINITE_OWNED_FILE_METADATA')
    directories={folder}
    for path in files:
        for parent in path.parents:
            if parent==folder:break
            require(folder in parent.parents,'F2_PACKAGE_OWNED_PARENT_SCOPE')
            directories.add(parent)
    for number in range(1,6):
        path=folder/f'retained-{number:04d}'
        if path.exists():directories.add(path)
    found_files=found_dirs=0;device=folder.stat().st_dev
    for directory,subdirs,names in os.walk(folder,followlinks=False):
        guard();path=Path(directory);found_dirs+=1
        require(path in directories,'F2_PACKAGE_NO_EXTRA_PUBLIC_DIRECTORY')
        value=path.lstat()
        require(value.st_dev==device and value.st_uid==1000 and stat.S_ISDIR(value.st_mode)
            and not path.is_symlink(),'F2_PACKAGE_OWNED_PHYSICAL_DIRECTORY')
        for name in names:
            path=Path(directory)/name;value=path.lstat();found_files+=1
            require(path in files and value.st_dev==device and value.st_uid==1000
                and stat.S_ISREG(value.st_mode) and not path.is_symlink(),
                'F2_PACKAGE_NO_EXTRA_OR_UNOWNED_PUBLIC_FILE')
        require(all(not (Path(directory)/name).is_symlink() for name in subdirs),
            'F2_PACKAGE_NO_DIRECTORY_SYMLINK')
    require(found_files==len(files) and found_dirs==len(directories),
        'F2_PACKAGE_ALL_DECLARED_PUBLIC_NODES_PRESENT')
    return files,directories


def verify_and_acl(root,prepared,witness_path,*,guard,charge):
    """ALL indexed payloads: final ACL -> SHA -> native schema/readback.

    Every hardlink/ACL change precedes witness capture. This never substitutes
    for original page/current reconciliation or actual published-wheel/user
    gates. The private witness stream lets the controller detect later inode,
    size/mtime/ctime drift cheaply before CAS, without rereading market payload.
    """
    from loaders.okx_venue import expected_schema
    from loaders.okx_nonbook_io import read_verified_shard
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    root=Path(root);folder=root/PREFIX;witness_path=Path(witness_path)
    require(witness_path.is_absolute() and witness_path.resolve()==witness_path
        and not witness_path.exists() and witness_path.parent.is_dir()
        and folder not in witness_path.parents,'F2_PACKAGE_NEW_PRIVATE_WITNESS_NOT_PUBLIC')
    files,directories=owned_nodes(root,guard=guard)
    for path in sorted(directories,key=lambda p:(len(p.parts),str(p))):acl.grant_read(path,guard=guard)
    seen=set()
    for path in sorted(files):
        guard();value=path.stat();key=value.st_dev,value.st_ino
        if key not in seen:acl.grant_read(path,guard=guard);seen.add(key)
    schema=expected_schema('bars',24);count=rows=payload=0;digest=hashlib.sha256();record_count=0
    with witness_path.open('xb') as stream:
        def record(path,pin,size,**extra):
            nonlocal record_count
            value=dict(path=path.relative_to(folder).as_posix(),sha256=pin,bytes=size,
                identity=list(inode.identity(path.stat())),**extra)
            raw=encoded(value)+b'\n';require(len(raw)<=4096,'F2_PACKAGE_BOUNDED_PHYSICAL_WITNESS')
            stream.write(raw);digest.update(raw);record_count+=1
        with closing(sqlite3.connect((folder/'index.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            symbols=dict(db.execute('SELECT id,instrument FROM series'))
        for part in index_rows(folder/'index.sqlite',guard=guard):
            guard();path=root/part['path'];before=path.stat();charge('read_bytes',part['bytes'])
            raw=read_verified_shard(path,length=part['bytes'],sha256=part['sha256'],deadline=time.monotonic()+15)
            with pq.ParquetFile(pa.BufferReader(raw)) as reader:
                require(reader.schema_arrow.equals(schema,check_metadata=True)
                    and reader.metadata.num_rows==part['rows'] and 1<=reader.num_row_groups<=16
                    and sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups))<=16*MIB,
                    'F2_PACKAGE_EXACT_NATIVE_PUBLIC_FOOTER')
                table=reader.read(use_threads=False)
            require(table.get_total_buffer_size()<=16*MIB,'F2_PACKAGE_BOUNDED_NATIVE_READBACK')
            charge('decode_bytes',table.get_total_buffer_size())
            require(table.num_rows==part['rows'] and table['time'].equals(pa.chunked_array(
                [pa.array(range(part['first_ms'],part['last_ms']+60000,60000),type=pa.int64())]))
                and table['symbol'].null_count==0
                and bool(pc.all(pc.equal(table['symbol'],symbols[part['series_id']])).as_py())
                and inode.identity(path.stat())==inode.identity(before),
                'F2_PACKAGE_EXACT_PHYSICAL_CONTIGUOUS_ROW_KEYS_AND_SYMBOL')
            record(path,part['sha256'],part['bytes'],kind='payload',rows=part['rows'])
            count+=1;rows+=part['rows'];payload+=part['bytes']
        pins=dict(index=prepared['index_sha256'],release=prepared['snapshot_reference']['sha256'],
            qualification=prepared['qualification_sha256'],snapshots=prepared['catalogue_reference']['sha256'])
        for name in META:
            path=folder/name;pin=pins[name.split('.')[0]];before=path.stat()
            inode.content(path,pin,before=before,guard=guard,charge=lambda size:charge('read_bytes',size))
            record(path,pin,before.st_size,kind='metadata')
        path=folder/'_reader_shadow/_primus_metadata/release_manifest.json';before=path.stat()
        inode.content(path,prepared['proposed_manifest_sha256'],before=before,guard=guard,
            charge=lambda size:charge('read_bytes',size))
        record(path,prepared['proposed_manifest_sha256'],before.st_size,kind='metadata')
        stream.flush();os.fsync(stream.fileno())
    require((count,rows)==(prepared['index_audit']['parts'],prepared['index_audit']['rows']),
        'F2_PACKAGE_POST_ACL_ALL_INDEXED_PART_ROW_CONSERVATION')
    charge('output_bytes',witness_path.stat().st_size);sync_dir(folder);guard()
    return dict(status='F2_ALL_PRIVATE_NEW_SHARDS_POST_ACL_HASH_NATIVE_READBACK_PASS_NOT_RELEASE',
        parts=count,rows=rows,payload_bytes=payload,public_file_nodes=len(files),public_directory_nodes=len(directories),
        witness_records=record_count,witness_bytes=witness_path.stat().st_size,witness_sha256=digest.hexdigest(),
        reader_gid=996,payload_copied=False,user_environment_changed=False,consumer_released=False)


def witnesses_unchanged(folder,path,report,*,guard,charge):
    """Same owned generation after rename; no hash bypass on identity drift."""
    folder,path=Path(folder),Path(path);require(folder.is_absolute() and folder.resolve()==folder
        and path.is_absolute() and path.resolve()==path and path.stat().st_size==report['witness_bytes']
        and 0<report['witness_records']<=100005,'F2_PACKAGE_EXACT_FINAL_WITNESS_STREAM')
    total=count=rows=parts=0;digest=hashlib.sha256()
    with path.open('rb') as stream:
        for raw in iter(lambda:stream.readline(4097),b''):
            guard();total+=len(raw);count+=1
            require(len(raw)<=4096 and raw.endswith(b'\n') and total<=report['witness_bytes']
                and count<=report['witness_records'],'F2_PACKAGE_FINAL_WITNESS_BOUND')
            charge('read_bytes',len(raw));digest.update(raw);value=json.loads(raw);relative=Path(value['path'])
            require(not relative.is_absolute() and '..' not in relative.parts and '\\' not in value['path']
                and value['path']==relative.as_posix(),'F2_PACKAGE_FINAL_WITNESS_PATH')
            target=folder/relative;observed=target.lstat()
            require(target.resolve()==target and stat.S_ISREG(observed.st_mode)
                and list(inode.identity(observed))==value['identity'] and observed.st_size==value['bytes'],
                'F2_PACKAGE_POST_HASH_PHYSICAL_IDENTITY_DRIFT_REQUIRES_STOP')
            if value['kind']=='payload':parts+=1;rows+=value['rows']
            else:require(value['kind']=='metadata','F2_PACKAGE_FINAL_WITNESS_KIND')
    require((count,total,parts,rows,digest.hexdigest())==(report['witness_records'],report['witness_bytes'],
        report['parts'],report['rows'],report['witness_sha256']),'F2_PACKAGE_FINAL_ALL_WITNESSES_CONSERVED')
    return dict(status='F2_POST_HASH_PHYSICAL_IDENTITIES_UNCHANGED_NOT_PUBLICATION',parts=parts,rows=rows)


def reader_program(wheel,source):
    """Generated code ONLY; imports must originate in the published wheel."""
    return '''import sys,json,unittest,importlib.metadata
sys.path[:0]=%r
import data_loader,storage_manifest,loaders.okx_venue,loaders.okx_snapshot_catalog
from primus.historical_market_data import CryptoOKX1m
assert CryptoOKX1m is data_loader.CryptoOKX1m
assert all(m.__file__.startswith(%r) for m in (data_loader,storage_manifest,loaders.okx_venue,loaders.okx_snapshot_catalog))
versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
assert versions==%r,versions
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='F2_EXACT_EXISTING_WHEEL_NATIVE_REGRESSION_NOT_PUBLICATION',tests=r.testsRun,
 failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),codec_versions=versions)))
sys.exit(0 if r.wasSuccessful() and not r.skipped and r.testsRun>=40 else 1)
''' % ([str(wheel),str(source)],str(wheel)+'/',CODECS,READER_TESTS)


def reader_regression(storage,source,work,prepared,*,guard,charge):
    """Actual native caller only; fixed4GiB conservative child read debit."""
    storage,source,work=map(Path,(storage,source,work));wheel=storage/prepared['reader']['reference']['path']
    require(source.is_absolute() and source.resolve()==source and source.is_dir()
        and work.is_absolute() and work.resolve()==work and work.is_dir(),
        'F2_PACKAGE_PHYSICAL_FROZEN_SOURCE_PRIVATE_WORK')
    tmp=work/'_tmp';require(not tmp.exists(),'F2_PACKAGE_NEW_FIXTURE_SCRATCH');tmp.mkdir(mode=0o700)
    pin=prepared['reader']['reference']['sha256']
    package.pinned(wheel,pin,maximum=2*MIB,guard=guard,charge=lambda size:charge('read_bytes',size))
    cost=package.child([sys.executable,'-I','-B','-c',reader_program(wheel,source)],work/'reader-fixtures.log',
        cwd=source,tmp=tmp,guard=guard,charge=lambda size:charge('read_bytes',size))
    result=package.last_json(work/'reader-fixtures.log',guard=guard,charge=lambda size:charge('read_bytes',size))
    require(result['status']=='F2_EXACT_EXISTING_WHEEL_NATIVE_REGRESSION_NOT_PUBLICATION'
        and result['codec_versions']==CODECS and type(result['tests']) is int and result['tests']>=40
        and all(type(result[k]) is int and result[k]==0 for k in ('failures','errors','skipped')),
        'F2_PACKAGE_ACTUAL_INSTALLED_WHEEL_NATIVE_REGRESSION_ZERO_SKIP')
    return dict(fixtures=result,cost=cost,environment_changed=False,consumer_released=False)
