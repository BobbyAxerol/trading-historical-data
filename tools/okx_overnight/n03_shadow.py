"""Private N03 same-device payload links; NOT publication/ACL/acceptance.

Explicit approved callers own real N02 PASS and resource/phase/user gates.
Stream the immutable shard index, verify each content hash, then hardlink the
same inode. Never copy/re-encode market data, grant access, CAS or delete a
failed shadow. Every partial remains evidence and counts in phase accounting.
"""
from contextlib import closing
import hashlib
import os
from pathlib import Path,PurePosixPath
import re
import sqlite3
import stat

from collectors.okx.catalog import strict_json
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sync_dir
from loaders.okx_nonbook import CONTRACT,DATASET_ID

MIB=1024**2


def relative(value):
    require(isinstance(value,str) and 0<len(value)<=512
        and value==str(PurePosixPath(value)) and not PurePosixPath(value).is_absolute()
        and '..' not in PurePosixPath(value).parts and '\\' not in value
        and not any(ord(c)<32 for c in value),'N03_SHADOW_SAFE_RELATIVE_PATH')
    return value


def physical(root,name,*,length,maximum):
    path=root/relative(name)
    require(path.resolve()==path and not path.is_symlink() and path.is_relative_to(root)
        and type(length) is int and 0<length<=maximum,'N03_SHADOW_BOUNDED_PHYSICAL_SOURCE')
    before=path.lstat()
    require(stat.S_ISREG(before.st_mode) and before.st_size==length,'N03_SHADOW_SOURCE_TYPE_SIZE')
    return path,before


def identity(value):return value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns


def content(path,pin,*,before,guard,charge):
    require(isinstance(pin,str) and re.fullmatch('[0-9a-f]{64}',pin) is not None,'N03_SHADOW_EXACT_CONTENT_PIN')
    digest=hashlib.sha256();read=0
    with path.open('rb') as stream:
        require(identity(os.fstat(stream.fileno()))==identity(before),'N03_SHADOW_OPENED_SOURCE_CHANGED')
        while True:
            guard();block=stream.read(min(MIB,before.st_size+1-read))
            if not block:break
            read+=len(block);charge(len(block));digest.update(block)
            require(read<=before.st_size,'N03_SHADOW_SOURCE_GREW')
    require(read==before.st_size and digest.hexdigest()==pin and identity(path.lstat())==identity(before),
        'N03_SHADOW_SOURCE_HASH_OR_IDENTITY_CHANGED')


def link(source,before,target):
    require(identity(source.lstat())==identity(before),'N03_SHADOW_SOURCE_CHANGED_BEFORE_LINK')
    require(not target.exists() and target.parent.resolve()==target.parent
        and target.parent.stat().st_dev==before.st_dev,'N03_SHADOW_NEW_SAME_DEVICE_TARGET')
    # No EXDEV fallback/copy. A link intentionally changes source ctime/nlink,
    # not its payload identity/mtime. Caller separately handles scoped ACLs.
    os.link(source,target,follow_symlinks=False)
    after=source.lstat();other=target.lstat()
    require(identity(after)==identity(other) and identity(after)[:4]==identity(before)[:4]
        and stat.S_ISREG(after.st_mode) and after.st_nlink>=before.st_nlink+1,
        'N03_SHADOW_EXACT_INODE_LINK_REQUIRED')


def stage(source_root,destination,*,candidate_bytes,candidate_sha256,guard,charge):
    require(type(candidate_bytes) is bytes and 0<len(candidate_bytes)<=MIB
        and hashlib.sha256(candidate_bytes).hexdigest()==candidate_sha256,'N03_SHADOW_CANDIDATE_BYTES_PIN')
    candidate=strict_json(candidate_bytes)
    require(candidate['status']=='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and candidate['contract']==CONTRACT and candidate['dataset_id']==DATASET_ID
        and candidate['numeric_profile']==NONBOOK_NUMERIC_PROFILE
        and candidate['consumer_released'] is False and candidate['source_proof_verified'] is False
        and type(candidate['parts']) is int and 0<candidate['parts']<=2000000
        and type(candidate['rows']) is int and candidate['rows']>0
        and type(candidate['canonical_payload_bytes']) is int and candidate['canonical_payload_bytes']>0,
        'N03_SHADOW_PRIVATE_COMPLETE_CANDIDATE_NOT_ACCEPTANCE_GRANT')
    source_root=Path(source_root);destination=Path(destination)
    require(source_root.is_absolute() and source_root.resolve()==source_root and source_root.is_dir()
        and destination.is_absolute() and destination.resolve()==destination and not destination.exists()
        and not destination.is_relative_to(source_root),'N03_SHADOW_NEW_SEPARATE_PHYSICAL_ROOT')
    ref=candidate['index'];index,original=physical(source_root,ref['path'],length=ref['bytes'],maximum=256*MIB)
    parent=PurePosixPath(ref['path']).parent
    require(parent.parts and str(parent) not in {'.','/'} and index.name=='index.sqlite','N03_SHADOW_EXACT_SNAPSHOT_PREFIX')
    guard();content(index,ref['sha256'],before=original,guard=guard,charge=charge)
    destination.mkdir(parents=True,mode=0o750);target=destination/str(parent);target.mkdir(parents=True,mode=0o750)
    require(destination.stat().st_dev==source_root.stat().st_dev==original.st_dev,'N03_SHADOW_SAME_FILESYSTEM_ONLY')
    parts=rows=payload=0;inventory=hashlib.sha256()
    # Index is already bounded/hash-verified; SQLite is read-only/immutable,
    # scans insertion order without a payload/event locator or temp sort.
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=1)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF');db.execute('PRAGMA cache_size=-4096')
        db.set_progress_handler(lambda:(guard(),0)[1],10000);charge(ref['bytes'])
        for name,pin,length,count in db.execute('SELECT path,sha,bytes,rows FROM parts ORDER BY rowid'):
            guard();parts+=1
            require(parts<=candidate['parts'] and name==f'{parent}/part-{parts:08d}.parquet'
                and type(count) is int and 0<count<=4096,'N03_SHADOW_EXACT_SORTED_SHARD_INVENTORY')
            path,before=physical(source_root,name,length=length,maximum=16*MIB)
            require(before.st_dev==original.st_dev,'N03_SHADOW_SOURCE_DEVICE_DRIFT')
            content(path,pin,before=before,guard=guard,charge=charge)
            link(path,before,destination/name);rows+=count;payload+=length
            inventory.update((name+'\0'+pin+'\0'+str(length)+'\0'+str(count)+'\n').encode())
    require((parts,rows,payload)==(candidate['parts'],candidate['rows'],candidate['canonical_payload_bytes']),
        'N03_SHADOW_FULL_SHARD_COUNTS_AND_BYTES')
    content(index,ref['sha256'],before=original,guard=guard,charge=charge)
    link(index,original,destination/ref['path'])
    current=target
    while True:
        sync_dir(current)
        if current==destination:break
        current=current.parent
    return dict(status='PRIVATE_VERIFIED_INODE_LINKS_NOT_ACL_OR_PUBLICATION',parts=parts,rows=rows,
        payload_bytes=payload,index_bytes=ref['bytes'],shard_inventory_sha256=inventory.hexdigest(),
        new_payload_bytes=0,payload_copied=False,consumer_released=False,manifest_changed=False,
        network_requests=0,raw_deleted=0)
