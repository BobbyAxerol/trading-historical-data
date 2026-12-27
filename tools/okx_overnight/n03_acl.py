"""Scoped POSIX access ACLs for NEW N03 public nodes owned by Bobby.

No CLI, account/group/home/default-ACL mutation, shell or sudo. Caller must
enforce the approved N03 path/phase/resource gate before calling grant_read.
Normalize masked entries BEFORE widening the mask, preserving every other
principal's effective access. Only the declared reader GID996 gets read/X.
"""
import errno
import os
from pathlib import Path
import stat
import struct

from collectors.okx.nonbook_t1 import require

USER_OBJ=1;USER=2;GROUP_OBJ=4;GROUP=8;MASK=16;OTHER=32
UNDEFINED=2**32-1
NAME='system.posix_acl_access'


def decode(raw,mode):
    if raw is None:
        return [(USER_OBJ,(mode>>6)&7,UNDEFINED),(GROUP_OBJ,(mode>>3)&7,UNDEFINED),(OTHER,mode&7,UNDEFINED)]
    require(type(raw) is bytes and 28<=len(raw)<=1028 and (len(raw)-4)%8==0
        and struct.unpack('<I',raw[:4])[0]==2,'N03_ACL_BOUNDED_LINUX_POSIX_V2')
    entries=[struct.unpack('<HHI',raw[offset:offset+8]) for offset in range(4,len(raw),8)]
    require(all(tag in {USER_OBJ,USER,GROUP_OBJ,GROUP,MASK,OTHER} and 0<=permission<=7
        and (ident==UNDEFINED if tag not in {USER,GROUP} else ident!=UNDEFINED)
        for tag,permission,ident in entries),'N03_ACL_DECLARED_TAG_PERMISSION_ID')
    require(len({(tag,ident) for tag,_,ident in entries})==len(entries)
        and all(sum(tag==base for tag,_,_ in entries)==1 for base in (USER_OBJ,GROUP_OBJ,OTHER))
        and sum(tag==MASK for tag,_,_ in entries)<=1
        and (not any(tag in {USER,GROUP} for tag,_,_ in entries) or any(tag==MASK for tag,_,_ in entries)),
        'N03_ACL_NO_DUPLICATES_OR_MISSING_BASE_MASK')
    return entries


def effective(entries):
    mask=next((permission for tag,permission,_ in entries if tag==MASK),7)
    return {(tag,ident):permission if tag in {USER_OBJ,OTHER} else permission&mask
        for tag,permission,ident in entries if tag!=MASK}


def read_projection(raw,mode,*,directory):
    entries=decode(raw,mode);before=effective(entries);target=(GROUP,996);permissions=5 if directory else 4
    after=dict(before);after[target]=permissions
    mask=0
    for (tag,_),permission in after.items():
        if tag in {USER,GROUP_OBJ,GROUP}:mask|=permission
    result=sorted([(tag,permission,ident) for (tag,ident),permission in after.items()]+[(MASK,mask,UNDEFINED)],
        key=lambda entry:(entry[0],entry[2]))
    encoded=struct.pack('<I',2)+b''.join(struct.pack('<HHI',*entry) for entry in result)
    check=effective(decode(encoded,mode))
    require(check[target]==permissions and all(check[key]==permission for key,permission in before.items() if key!=target),
        'N03_ACL_PRESERVE_ALL_OTHER_EFFECTIVE_PERMISSIONS')
    return encoded


def unchanged(value):return value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_uid,value.st_gid


def grant_read(path,*,guard):
    """Access ACL only; the caller supplies an exact new-public-node allowlist."""
    path=Path(path);guard();before=path.lstat()
    require(path.is_absolute() and path.resolve()==path and not path.is_symlink()
        and before.st_uid==os.getuid()==os.geteuid()==1000 and (stat.S_ISREG(before.st_mode) or stat.S_ISDIR(before.st_mode)),
        'N03_ACL_PHYSICAL_BOBBY_OWNED_PUBLIC_NODE_ONLY')
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        opened=os.fstat(fd)
        require(unchanged(opened)==unchanged(before) and opened.st_ctime_ns==before.st_ctime_ns
            and opened.st_mode==before.st_mode,'N03_ACL_OPENED_INODE_CHANGED')
        try:raw=os.getxattr(fd,NAME)
        except OSError as exc:
            require(exc.errno==errno.ENODATA,'N03_ACL_NATIVE_FILESYSTEM_SUPPORT_REQUIRED');raw=None
        proposed=read_projection(raw,before.st_mode,directory=stat.S_ISDIR(before.st_mode))
        os.setxattr(fd,NAME,proposed)
        require(os.getxattr(fd,NAME)==proposed and unchanged(os.fstat(fd))==unchanged(before)
            and unchanged(path.lstat())==unchanged(before),'N03_ACL_READBACK_AND_PAYLOAD_IDENTITY')
    finally:os.close(fd)
    # ctime/mode mask change intentionally; bytes/mtime/UID/GID never do.
    guard();return dict(reader_gid=996,reader_permissions='r-x' if stat.S_ISDIR(before.st_mode) else 'r--',
        access_acl_only=True,other_principals_effective_permissions_preserved=True,payload_identity_unchanged=True)
