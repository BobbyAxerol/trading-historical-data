"""Descriptor-relative metadata accounting; never reads data payloads.

Same regular-file/inode/allocation operands as a1_meter, without constructing
and resolving a Path for every entry twice per monitor observation. Symlinks,
device changes and directory substitution fail closed. Scratch-file races keep
the original narrow allowance. No cached/sampled allocation is returned.
"""
import os
from pathlib import Path
import stat

from collectors.okx.venue_bars import require

FLAGS=os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW|os.O_CLOEXEC


def _open(path):
    path=Path(path)
    require(path.resolve()==path,'F2M_METADATA_PHYSICAL_ROOT')
    fd=os.open(path,FLAGS)
    return fd,os.fstat(fd).st_dev


def _temporary(parts,name):
    return '_scratch' in parts or '_tmp' in parts or name.endswith('.json.tmp')


def allocation_many(roots):
    """Count every live regular inode once across roots, using max(size,blocks)."""
    require(0<len(roots)<=16,'F2M_METADATA_BOUNDED_ROOTS')
    seen=set();total=0
    def walk(fd,device,parts):
        nonlocal total
        with os.scandir(fd) as entries:
            for entry in entries:
                try:before=entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    require(_temporary(parts,entry.name),'F2M_METADATA_UNEXPECTED_DISAPPEARANCE')
                    continue
                require(before.st_dev==device,'F2M_METADATA_SAME_DEVICE')
                if stat.S_ISDIR(before.st_mode):
                    child=os.open(entry.name,FLAGS,dir_fd=fd)
                    try:
                        actual=os.fstat(child)
                        require((actual.st_dev,actual.st_ino)==(before.st_dev,before.st_ino),
                            'F2M_METADATA_DIRECTORY_IDENTITY')
                        walk(child,device,parts+(entry.name,))
                    finally:os.close(child)
                else:
                    require(stat.S_ISREG(before.st_mode),'F2M_METADATA_REGULAR_ONLY')
                    key=(before.st_dev,before.st_ino)
                    if key not in seen:
                        seen.add(key);total+=max(before.st_size,before.st_blocks*512)
    for root in roots:
        fd,device=_open(root)
        try:walk(fd,device,())
        finally:os.close(fd)
    return total


def direct_files(root,select=lambda name:True):
    """Original direct-file selection, retaining per-path (not inode) charges."""
    fd,device=_open(root);total=0
    try:
        with os.scandir(fd) as entries:
            for entry in entries:
                if not select(entry.name):continue
                before=entry.stat(follow_symlinks=False)
                require(not stat.S_ISLNK(before.st_mode),'F2M_METADATA_DIRECT_NO_SYMLINK')
                if stat.S_ISDIR(before.st_mode):continue
                require(before.st_dev==device and stat.S_ISREG(before.st_mode),
                    'F2M_METADATA_DIRECT_REGULAR_SAME_DEVICE')
                total+=max(before.st_size,before.st_blocks*512)
    finally:os.close(fd)
    return total
