"""Read one bounded immutable non-book shard ONCE, then decode its bytes.

No Arrow/collector import, discovery, network or data write. The caller owns
manifest authorization, public-path validation and the aggregate page budget.
Hashing plus decoding must not read the same physical payload twice while
claiming only one copy against the page's64MiB source IO allowance.
"""
import hashlib
import math
import os
from pathlib import Path
import re
import stat
import time

MIB=1024**2


def require(ok,reason):
    if not ok:raise ValueError(reason)


def signature(value):
    return value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns


def read_verified_shard(path,*,length,sha256,deadline):
    """≤16MiB compressed bytes, ≤1MiB/read, fixed row/page contract unchanged."""
    require(type(length) is int and 0<length<=16*MIB
        and isinstance(sha256,str) and re.fullmatch('[0-9a-f]{64}',sha256) is not None,
        'part SHA256/size bound')
    require(type(deadline) in (int,float) and math.isfinite(deadline)
        and time.monotonic()<deadline,'part integrity deadline')
    path=Path(path)
    require(path.is_absolute() and path.resolve()==path and not path.is_symlink(),
        'part physical path required')
    before=path.lstat()
    require(stat.S_ISREG(before.st_mode) and before.st_size==length,'part SHA256/size')
    # O_NOFOLLOW closes the leaf-symlink race; O_NONBLOCK prevents a replaced
    # FIFO from blocking before fstat can reject its type. Public parents are
    # immutable/read-only and were validated separately by the reader.
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(fd,'rb') as stream:
        opened=os.fstat(stream.fileno())
        require(stat.S_ISREG(opened.st_mode) and signature(opened)==signature(before),
            'part changed before read')
        digest=hashlib.sha256();chunks=[];consumed=0
        while consumed<=length:
            require(time.monotonic()<deadline,'part integrity deadline')
            block=stream.read(min(MIB,length+1-consumed))
            if not block:break
            chunks.append(block);consumed+=len(block);digest.update(block)
        require(consumed==length and digest.hexdigest()==sha256,'part SHA256/size')
        require(signature(os.fstat(stream.fileno()))==signature(before)
            and signature(path.lstat())==signature(before),'part changed during read')
    require(time.monotonic()<deadline,'part integrity deadline')
    return b''.join(chunks)
