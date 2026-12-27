"""One bounded guard schedule shared by production and offline measurement.

Every invocation runs authorization/resource/ACK checks. Only allocation walks
and host pins/progress are cadence-bound. Output/network/terminal calls force
both, including a second resource fence after expensive work. Completion time
is recorded only on success; exceptions never manufacture a cached PASS.
"""
import time
import os
from pathlib import Path
import stat
import json
from collectors.okx.venue_bars import require


def ack_snapshot(path,maximum=65536):
    """Read mutable atomic ACK via one stable FD, not its replaced pathname.

    Unlinking the old inode changes ctime/nlink, not its payload. In-place
    mutation still fails size/mtime/ctime checks; no cached ACK or retry.
    Immutable pins deliberately continue using the stricter bounded reader.
    """
    path=Path(path)
    require(type(maximum) is int and maximum>0 and path.is_absolute()
        and path.resolve()==path and not path.is_symlink(),'F4_ACK_PHYSICAL_PATH')
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        before=os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink in (0,1)
            and 0<=before.st_size<=maximum,'F4_ACK_BOUNDED_REGULAR_FD')
        with os.fdopen(fd,'rb',closefd=False) as stream:raw=stream.read(maximum+1)
        after=os.fstat(fd)
        signature=lambda st:(st.st_dev,st.st_ino,st.st_mode,st.st_uid,st.st_gid,
            st.st_size,st.st_mtime_ns)
        require(signature(before)==signature(after) and after.st_nlink in (0,1)
            and (before.st_ctime_ns==after.st_ctime_ns or
                (before.st_nlink==1 and after.st_nlink==0))
            and len(raw)==before.st_size<=maximum,'F4_ACK_SNAPSHOT_CONTENT_DRIFT')
        return raw
    finally:os.close(fd)


def checked_ack(path,validator,reg,regpin,kernel,*,bootstrap=False):
    """Read the atomic snapshot BEFORE sampling strict, untruncated ACK time.

    A controller can replace ACK while ledger checks/read are in flight. Its
    new epoch is not future relative to validation after the read. Validators
    still reject truly future/stale ACK, wrong CID/pins/profile; no grace/cache.
    """
    document=json.loads(ack_snapshot(path))
    cid=validator(document,reg,regpin,kernel,now=time.time(),bootstrap=bootstrap)
    return document,cid


def _timed(state,name,call):
    stats=state.__dict__.setdefault('_guard_costs',{})
    value=stats.setdefault(name,dict(calls=0,cpu_seconds=0.,wall_seconds=0.))
    cpu=time.process_time();wall=time.monotonic()
    try:return call()
    finally:
        value['calls']+=1;value['cpu_seconds']+=time.process_time()-cpu
        value['wall_seconds']+=time.monotonic()-wall


def run(state,*,reserved,force,quick,allocate,check,host):
    """Callbacks supply actual authority; this scheduler grants none."""
    assert type(reserved) is int and reserved>=0 and type(force) is bool
    _timed(state,'quick',quick)
    if hasattr(state,'_guard_sizes'):
        _timed(state,'resource',lambda:check(state._guard_sizes))
    mono=time.monotonic()
    full=force or reserved>0 or not hasattr(state,'_guard_sizes') or mono-state.last>=.5
    if full:
        sizes=_timed(state,'allocation',allocate)
        _timed(state,'quick',quick)
        _timed(state,'resource',lambda:check(sizes))
        state._guard_sizes=dict(sizes)
        state.last=time.monotonic()
    if force or reserved>0 or time.monotonic()-state.last_host>=15:
        _timed(state,'pin_progress',host)
        # Count pin reads/fsync time against the CURRENT call as well.
        _timed(state,'quick',quick)
        _timed(state,'resource',lambda:check(state._guard_sizes))
        state.last_host=time.monotonic()


def progress(state,*,write,force=False):
    """Bounded latest progress, never a growing tape or per-tail fsync loop."""
    last=getattr(state,'_progress_last',float('-inf'))
    if not force and time.monotonic()-last<.5:return False
    _timed(state,'cycle_progress',write)
    state._progress_last=time.monotonic()
    return True
