"""One bounded guard schedule shared by production and offline measurement.

Every invocation runs authorization/resource/ACK checks. Only allocation walks
and host pins/progress are cadence-bound. Output/network/terminal calls force
both, including a second resource fence after expensive work. Completion time
is recorded only on success; exceptions never manufacture a cached PASS.
"""
import time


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
    else:
        _timed(state,'resource',lambda:check(state._guard_sizes))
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
