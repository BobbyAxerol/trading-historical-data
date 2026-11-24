"""One PID/ordinary slot with relative per-action CPU stops; no nested launcher."""
from contextlib import contextmanager
import math
import os
import resource
import signal
import time
from tools.okx_overnight import f4r_context as c,f_finish_budget as f

_PID=None
HARD_CPU=6000  # enforcement ceiling, NOT a financial grant; both ledgers remain live

def cpu():
    value=resource.getrusage(resource.RUSAGE_SELF)
    return value.ru_utime+value.ru_stime

def require_context():
    f.require(os.environ.get(c.KEY) in c.SINGLE_CONTEXTS,'F4SINGLE_CHAIN_EXPLICIT_CONTEXT')

def limit(seconds):
    require_context()
    f.require(seconds in (60,100),'F4SINGLE_CHAIN_ONLY_ORIGINAL_ACTION_CAPS')
    if _PID is None:
        resource.setrlimit(resource.RLIMIT_CPU,(seconds-5,seconds));return
    f.require(_PID==os.getpid() and resource.getrlimit(resource.RLIMIT_CPU)[1]==HARD_CPU,
        'F4SINGLE_CHAIN_SAME_PID_FIXED_HARD_LIMIT')
    # floor is conservative: signal arrives no later than the original cap.
    resource.setrlimit(resource.RLIMIT_CPU,(math.floor(cpu())+seconds,HARD_CPU))

@contextmanager
def sequence():
    global _PID
    require_context()
    from tools.okx_overnight.f4_host_profile import enforce,identity
    enforce();before=identity()
    f.require(_PID is None,'F4SINGLE_CHAIN_NO_NESTING')
    old=resource.getrlimit(resource.RLIMIT_CPU)
    f.require(old[1]==resource.RLIM_INFINITY or old[1]>=HARD_CPU,'F4SINGLE_CHAIN_INITIAL_HARD_FIT')
    handler=signal.getsignal(signal.SIGXCPU)
    def stop(*_):raise TimeoutError('F4SINGLE_CHAIN_CPU_LIMIT')
    resource.setrlimit(resource.RLIMIT_CPU,(HARD_CPU,HARD_CPU))
    signal.signal(signal.SIGXCPU,stop);_PID=os.getpid()
    try:
        yield
        f.require(identity()==before,'F4SINGLE_CHAIN_PID_SCOPE_UNCHANGED')
    finally:
        _PID=None;signal.alarm(0);signal.signal(signal.SIGXCPU,handler)

def action(name,seconds,wall,call):
    require_context()
    f.require(_PID==os.getpid() and (name,seconds,wall) in
        (('renewal',100,330),('whole_fit_prepare',60,210)), 'F4SINGLE_CHAIN_EXACT_ACTION')
    before=cpu();started=time.monotonic();limit(seconds);signal.alarm(wall)
    try:return call(name)
    finally:
        signal.alarm(0)
        resource.setrlimit(resource.RLIMIT_CPU,(HARD_CPU,HARD_CPU))
        f.require(cpu()-before<=seconds and time.monotonic()-started<=wall,
            'F4SINGLE_CHAIN_ACTUAL_ACTION_COST')
