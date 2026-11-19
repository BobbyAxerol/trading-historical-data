"""Two exact original-source phase fences; no job grant or new accounting.

The actual original Store owns a cumulative Nitro phase across both cadences.
RFQ uses its separate cumulative expansion guard and source phase. Common
OLD allocator/union and installed consumers remain independently accounted.
"""
import resource
import signal
import threading
import time
from contextlib import contextmanager

from collectors.okx.venue_bars import require

MIB=1024**2
CAPS={'rfq':(90,256*MIB),'nitro':(30,64*MIB),
    'worker_old':(92.677285,3528086653),
    # Separate from the cumulative OLD freeze/allocator/union. Never hide
    # complete-day reader work inside the sixteen newly appended cells.
    'daily_finalizer':(92.677285,3528086653)}


def usage():
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    group=own_cgroup();fields=dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
    own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
    return (own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime,
        int(fields['usage_usec'])/1e6,process_io()['rchar'])


class SourcePhase:
    def __init__(self,name):
        require(name in CAPS and threading.current_thread() is threading.main_thread(),
            'F4_SOURCE_PHASE_EXACT_MAIN_THREAD_RESOURCE_PROFILE')
        self.name=name;self.cpu_limit,self.read_limit=CAPS[name]
        self.total=[0,0,0];self.logical=0;self.decode=0;self.active=False;self.failed=False
        self.sampling=False;self.last=0

    def check(self,*,force=False):
        require(not self.failed,'F4_SOURCE_PHASE_PREVIOUS_RESOURCE_STOP_RETAINED')
        if not self.active:return dict(cpu_seconds=max(self.total[:2]),read_bytes=max(self.total[2],self.logical)+self.decode)
        now=time.monotonic()
        if self.sampling or not force and now-self.last<.05:return
        self.sampling=True
        try:
            current=usage();self.last=now
            value=[self.total[i]+max(0,current[i]-self.before[i]) for i in range(3)]
            cpu=max(value[:2]);reads=max(value[2],self.logical)+self.decode
            self.failed=cpu>=self.cpu_limit or reads>self.read_limit
            require(not self.failed,'F4_SOURCE_PHASE_'+self.name.upper()+'_CPU_READ_STOP_RETAINED')
            return dict(cpu_seconds=cpu,read_bytes=reads)
        finally:self.sampling=False

    def start(self):
        require(not self.active and not self.failed,'F4_SOURCE_PHASE_CUMULATIVE_NO_RESET')
        self.before=usage();self.previous=signal.getsignal(signal.SIGPROF)
        self.previous_timer=signal.getitimer(signal.ITIMER_PROF)
        self.timer_started=time.process_time();self.active=True;self.last=0
        # Kernel one-shot termination also covers a long native Arrow/SQL
        # call: a deferred Python SIGPROF handler is not a hard CPU boundary.
        # Nested fixture/worker alarms can only shorten this exact allowance.
        remaining=self.cpu_limit-max(self.total[:2])
        require(remaining>0,'F4_SOURCE_PHASE_CUMULATIVE_CPU_ALLOWANCE_EXHAUSTED')
        if self.previous_timer[0]:remaining=min(remaining,self.previous_timer[0])
        signal.signal(signal.SIGPROF,signal.SIG_DFL)
        signal.setitimer(signal.ITIMER_PROF,remaining)
        self.check(force=True)

    @contextmanager
    def scope(self):
        self.start()
        try:yield self
        finally:self.close()

    def close(self):
        if not self.active:return
        try:self.check(force=True)
        finally:
            try:
                current=usage()
                self.total=[self.total[i]+max(0,current[i]-self.before[i]) for i in range(3)]
            finally:
                signal.setitimer(signal.ITIMER_PROF,0);signal.signal(signal.SIGPROF,self.previous)
                remaining,interval=self.previous_timer
                if remaining:remaining=max(.000001,remaining-(time.process_time()-self.timer_started))
                signal.setitimer(signal.ITIMER_PROF,remaining,interval);self.active=False


def nitro_phase(store):
    """Same original per-cycle Store; not one fresh allowance per cadence."""
    key='_f4_original_nitro_source_phase'
    value=getattr(store,key,None)
    if value is None:value=SourcePhase('nitro');setattr(store,key,value)
    require(type(value) is SourcePhase and value.name=='nitro',
        'F4_SOURCE_PHASE_ORIGINAL_NITRO_STORE_CUMULATIVE_PROFILE')
    return value
