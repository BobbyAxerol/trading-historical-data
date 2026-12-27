"""Two exact original-source phase fences; no job grant or new accounting.

The actual original Store owns a cumulative Nitro phase across both cadences.
RFQ uses its separate cumulative expansion guard and source phase. Common
OLD allocator/union and installed consumers remain independently accounted.
"""
import resource
import signal
import sys
import threading
import time
from contextlib import contextmanager

from collectors.okx.venue_bars import require

MIB=1024**2
CAPS={'rfq':(90,256*MIB),'nitro':(30,64*MIB),
    'worker_old':(92.677285,3528086653),
    # Separate from the cumulative OLD freeze/allocator/union. Never hide
    # complete-day reader work inside the sixteen newly appended cells.
    'daily_finalizer':(92.677285,3528086653),
    'metrics_revalidation':(10,16*MIB)}
# CPU time is not elapsed time: complete-day DuckDB/Parquet work can wait
# on IO. This is a separate hard fence, not a larger CPU/read allowance.
WALL_CAPS={'daily_finalizer':120,'metrics_revalidation':90}


def bounds(name,*,context_name=None):
    require(name in CAPS,'F4_SOURCE_PHASE_KNOWN_NAME')
    if context_name is not None:
        from tools.okx_overnight import f4r_context as context
        require(context.selected(context_name),'F4_SOURCE_PHASE_EXPLICIT_CONTEXT')
        if context_name in context.QUALIFIED_OLD_CONTEXTS and name=='worker_old':
            from tools.okx_overnight.f4union_authority import OLD_BOUND
            return OLD_BOUND
    return CAPS[name]


def active_old_bound():
    from tools.okx_overnight import f4r_context as context
    value=context.context()
    return bounds('worker_old',context_name=None if value is None else value['name'])


def usage():
    from tools.okx_overnight.a1_meter import own_cgroup,process_io
    group=own_cgroup();fields=dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
    own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
    return (own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime,
        int(fields['usage_usec'])/1e6,process_io()['rchar'])


class SourcePhase:
    def __init__(self,name,*,context_name=None):
        require(name in CAPS and threading.current_thread() is threading.main_thread(),
            'F4_SOURCE_PHASE_EXACT_MAIN_THREAD_RESOURCE_PROFILE')
        self.name=name;self.cpu_limit,self.read_limit=bounds(name,context_name=context_name)
        self.context_name=context_name;self.cleanup_failure=None
        self.total=[0,0,0];self.logical=0;self.decode=0;self.active=False;self.failed=False
        self.sampling=False;self.last=0
        self.wall_limit=WALL_CAPS.get(name);self.total_wall=0

    def check(self,*,force=False):
        require(not self.failed,'F4_SOURCE_PHASE_PREVIOUS_RESOURCE_STOP_RETAINED')
        if not self.active:
            result=dict(cpu_seconds=max(self.total[:2]),read_bytes=max(self.total[2],self.logical)+self.decode)
            if self.wall_limit is not None:result['wall_seconds']=self.total_wall
            return result
        now=time.monotonic()
        if self.wall_limit is not None:
            self.failed=self.total_wall+max(0,now-self.wall_started)>=self.wall_limit
            require(not self.failed,'F4_SOURCE_PHASE_'+self.name.upper()+'_WALL_STOP_RETAINED')
        if self.sampling or not force and now-self.last<.05:return
        self.sampling=True
        try:
            current=usage();self.last=now
            value=[self.total[i]+max(0,current[i]-self.before[i]) for i in range(3)]
            cpu=max(value[:2]);reads=max(value[2],self.logical)+self.decode
            self.failed=cpu>=self.cpu_limit or reads>self.read_limit
            require(not self.failed,'F4_SOURCE_PHASE_'+self.name.upper()+'_CPU_READ_STOP_RETAINED')
            result=dict(cpu_seconds=cpu,read_bytes=reads)
            if self.wall_limit is not None:
                result['wall_seconds']=self.total_wall+max(0,now-self.wall_started)
            return result
        finally:self.sampling=False

    def start(self):
        require(not self.active and not self.failed,'F4_SOURCE_PHASE_CUMULATIVE_NO_RESET')
        self.before=usage();self.previous=signal.getsignal(signal.SIGPROF)
        self.previous_timer=signal.getitimer(signal.ITIMER_PROF)
        self.timer_started=time.process_time();self.active=True;self.last=0
        self.wall_started=time.monotonic()
        # Kernel one-shot termination also covers a long native Arrow/SQL
        # call: a deferred Python SIGPROF handler is not a hard CPU boundary.
        # Nested fixture/worker alarms can only shorten this exact allowance.
        remaining=self.cpu_limit-max(self.total[:2])
        require(remaining>0,'F4_SOURCE_PHASE_CUMULATIVE_CPU_ALLOWANCE_EXHAUSTED')
        if self.previous_timer[0]:remaining=min(remaining,self.previous_timer[0])
        if self.wall_limit is not None:
            self.previous_alarm=signal.getsignal(signal.SIGALRM)
            self.previous_wall_timer=signal.getitimer(signal.ITIMER_REAL)
            wall_remaining=self.wall_limit-self.total_wall
            require(wall_remaining>0,'F4_SOURCE_PHASE_CUMULATIVE_WALL_ALLOWANCE_EXHAUSTED')
            if self.previous_wall_timer[0]:wall_remaining=min(wall_remaining,self.previous_wall_timer[0])
            # Default disposition terminates even when Python's handler is
            # deferred by native work. Never extend an enclosing real timer.
            signal.signal(signal.SIGALRM,signal.SIG_DFL)
            signal.setitimer(signal.ITIMER_REAL,wall_remaining)
        signal.signal(signal.SIGPROF,signal.SIG_DFL)
        signal.setitimer(signal.ITIMER_PROF,remaining)
        self.check(force=True)

    @contextmanager
    def scope(self):
        from tools.okx_overnight.f4_failure_cleanup import finish
        try:
            self.start()
            yield self
        finally:
            primary=sys.exc_info()[1]
            finish(primary,self.close)
            if primary is not None:self.cleanup_failure=getattr(primary,'_hmd_cleanup_failures',None)

    def close(self):
        if not self.active:return
        try:self.check(force=True)
        finally:
            try:
                current=usage()
                self.total=[self.total[i]+max(0,current[i]-self.before[i]) for i in range(3)]
            finally:
                elapsed=max(0,time.monotonic()-self.wall_started)
                self.total_wall+=elapsed
                if self.wall_limit is not None:
                    signal.setitimer(signal.ITIMER_REAL,0)
                    signal.signal(signal.SIGALRM,self.previous_alarm)
                    remaining,interval=self.previous_wall_timer
                    if remaining:remaining=max(.000001,remaining-elapsed)
                    signal.setitimer(signal.ITIMER_REAL,remaining,interval)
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
