"""HMD-only post-launcher host limit, not a replacement for primus-build.

The normal launcher moves its own PID into a new shared-build scope. Limits
on an outer transient service do not follow that move. A future explicitly
approved recovery must call this BEFORE opening ledgers or reserving work.
Importing this module does nothing; it never changes the global launcher,
shared slice, another process's scope or an installed service.
"""
import os
from pathlib import Path
import subprocess

from collectors.okx.venue_bars import require

PREFIX='/primus.slice/primus-build.slice/'
LIMITS={'cpu.max':'100000 100000','memory.max':str(2*1024**3),
    'memory.swap.max':'0','pids.max':'128'}


def scope_name(pid,start,relative):
    require(type(pid) is int and pid>1 and type(start) is str
        and start.isascii() and start.isdecimal() and int(start)>0,
        'F4_HOST_ACTUAL_PID_AND_START_TICKS')
    name=f'primus-build-{pid}-{start}.scope'
    require(relative==PREFIX+name,'F4_HOST_ONLY_THIS_PID_EXACT_NORMAL_SCOPE')
    return name


def identity():
    require(os.getuid()==os.geteuid()==1000,'F4_HOST_PROFILE_ONLY_BOBBY')
    pid=os.getpid()
    start=Path('/proc/self/stat').read_text().rsplit(')',1)[1].split()[19]
    raw=Path('/proc/self/cgroup').read_text().strip()
    require(raw.startswith('0::') and '\n' not in raw,'F4_HOST_UNIFIED_ACTUAL_CGROUP')
    relative=raw[3:]
    return pid,start,relative,scope_name(pid,start,relative)


def observed(relative):
    base=Path('/sys/fs/cgroup'+relative)
    return {key:(base/key).read_text().strip() for key in LIMITS}


def enforce(*,memory_bytes=None):
    """Narrow only our ephemeral normal scope; fail before any market work.

    This function requires an actual inherited ordinary build-slot FD and
    authentic aggregate limits. It cannot acquire/bypass a busy slot. The
    returned witness uses kernel observations, never requested properties.
    """
    from tools.okx_overnight.n02_tests import normal_slot
    require(memory_bytes is None or type(memory_bytes) is int and memory_bytes in (1024**3,2*1024**3),
        'F4_HOST_ONLY_APPROVED_ONE_OR_TWO_GIB')
    limits=dict(LIMITS)
    if memory_bytes is not None:limits['memory.max']=str(memory_bytes)
    admission=normal_slot()
    before=identity();pid,start,relative,unit=before
    if observed(relative)!=limits:
        subprocess.run(['sudo','-n','systemctl','set-property','--runtime',unit,
            'CPUQuota=100%','MemoryMax='+limits['memory.max'],
            'MemorySwapMax=0','TasksMax=128'],check=True,timeout=15)
    require(identity()==before,'F4_HOST_OWN_SCOPE_IDENTITY_UNCHANGED')
    actual=observed(relative)
    require(actual==limits,'F4_HOST_ACTUAL_POST_ATTACH_ONE_CPU_TWO_GIB')
    normal_slot()
    return dict(schema='HMD_F4_POST_LAUNCHER_OWN_SCOPE_V1',pid=pid,start_ticks=start,
        cgroup=relative,unit=unit,actual_limits=actual,normal_slot=admission,
        global_launcher_changed=False,other_scope_changed=False)
