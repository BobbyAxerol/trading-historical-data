"""A1 stdlib resource measurements/fences, not a launcher or approval grant."""
import os
from pathlib import Path
import resource
import stat

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.authority import CAPS,DEADLINE,GIB

MIB=1024**2


def allocation(root, *, seen=None):
    """Unique physical inodes; temp/scratch cannot masquerade as payload.

    Logical sizes and block allocations are both reported; the conservative
    greater value is used for caps. No payload file is opened or unlinked.
    All attempts/pilots must stay below root so retained failures count too.
    """
    root=Path(root)
    require(root.resolve()==root and root.is_dir(),'A1_METER_PHYSICAL_ROOT')
    device=root.stat().st_dev;seen=set() if seen is None else seen;result=dict(temp_bytes=0,output_bytes=0,
        logical_bytes=0,allocated_bytes=0,files=0)
    for directory,folders,files in os.walk(root,followlinks=False):
        for name in folders:
            path=Path(directory)/name
            try:
                require(not path.is_symlink() and path.stat().st_dev==device,'A1_METER_DIRECTORY_DEVICE_SYMLINK')
            except FileNotFoundError:
                require(bool({'_scratch','_tmp'} & set(path.relative_to(root).parts)),
                    'A1_METER_IMMUTABLE_DIRECTORY_DISAPPEARED')
        for name in files:
            path=Path(directory)/name;relative=path.relative_to(root)
            try:st=path.lstat()
            except FileNotFoundError:
                # Engine-owned spill cleanup and atomic JSON rename may race
                # this metadata sample. Missing immutable shards may NOT.
                require(bool({'_scratch','_tmp'} & set(relative.parts)) or name.endswith('.json.tmp'),
                    'A1_METER_IMMUTABLE_FILE_DISAPPEARED')
                continue
            require(stat.S_ISREG(st.st_mode) and st.st_dev==device,'A1_METER_FILE_DEVICE_TYPE')
            identity=(st.st_dev,st.st_ino)
            if identity in seen:continue
            seen.add(identity)
            temp=bool({'_scratch','_tmp'} & set(relative.parts)) or name.startswith('candidate.sqlite')
            result['temp_bytes' if temp else 'output_bytes']+=max(st.st_size,st.st_blocks*512)
            result['logical_bytes']+=st.st_size;result['allocated_bytes']+=st.st_blocks*512;result['files']+=1
    return result


def allocation_many(roots):
    """Count retained generations once by physical inode, without reading payload."""
    require(isinstance(roots,(tuple,list)) and 0<len(roots)<=16,'A1_METER_FINITE_ROOTS')
    seen=set();total=None
    for root in roots:
        facts=allocation(root,seen=seen)
        total=facts if total is None else {key:total[key]+facts[key] for key in total}
    return total


def process_io():
    result={k:int(v) for k,v in (line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())}
    require(all(k in result and result[k]>=0 for k in ('rchar','wchar','read_bytes','write_bytes')),
        'A1_METER_PROCESS_IO_AVAILABLE')
    return result


def own_cgroup():
    entries=Path('/proc/self/cgroup').read_text().splitlines()
    require(len(entries)==1 and entries[0].startswith('0::/'),'A1_METER_CGROUP_V2')
    relative=entries[0].split('::',1)[1]
    root=Path('/sys/fs/cgroup')/relative.lstrip('/')
    require(root.is_dir() and root.resolve()==root,'A1_METER_OWN_CGROUP')
    return root


def cgroup_measurement():
    root=own_cgroup()
    expected={'cpu.max':'200000 100000','memory.max':str(4*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(all((root/key).read_text().strip()==value for key,value in expected.items()),
        'A1_METER_EXACT_WORKER_CAPS')
    used=dict(line.split() for line in (root/'cpu.stat').read_text().splitlines())
    return dict(cgroup_cpu_seconds=int(used['usage_usec'])/1e6,
        cgroup_memory_current_bytes=int((root/'memory.current').read_text()),
        cgroup_memory_peak_bytes=int((root/'memory.peak').read_text()) if (root/'memory.peak').exists() else None,
        cgroup_memory_peak_status='MEASURED' if (root/'memory.peak').exists() else 'UNAVAILABLE_NOT_INVENTED',
        device_io_stat=(root/'io.stat').read_text()[:65536] if (root/'io.stat').exists() else None)


def process_measurement():
    own=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
    return dict(process_tree_cpu_seconds=own.ru_utime+own.ru_stime+children.ru_utime+children.ru_stime,
        process_peak_rss_kib=own.ru_maxrss,process_io=process_io())


def fence(facts,*,now,deadline_epoch,cpu_debit=0,read_debit=0,logical_reads=0,hard_deadline=None,caps=None):
    """Pure guard arithmetic; both estimated logical and actual syscall reads.

    Caller MUST supply measured allocations from the whole A1 namespace, not
    just the successful attempt. Debits include tests/controllers/failed runs.
    cgroup CPU covers decoder/SQL threads in addition to process-tree samples.
    No finalization/PASS is produced here; this guards forward work only.
    """
    caps=CAPS['N02'] if caps is None else caps
    require(all(type(caps.get(key)) is int and caps[key]>0 for key in
        ('cpu_seconds','read_bytes','temp_bytes','output_bytes')),'A1_EXPLICIT_FINITE_CAPS')
    require(all(type(v) in (int,float) and v>=0 and v<float('inf') for v in
        (now,deadline_epoch,cpu_debit,read_debit,logical_reads,facts['process_tree_cpu_seconds'],
         facts['cgroup_cpu_seconds'],facts['temp_bytes'],facts['output_bytes'],facts['process_io']['rchar'])),
        'A1_METER_FINITE_NONNEGATIVE')
    cpu=cpu_debit+max(facts['process_tree_cpu_seconds'],facts['cgroup_cpu_seconds'])
    reads=read_debit+max(logical_reads,facts['process_io']['rchar'])
    limit=DEADLINE if hard_deadline is None else hard_deadline
    require(type(limit) in (int,float) and 0<limit<float('inf'),'A1_FINITE_HARD_DEADLINE')
    require(now<min(deadline_epoch,limit)-60,'A1_WALL_FINALIZATION_RESERVE')
    require(cpu<caps['cpu_seconds']-60,'A1_CPU_FINALIZATION_RESERVE')
    require(reads<=caps['read_bytes'],'A1_ALL_READ_CAP')
    require(facts['temp_bytes']<=caps['temp_bytes'],'A1_ALL_TEMP_CAP')
    require(facts['output_bytes']<caps['output_bytes']-8*MIB,'A1_ALL_OUTPUT_FINALIZATION_RESERVE')
    require(facts['temp_bytes']+facts['output_bytes']<=caps['temp_bytes']+caps['output_bytes'],
        'A1_AGGREGATE88_GIB_CAP')
    return dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,
        read_basis='MAX_LOGICAL_CHARGED_AND_ACTUAL_RCHAR_PLUS_PRIOR_ATTEMPTS',
        temp_bytes=facts['temp_bytes'],output_bytes=facts['output_bytes'],
        forward_work_allowed=True,acceptance_pass=False,consumer_released=False)
