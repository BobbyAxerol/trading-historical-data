"""Finite owned-child supervision; inaccessible LIVE IO is never waived.

A terminal race is accepted only after wait/poll proves the exact direct child
has exited. Its full read reservation remains charged, not measured as zero.
No host /proc policy, unrelated process or historical helper is changed.
"""
import os
from pathlib import Path
import resource
import select
import signal
import subprocess
import time
from collectors.okx.venue_bars import require
from tools.okx_overnight.n03_package import child_limits

MIB=1024**2


def terminal_owned(process, current, identity=None):
    # Direct child: actual waitpid, including successful/failed terminal status.
    if current == process.pid:
        return process.poll() is not None
    # A tracked descendant may use its own session. Pin its exact generation
    # with a pidfd and verify the already authenticated starttime again.
    if identity is None:return False
    descriptor=os.pidfd_open(current,0)
    try:
        fields=(Path('/proc')/str(current)/'stat').read_text().rsplit(')',1)[1].split()
        require((current,fields[19])==identity,'OWNED_CHILD_TERMINAL_GENERATION')
        poller=select.poll();poller.register(descriptor,select.POLLIN)
        return any(flags & select.POLLIN for _,flags in poller.poll(0))
    finally:os.close(descriptor)


def sample(process, highwater, identities):
    queue=[(process.pid,None)];seen=set()
    while queue:
        current,parent=queue.pop()
        if current in seen:continue
        seen.add(current);require(len(seen)<=128,'OWNED_CHILD_TREE_BOUND')
        path=Path('/proc')/str(current)
        try:
            fields=(path/'stat').read_text().rsplit(')',1)[1].split()
            identity=(current,fields[19])
            if current==process.pid:
                require(int(fields[2])==current and int(fields[3])==current,
                        'OWNED_CHILD_PROCESS_GROUP_SESSION')
            else:
                require(int(fields[1])==parent and parent in identities,
                        'OWNED_CHILD_AUTHENTICATED_DESCENDANT_LINEAGE')
            if current in identities:
                require(identities[current]==identity,'OWNED_CHILD_PID_GENERATION_CHANGED')
            identities[current]=identity
            try:
                raw=(path/'io').read_text()
            except PermissionError:
                if terminal_owned(process,current,identity):
                    # Unknown terminal tail remains covered by full reservation.
                    continue
                raise
            value=int(raw.split('rchar:',1)[1].split()[0])
            after=(path/'stat').read_text().rsplit(')',1)[1].split()
            require((current,after[19])==identity,'OWNED_CHILD_STABLE_SAMPLE_GENERATION')
            highwater[identity]=max(highwater.get(identity,0),value)
            children=(path/'task'/str(current)/'children').read_text().split()
            queue.extend((int(child),current) for child in children)
        except (FileNotFoundError,ProcessLookupError):
            # Exited tails remain UNKNOWN/full reserved. Never attribute a new PID.
            continue
    return sum(highwater.values())


def child(argv,log,*,cwd,tmp,guard,charge,timeout=240,read_reserve=4*1024**3):
    require(0<timeout<=240 and 0<read_reserve<=4*1024**3,'OWNED_CHILD_FINITE_LIMITS')
    guard();charge(read_reserve);log=Path(log)
    require(log.resolve()==log and not log.exists() and Path(tmp).is_dir(),
            'OWNED_CHILD_NEW_PRIVATE_LOG_TEMP')
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONNOUSERSITE='1',PIP_NO_INDEX='1',
             PIP_DISABLE_PIP_VERSION_CHECK='1',OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',TMPDIR=str(tmp))
    started=time.monotonic();before=resource.getrusage(resource.RUSAGE_CHILDREN)
    highwater={};identities={};terminal=None
    with log.open('xb') as out:
        process=subprocess.Popen(argv,cwd=cwd,env=env,stdin=subprocess.DEVNULL,stdout=out,
                                 stderr=subprocess.STDOUT,preexec_fn=child_limits,start_new_session=True)
        try:
            while process.poll() is None:
                guard();require(time.monotonic()-started<timeout,'OWNED_CHILD_WALL_STOP')
                observed=sample(process,highwater,identities)
                if observed>read_reserve:charge(observed-read_reserve)
                require(observed<=read_reserve,'OWNED_CHILD_OBSERVED_READ_CAP')
                require(log.stat().st_size<2*MIB,'OWNED_CHILD_LOG_CAP')
                time.sleep(.05)
            terminal=process.returncode
            require(terminal==0,'OWNED_CHILD_NONZERO_RETAIN_LOG')
        finally:
            if process.poll() is None:
                try:os.killpg(process.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                try:process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:os.killpg(process.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    process.wait(timeout=2)
    guard();after=resource.getrusage(resource.RUSAGE_CHILDREN)
    require(log.stat().st_size<=2*MIB,'OWNED_CHILD_FINAL_LOG_CAP')
    return dict(wall_seconds=time.monotonic()-started,
                child_cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime,
                charged_read_bytes=read_reserve,
                read_basis='CONSERVATIVE_CHILD_RESERVATION_NOT_MEASURED_TOTAL',
                observed_rchar_lower_bound_bytes=sum(highwater.values()) if highwater else None,
                terminal_rchar_complete=False,terminal_exit_code=terminal,
                output_log_bytes=log.stat().st_size)
