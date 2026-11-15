"""One bounded metadata queue -> ordinary primus-build -> frozen F2 controller.

Does not hold/bypass the heavy slot, signal A1, repeat a data start or re-pin
an external manifest. Queue phase settles its own full F0 debit before exec;
F2 separately reserves its whole pipeline after its fresh actual admission.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import sqlite3
import sys
import time

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_admission as admission,f_finish_f2_control as control
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight import a1_meter as meter

GIB=1024**3;MIB=1024**2
RUN=a.RUN/'f2-waiter-r5'
CONFIG=a.REPO/'configs/okx_finish_f2_waiter_20261115_r5.json'
NAME='primus-hmd-okx-f2-queue-20261115-r5'
SLICE='primus-build-hmdfqueue.slice'
CGROUP='/primus.slice/primus-build.slice/'+SLICE+'/'+NAME+'.service'
CAPS=dict(cpu_seconds=900,read_bytes=8*GIB,output_bytes=4*MIB)
TOKEN=hashlib.sha256(b'F0-F2-QUEUE-RESTORE-AFTER-NATIVE-PREP-R5-20261115').hexdigest()
APPROVAL_ENV='PRIMUS_HMD_FINISH_F_APPROVED'
# Five minutes permit final observation of an already timely A1 receipt;
# they never extend A1 execution/publication authority. A still-running A1
# cannot become a valid successor after its own fixed deadline.
END=min(f.DEADLINE-27*3600,admission.predecessor.DEADLINE+300)
MODEL=dict(poll_seconds=60,host_seconds=300,startup_cpu_millis=60000,
    startup_read_bytes=128*MIB,poll_cpu_millis=100,poll_read_bytes=512*1024,
    host_cpu_millis=200,host_read_bytes=2*MIB,uncertainty_factor=2)


def source():
    return pack(closure(a.REPO,['tools/okx_overnight/f_finish_f2_waiter.py',
        'tests/test_okx_finish_f2_waiter.py']))


def candidate_config():
    raw,pins=source()
    return dict(schema='HMD_F2_FINITE_METADATA_QUEUE_V1',caps=CAPS,
        handoff_deadline_epoch=END,f_deadline_epoch=f.DEADLINE,token=TOKEN,
        predecessor_deadline_epoch=admission.predecessor.DEADLINE,whole_wait_model=MODEL,
        required_approval_environment={APPROVAL_ENV:'approved'},
        f2_execution_config_sha256=sha(control.CONFIG),source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        source_sha256=pins,automatic_worker_retries=0,provider_requests=0,raw_deleted=0)


def remaining_fit(now):
    """Measured LOCAL-client loads, not response size or a renewed F budget.

    /proc rchar includes reaped children: sudo/docker/systemctl/guard startup
    reads are charged even on a warm cache. Keep every probe/mount check;
    reserve the whole remaining predecessor horizon with2x uncertainty.
    """
    require(type(now) in (int,float) and math.isfinite(now)
        and f.ACTIVATED<=now<END,'F2_QUEUE_FIXED_REMAINING_FIT_CLOCK')
    seconds=END-now
    polls=math.ceil(seconds/MODEL['poll_seconds'])+1
    hosts=math.ceil(seconds/MODEL['host_seconds'])+1
    cpu=MODEL['uncertainty_factor']*(MODEL['startup_cpu_millis']+
        polls*MODEL['poll_cpu_millis']+hosts*MODEL['host_cpu_millis'])
    reads=64*MIB+MODEL['uncertainty_factor']*(MODEL['startup_read_bytes']+
        polls*MODEL['poll_read_bytes']+hosts*MODEL['host_read_bytes'])
    require(cpu<(CAPS['cpu_seconds']-30)*1000 and reads<CAPS['read_bytes'],
        'F2_QUEUE_WHOLE_REMAINING_MODEL_DOES_NOT_FIT')
    return dict(status='WHOLE_REMAINING_METADATA_WAIT_MODELED_FIT_NOT_A1_ACCEPTANCE',
        predecessor_deadline_epoch=admission.predecessor.DEADLINE,
        handoff_deadline_epoch=END,remaining_seconds=seconds,polls=polls,
        host_checks=hosts,cpu_millis_with_margin=cpu,read_bytes_with_margin=reads,
        uncertainty_factor=MODEL['uncertainty_factor'])


def decision(predecessor):
    status=predecessor.get('status')
    if status in {'WAIT_A1_ACTUAL_RUNNING','WAIT_A1_CONTROLLER_PUBLICATION'}:return 'WAIT'
    require(status=='F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION',
        'F2_QUEUE_AUTHENTICATED_PREDECESSOR_ONLY_NO_FAILED_UPSTREAM_RETRY')
    return 'HANDOFF'


def handoff():
    code='import sys;sys.path.insert(0,'+repr(str(a.REPO))+');from tools.okx_overnight.f_finish_f2_control import run;raise SystemExit(run())'
    # --wait also covers a different job acquiring the slot between the A1
    # terminal observation and this exec. Never run the heavy command naked.
    return ['/usr/local/bin/primus-build','--wait','--',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-S','-B','-c',code]


def launch_argv(now):
    """Pure exact metadata-unit descriptor, including its non-secret F flag.

    Owner activation/source/previous-terminal/ledger settlement/host gates
    must be authenticated BEFORE a caller executes it. Rendering grants no
    authority and starts nothing. The ordinary worker handoff inherits the
    SAME flag; neither queue nor F2 silently removes its approval gate.
    """
    remaining_fit(now)
    code='import sys;sys.path.insert(0,'+repr(str(a.REPO))+');from tools.okx_overnight.f_finish_f2_waiter import run;run()'
    return ['sudo','-n','systemd-run','--unit='+NAME,
        '--description=Primus HMD finite F2 metadata queue r5; no new A1',
        '--property=User=bobby','--property=Group=bobby',
        '--property=WorkingDirectory='+str(a.REPO),'--property=Slice='+SLICE,
        '--property=CPUQuota=25%','--property=MemoryMax=256M','--property=MemorySwapMax=0',
        '--property=TasksMax=64','--property=PrivateNetwork=yes','--property=ProtectSystem=full',
        '--property=ReadOnlyPaths='+str(a.REPO),'--property=NoNewPrivileges=no',
        '--property=Restart=no','--property=KillMode=control-group','--property=TimeoutStopSec=30',
        '--property=RuntimeMaxSec='+str(int(f.DEADLINE-now-60)),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv='+APPROVAL_ENV+'=approved',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-S','-B','-c',code]


def costs(*,now,cpu,rchar,logical,output):
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0
        for n in (now,cpu,rchar,logical,output)) and f.ACTIVATED<=now<END
        and cpu<CAPS['cpu_seconds']-30 and rchar+logical<CAPS['read_bytes']
        and output<CAPS['output_bytes']-65536,'F2_QUEUE_FINITE_COST_OR_HANDOFF_CLOCK_STOP')
    return dict(cpu_seconds=cpu,read_bytes=rchar+logical,output_bytes=output)


def security(relative,own,parent,status):
    expected={'cpu.max':'25000 100000','memory.max':str(256*MIB),'memory.swap.max':'0','pids.max':'64'}
    # Trusted LOCAL Docker/DBus client needs the existing sudo authority.
    # NNP remains mandatory on the independent data/native-reader workers.
    require(status.get('NoNewPrivs')=='0' and relative==CGROUP and own==expected
        and parent=={'cpu.max':'300000 100000','memory.max':str(8*GIB)},
        'F2_QUEUE_EXACT_ACTUAL_LIGHTWEIGHT_SHARED_PROFILE')


def run():
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get(APPROVAL_ENV)=='approved',
        'F2_QUEUE_APPROVED_BOBBY_EXACT_PROJECT')
    raw,pins=source();committed_source(a.REPO,raw,pins)
    config=a.document(CONFIG);require(f.encoded(config)==f.encoded(candidate_config()),'F2_QUEUE_FROZEN_SOURCE_CONFIG')
    import subprocess
    require(subprocess.check_output(['git','show','HEAD:'+CONFIG.relative_to(a.REPO).as_posix()],timeout=20)==a.read(CONFIG),
        'F2_QUEUE_SEPARATELY_COMMITTED_CONFIG')
    control.checked_config();a.frozen_a1()
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    root=Path('/sys/fs/cgroup');own=root/relative.lstrip('/')
    security(relative,{k:(own/k).read_text().strip() for k in ('cpu.max','memory.max','memory.swap.max','pids.max')},
        {k:(root/'primus.slice/primus-build.slice'/k).read_text().strip() for k in ('cpu.max','memory.max')},
        {k:v.strip() for k,v in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())})
    a.host()
    fit=remaining_fit(time.time())
    require(not RUN.exists() and not control.runtime.RUN.exists(),'F2_QUEUE_ONE_NEW_ROOT_NO_DUPLICATE_WORKER')
    binding=a.document(a.RUN/'activation.json')['config_sha256'];db=sqlite3.connect(a.RUN/'budget.sqlite',isolation_level=None)
    budget=f.costs(cpu_millis=CAPS['cpu_seconds']*1000,read_bytes=CAPS['read_bytes'],output_bytes=CAPS['output_bytes'])
    reserved=False;done=False;failure=None;last_host=time.monotonic()
    def measured():
        cpu=sum(v.ru_utime+v.ru_stime for v in (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))
        allocation=meter.allocation(RUN)
        return costs(now=time.time(),cpu=cpu,rchar=meter.process_io()['rchar'],logical=64*MIB,
            output=allocation['output_bytes']+allocation['temp_bytes'])
    def stop(*_):raise TimeoutError('F2_QUEUE_FINITE_CLEAN_STOP_NO_WORKER')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGALRM,stop)
    signal.alarm(max(1,int(END-time.time())))
    try:
        f.reserve(db,binding=binding,token=TOKEN,stage='F0',kind='PROBE',source_sha=config['source_zip_sha256'],
            budget=budget,now_ms=int(time.time()*1000));reserved=True
        os.umask(0o077);RUN.mkdir(mode=0o700)
        exclusive_json(RUN/'registration.json',dict(config,actual_remaining_wait_fit=fit))
        while True:
            require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
                'F2_QUEUE_HOST_MEMORY_FLOOR')
            if time.monotonic()-last_host>=MODEL['host_seconds']:a.host();last_host=time.monotonic()
            current=measured()
            predecessor=admission.inspect_predecessor()
            atomic_json(RUN/'progress.json',dict(status='F2_QUEUE_'+decision(predecessor),
                observed_epoch=time.time(),predecessor=predecessor,measured=current,
                worker_started=False,consumer_released=False))
            if decision(predecessor)=='HANDOFF':
                control.checked_config();a.host();a.frozen_a1()
                require(not control.runtime.RUN.exists(),'F2_QUEUE_NO_OTHER_F2_GENERATION')
                exclusive_json(RUN/'handoff.json',dict(status='QUEUE_PHASE_COMPLETED_NOT_WORKER_ACCEPTANCE',
                    predecessor=predecessor,argv=handoff(),finished_epoch=time.time(),measured=measured(),retained_debit=budget,
                    worker_started=False,consumer_released=False))
                f.settle(db,binding=binding,token=TOKEN,actual=budget,outcome='PASS',fault=None,now_ms=int(time.time()*1000))
                done=True;break
            time.sleep(MODEL['poll_seconds'])
    except BaseException as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
        raise
    finally:
        signal.alarm(0)
        if reserved and not done:
            f.settle(db,binding=binding,token=TOKEN,actual=budget,outcome='BLOCKED',
                fault=control.failure_fault(failure or dict(reason='UNKNOWN_QUEUE_STOP',error_type='Unknown')),
                now_ms=int(time.time()*1000))
            if RUN.is_dir():exclusive_json(RUN/'failure.json',dict(status='QUEUE_STOP_RETAINED_NO_WORKER',failure=failure,retained_debit=budget))
        db.close()
    # Replace this queue process; its wait phase actually ended. The ordinary
    # launcher retains UID/cwd/env and owns the sole build slot through F2.
    os.execv(handoff()[0],handoff())


if __name__=='__main__':run()
