"""F2-R explicit new runtime context; original frozen module unchanged."""
"""Offline F2 native package child, never its controller/launcher/CAS.

No direct CLI. The finite controller must authenticate A1/V06 terminal,
reserve the whole F2 worker+publication, own the normal slot and collect the
actual Docker terminal itself. Pinned receipts and generated tests are not
actual-grant substitutes. No network, user-environment writes or raw deletion.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import time

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_package as package,f_finish_f2m_probe as probe
from tools.okx_overnight import f_finish_f2m_release as release,f_finish_f2m_runtime as runtime
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight.n03_package import pinned
from tools.run_okx_nonbook_t1_20261112 import IDENTITY

GIB=1024**3
MIB=1024**2
NAME=probe.NAME+'package'
PHASE='/primus.slice/primus-build.slice/'+probe.SLICE
UNIT=PHASE+'/'+NAME+'.service'
READ_CAP=32*GIB
CAPS=dict(package_cpu_seconds=5400,publication_cpu_seconds=6000,read_bytes=READ_CAP,
    package_temp_bytes=256*MIB,publication_output_bytes=4*GIB,wall_seconds=3*3600)


def registration(value,*,now):
    require(type(value) is dict and set(value)=={'schema','worker_registration_sha256',
        'source_zip_sha256','result_sha256','actual_terminal_sha256','container_id',
        'manifest_sha256','deadline_epoch','f_deadline_epoch','phase_cpu_start_seconds','caps'},
        'F2_PUBLISH_EXACT_REGISTRATION_FIELDS')
    require(value['schema']=='HMD_F2_NATIVE_PUBLICATION_V1' and value['caps']==CAPS
        and all(type(n) is int for n in value['caps'].values())
        and type(value['deadline_epoch']) in (int,float) and math.isfinite(value['deadline_epoch'])
        and now<value['deadline_epoch']-120<=f.DEADLINE-120
        and value['f_deadline_epoch']==f.DEADLINE
        and type(value['phase_cpu_start_seconds']) in (int,float)
        and math.isfinite(value['phase_cpu_start_seconds']) and value['phase_cpu_start_seconds']>=0,
        'F2_PUBLISH_FIXED_CAPS_CLOCK_AND_PHASE_BASELINE')
    for key in ('worker_registration_sha256','source_zip_sha256','result_sha256',
                'actual_terminal_sha256','container_id','manifest_sha256'):f.digest(value[key])
    return value


def security(*,relative,status,interfaces,own,phase,parent):
    limits={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(relative==UNIT and status.get('NoNewPrivs')=='1'
        and all(status.get(key)=='0000000000000000' for key in ('CapEff','CapPrm','CapBnd','CapAmb'))
        and interfaces=={'lo'} and own==phase==limits
        and parent=={'cpu.max':'300000 100000','memory.max':str(8*GIB)},
        'F2_PUBLISH_ACTUAL_KERNEL_SHARED_OFFLINE_SECURITY')
    return dict(unit=NAME+'.service',phase_cgroup=PHASE,aggregate_cpus=1,
        aggregate_memory_bytes=2*GIB,network_interfaces=['lo'],all_capabilities_dropped=True,
        no_new_privileges=True,swap_bytes=0)


def observe_security():
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    status={k:v.strip() for k,v in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    root=Path('/sys/fs/cgroup');keys=('cpu.max','memory.max','memory.swap.max','pids.max')
    def values(path,names):return {key:(path/key).read_text().strip() for key in names}
    return security(relative=relative,status=status,interfaces=interfaces,
        own=values(root/relative.lstrip('/'),keys),phase=values(root/PHASE.lstrip('/'),keys),
        parent=values(root/Path(PHASE).parent.as_posix().lstrip('/'),('cpu.max','memory.max')))


def costs(reg,*,now,started,phase_cpu,rchar,logical,allocation,original_allocation):
    """Actual slice CPU includes fixture/user children; fixed child-read debits.

    During package preparation count all F2-root inodes once. The completed
    worker's retained output/temp are NOT silently assigned to zero or deleted.
    Native-child conservative logical reads are ADDED to own rchar, not max().
    """
    require(all(type(value) in (int,float) and math.isfinite(value) and value>=0 for value in
        (now,started,phase_cpu,rchar,logical,reg['phase_cpu_start_seconds'])),
        'F2_PUBLISH_FINITE_MEASUREMENTS')
    require(now<reg['deadline_epoch']-120 and 0<=now-started<CAPS['wall_seconds']
        and reg['phase_cpu_start_seconds']<=phase_cpu<reg['phase_cpu_start_seconds']+CAPS['package_cpu_seconds']-60
        and rchar+logical<=READ_CAP,'F2_PUBLISH_FORWARD_CPU_TIME_ALL_READ_CAPS')
    require(all(type(value[key]) is int and value[key]>=0 for value in (allocation,original_allocation)
        for key in ('output_bytes','temp_bytes'))
        and original_allocation['output_bytes']<=48*GIB and original_allocation['temp_bytes']<=32*GIB
        and allocation['output_bytes']<=original_allocation['output_bytes']+CAPS['publication_output_bytes']
        and allocation['temp_bytes']<=original_allocation['temp_bytes']+CAPS['package_temp_bytes'],
        'F2_PUBLISH_ALL_RETAINED_PHYSICAL_OUTPUT_TEMP_INCLUDED')
    return dict(phase_cpu_seconds=phase_cpu-reg['phase_cpu_start_seconds'],
        read_bytes_charged=logical+rchar,read_basis='SELF_RCHAR_PLUS_LOGICAL_AND_NONREFUNDABLE_CHILD_RESERVATIONS',
        all_f2_root_allocation=allocation,original_worker_allocation=original_allocation,
        consumer_released=False)


def native_argv(registration_sha256,reg,*,now):
    registration(reg,now=now);f.digest(registration_sha256)
    run=runtime.RUN;source=run/'source';state=run/'publication'
    code="import sys;sys.path.insert(0,"+repr(str(source))+");from tools.okx_overnight.f_finish_f2m_publish import inside;inside("+repr(registration_sha256)+")"
    seconds=max(1,min(CAPS['wall_seconds'],int(reg['deadline_epoch']-now-120)))
    return ['sudo','-n','systemd-run','--unit='+NAME,'--wait','--pipe','--collect',
        '--uid=1000','--gid=1000','--working-directory='+str(source),
        '--property=Slice='+probe.SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(seconds),
        '--property=TimeoutStopSec=10','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict',
        '--property=ReadWritePaths='+str(state)+' '+str(run/'out'),
        '--property=ReadOnlyPaths='+str(source)+' '+str(run/'control')+' '+str(run/'source.zip'),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=TMPDIR='+str(state/'_tmp'),'/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]


def inside(registration_sha256):
    """Must be invoked ONLY by the admitted frozen controller, not directly."""
    from collectors.okx.core30 import monitor_health
    from tools.okx_overnight.authority import exclusive_json,host_admission
    run=runtime.RUN;work=run/'publication';os.umask(0o077);started=time.time()
    require(os.getuid()==os.geteuid()==1000 and Path.cwd()==run/'source',
        'F2_PUBLISH_ACTUAL_OWNER_AND_FROZEN_WORKDIR')
    isolation=observe_security()
    pub=registration(json.loads(pinned(work/'registration.json',registration_sha256,
        maximum=MIB,guard=lambda:None,charge=lambda n:None)),now=started)
    raw=pinned(run/'control/worker-registration.json',pub['worker_registration_sha256'],
        maximum=MIB,guard=lambda:None,charge=lambda n:None);worker=json.loads(raw)
    require(sha(run/'source.zip')==pub['source_zip_sha256']==worker['source_zip_sha256']
        and worker['manifest_sha256']==pub['manifest_sha256']
        and worker['f_deadline_epoch']==pub['f_deadline_epoch']
        and worker['publication_deadline_epoch']==pub['deadline_epoch'],
        'F2_PUBLISH_EXACT_WORKER_SOURCE_MANIFEST_AND_FIXED_FINALIZATION')
    for name,pin in worker['source_sha256'].items():
        require(sha(run/'source'/name)==pin,'F2_PUBLISH_ALL_FROZEN_SOURCE_MEMBERS')
    result=json.loads(pinned(run/'out/result.json',pub['result_sha256'],maximum=8*MIB,
        guard=lambda:None,charge=lambda n:None))
    actual=json.loads(pinned(run/'control/actual-terminal.json',pub['actual_terminal_sha256'],maximum=MIB,
        guard=lambda:None,charge=lambda n:None))
    worker=dict(worker,registration_sha256=pub['worker_registration_sha256'],
        result_sha256=pub['result_sha256'],actual_terminal_sha256=pub['actual_terminal_sha256'])
    release.settled_result(worker,result,actual,cid=pub['container_id'],now=time.time())
    original=meter.allocation(run);logical=0;last=-float('inf');latest={}
    phase=Path('/sys/fs/cgroup'+PHASE)
    require(bool(os.statvfs(a.PHYSICAL/'storage').f_flag & os.ST_RDONLY)
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==worker['boot_id'],
        'F2_PUBLISH_READONLY_STORAGE_AND_SAME_BOOT')
    from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
    health=MonitorPause(a.RUNTIME/'state/monitoring/discord_monitor.json',persist=EventJournal(work/'monitor-events'))
    health_last=-float('inf')
    def hard_guard(force=False):
        nonlocal last,latest
        require(time.time()<pub['deadline_epoch']-120 and logical<=READ_CAP,'F2_PUBLISH_FAST_BOUND')
        if not force and time.monotonic()-last<2:return
        last=time.monotonic()
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==pub['manifest_sha256']
            and sha('/etc/primus-hmd-volume/policy.json')==worker['policy_sha256']
            and sha(IDENTITY)==worker['identity_sha256'],
            'F2_PUBLISH_UNCHANGED_MANIFEST_AND_VOLUME_IDENTITY_POLICY')
        ack=json.loads((run/'control/guard.json').read_bytes())
        require(0<=time.time()-ack['epoch']<=120 and ack['pub_registration_sha256']==registration_sha256
            and ack['actual_source_writer_terminal'] is ack['actual_a1_terminal'] is ack['actual_f2_clean_terminal'] is True,
            'F2_PUBLISH_FRESH_ACTUAL_CONTROLLER_ACK')
        host_admission(bulk=run,local=a.RUNTIME/'logs',headroom=False)
        used=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        latest=costs(pub,now=time.time(),started=started,phase_cpu=used,
            rchar=meter.process_io()['rchar'],logical=logical,allocation=meter.allocation(run),original_allocation=original)
        atomic_json(work/'progress.json',dict(latest,updated_epoch=time.time()))
    def guard(force=False):
        nonlocal health_last
        hard_guard(force)
        if force or time.monotonic()-health_last>=2:
            health.wait(hard_guard=lambda:hard_guard(True))
            health_last=time.monotonic()
    def charge(kind,size):
        nonlocal logical
        require(kind in {'read_bytes','decode_bytes','output_bytes'} and type(size) is int and size>=0,
            'F2_PUBLISH_EXACT_NATIVE_IO_COST')
        if kind!='output_bytes':logical+=size
        guard()
    def stop(*_):raise TimeoutError('F2_PUBLISH_CLEAN_FINITE_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(min(pub['deadline_epoch']-time.time()-120,CAPS['wall_seconds']))))
    try:
        guard();shadow=run/'out/public-layout-shadow'
        prepared=release.prepare_metadata(a.PHYSICAL/'storage',shadow,work/'work',worker,result,actual,
            cid=pub['container_id'],guard=guard,charge=charge,now=time.time())
        fixtures=package.reader_regression(a.PHYSICAL/'storage',run/'source',work/'work',prepared,guard=guard,charge=charge)
        links=package.shadow_reader(shadow,prepared,guard=guard,charge=charge)
        witnessed=package.verify_and_acl(shadow,prepared,work/'post-acl.jsonl',guard=guard,charge=charge)
        guard(True);exclusive_json(work/'prepared.json',dict(prepared,status='F2_PRIVATE_NATIVE_PACKAGE_PASS_NOT_PUBLICATION',
            fixtures=fixtures,links=links,post_acl=witnessed,security=isolation,
            publication_registration_sha256=registration_sha256,source_zip_sha256=pub['source_zip_sha256'],
            measured=latest,consumer_released=False,provider_gets=0,raw_deleted=0))
    except BaseException as exc:
        exclusive_json(work/'failure.json',dict(status='F2_NATIVE_PACKAGE_FAILED_RETAINED_NOT_RELEASE',
            error_type=type(exc).__name__,reason=str(exc)[:240],measured=latest,
            publication_registration_sha256=registration_sha256,consumer_released=False))
        raise
    finally:signal.alarm(0)
