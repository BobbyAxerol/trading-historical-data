"""One offline package stage for an already terminal, independently pinned F2.

No data worker, fetch, conversion, CAS or user-environment mutation here.
The new controller owns admission, historical debits and four real-user probes.
"""
import json
import os
from pathlib import Path
import signal
import time

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f2q2_context as c
from tools.okx_overnight import f_finish_f2q2_probe as probe
from tools.okx_overnight import f_finish_f2q2_package as fixtures
from tools.okx_overnight import f_finish_f2_package as package
from tools.okx_overnight import f_finish_f2m_release as release
from tools.okx_overnight import f_finish_f2m_publish as predecessor
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight.authority import exclusive_json, host_admission
from tools.okx_overnight.n03_package import pinned
from tools.run_okx_nonbook_t1_20261112 import IDENTITY

NAME=probe.NAME+'package'
PHASE=probe.CGROUP
UNIT=PHASE+'/'+NAME+'.service'


def registration(value, *, now):
    require(type(value) is dict and set(value)=={'schema','authority_sha256','source_zip_sha256',
        'source_sha256','worker_registration_sha256','result_sha256','actual_terminal_sha256',
        'manifest_sha256','deadline_epoch','phase_cpu_start_seconds','caps'},'F2Q2_EXACT_PACKAGE_FIELDS')
    require(value['schema']=='HMD_F2Q2_PACKAGE_V1' and value['authority_sha256']==c.AUTHORITY
        and value['manifest_sha256']==c.MANIFEST and value['result_sha256']==c.RESULT
        and value['deadline_epoch']==c.DEADLINE and c.FIRST<=now<c.DEADLINE-120
        and value['caps']==c.PACKAGE and type(value['source_sha256']) is dict
        and type(value['phase_cpu_start_seconds']) in (int,float)
        and 0<=value['phase_cpu_start_seconds']<10**9,'F2Q2_FIXED_AUTHORITY_SCOPE_CLOCK')
    for key in ('source_zip_sha256','worker_registration_sha256','actual_terminal_sha256'):
        require(type(value[key]) is str and len(value[key])==64
            and set(value[key])<=set('0123456789abcdef'),'F2Q2_EXACT_DIGEST')
    return value


def security():
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    status={k:v.strip() for k,v in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    root=Path('/sys/fs/cgroup');keys=('cpu.max','memory.max','memory.swap.max','pids.max')
    values=lambda path,names:{key:(path/key).read_text().strip() for key in names}
    limits={'cpu.max':'100000 100000','memory.max':str(2*c.GIB),'memory.swap.max':'0','pids.max':'128'}
    require(relative==UNIT and status.get('NoNewPrivs')=='1'
        and all(status.get(k)=='0000000000000000' for k in ('CapEff','CapPrm','CapBnd','CapAmb'))
        and interfaces=={'lo'} and values(root/relative.lstrip('/'),keys)==limits
        and values(root/PHASE.lstrip('/'),keys)==limits
        and values(root/Path(PHASE).parent.as_posix().lstrip('/'),('cpu.max','memory.max'))
            =={'cpu.max':'300000 100000','memory.max':str(8*c.GIB)},
        'F2Q2_ACTUAL_NATIVE_UNIT_SHARED_SECURITY')
    return dict(unit=NAME+'.service',phase_cgroup=PHASE,aggregate_cpus=1,
        aggregate_memory_bytes=2*c.GIB,network_interfaces=['lo'],all_capabilities_dropped=True,
        no_new_privileges=True,swap_bytes=0)


def native_argv(pin, value, *, now):
    registration(value,now=now)
    source=c.ROOT/'source'
    code='import sys;sys.path.insert(0,'+repr(str(source))+');from tools.okx_overnight.f_finish_f2q2_publish import inside;inside('+repr(pin)+')'
    return ['sudo','-n','systemd-run','--unit='+NAME,'--wait','--pipe','--collect',
        '--uid=1000','--gid=1000','--working-directory='+str(source),
        '--property=Slice='+probe.SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=RuntimeMaxSec='+str(max(1,int(c.DEADLINE-now-120))),
        '--property=TimeoutStopSec=10','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict',
        '--property=ReadWritePaths='+str(c.ROOT/'publication')+' '+str(c.ROOT/'shadow'),
        '--property=ReadOnlyPaths='+str(source)+' '+str(c.ROOT/'control')+' '+str(c.OLD),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=TMPDIR='+str(c.ROOT/'publication/_tmp'),
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]


def inside(pin):
    os.umask(0o077);started=time.time();work=c.ROOT/'publication';logical=0;last=-float('inf');latest={}
    require(os.getuid()==os.geteuid()==1000 and Path.cwd()==c.ROOT/'source', 'F2Q2_ACTUAL_OWNER_FROZEN_CWD')
    isolation=security()
    read=lambda path,pin,cap:pinned(path,pin,maximum=cap,guard=lambda:None,charge=lambda n:None)
    reg=registration(json.loads(read(work/'registration.json',pin,c.MIB)),now=started)
    c.authority((c.PACKET/'authority.json').read_bytes(),now=started)
    require(sha(c.ROOT/'source.zip')==reg['source_zip_sha256'], 'F2Q2_SOURCE_ZIP_SHA')
    for name,digest in reg['source_sha256'].items():
        require(sha(c.ROOT/'source'/name)==digest, 'F2Q2_EVERY_FROZEN_SOURCE_MEMBER')
    worker=json.loads(read(c.OLD/'control/worker-registration.json',reg['worker_registration_sha256'],c.MIB))
    worker=dict(worker,registration_sha256=reg['worker_registration_sha256'],result_sha256=c.RESULT,
        actual_terminal_sha256=reg['actual_terminal_sha256'])
    result=json.loads(read(c.OLD/'out/result.json',c.RESULT,8*c.MIB))
    actual=json.loads(read(c.ROOT/'control/actual-terminal.json',reg['actual_terminal_sha256'],c.MIB))
    release.settled_result(worker,result,actual,cid=c.CID,now=started)
    require(bool(os.statvfs(a.PHYSICAL/'storage').f_flag & os.ST_RDONLY)
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==worker['boot_id'],
        'F2Q2_READONLY_CANONICAL_AND_SAME_BOOT')
    phase=Path('/sys/fs/cgroup'+PHASE)
    from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause, EventJournal
    health=MonitorPause(a.RUNTIME/'state/monitoring/discord_monitor.json',persist=EventJournal(work/'monitor-events'))
    last_health=-float('inf')
    def hard(force=False):
        nonlocal last,latest
        require(time.time()<c.DEADLINE-120 and logical<c.PACKAGE['read_bytes'], 'F2Q2_PACKAGE_FAST_BOUND')
        if not force and time.monotonic()-last<2:return
        last=time.monotonic()
        ack=json.loads((c.ROOT/'control/guard.json').read_bytes())
        require(0<=time.time()-ack['epoch']<=120 and ack['publication_registration_sha256']==pin
            and ack['actual_source_writer_terminal'] is ack['actual_a1_terminal'] is ack['actual_f2_clean_terminal'] is True,
            'F2Q2_FRESH_CONTROLLER_ACTUAL_TERMINAL_ACK')
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==c.MANIFEST
            and sha(IDENTITY)==worker['identity_sha256']
            and sha('/etc/primus-hmd-volume/policy.json')==worker['policy_sha256'], 'F2Q2_MANIFEST_MOUNT_IDENTITY_POLICY')
        host_admission(bulk=c.ROOT,local=a.RUNTIME/'logs',headroom=False)
        cpu=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-reg['phase_cpu_start_seconds']
        reads=meter.process_io()['rchar']+logical
        allocation=meter.allocation_many([c.ROOT/'shadow',work])
        require(0<=cpu<1400 and reads<=c.PACKAGE['read_bytes']
            and allocation['output_bytes']<=c.PACKAGE['output_bytes']
            and allocation['temp_bytes']<=256*c.MIB,'F2Q2_ALL_PACKAGE_CHILD_CPU_READ_OUTPUT_TEMP')
        latest=dict(phase_cpu_seconds=cpu,read_bytes_charged=reads,allocation=allocation,updated_epoch=time.time())
        atomic_json(work/'progress.json',latest)
    def guard(force=False):
        nonlocal last_health
        hard(force)
        if force or time.monotonic()-last_health>=2:
            health.wait(hard_guard=lambda:hard(True));last_health=time.monotonic()
    def charge(kind,size):
        nonlocal logical
        require(kind in {'read_bytes','decode_bytes','output_bytes'} and type(size) is int and size>=0,'F2Q2_EXACT_IO_DEBIT')
        if kind!='output_bytes':logical+=size
        guard()
    def stop(*_):raise TimeoutError('F2Q2_FINITE_NATIVE_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(c.DEADLINE-time.time()-120)))
    try:
        guard(True)
        prepared=release.prepare_metadata(a.PHYSICAL/'storage',c.ROOT/'shadow',work/'work',worker,result,actual,
            cid=c.CID,guard=guard,charge=charge,now=time.time())
        tested=fixtures.reader_regression(a.PHYSICAL/'storage',c.ROOT/'source',work/'work',prepared,guard=guard,charge=charge)
        links=package.shadow_reader(c.ROOT/'shadow',prepared,guard=guard,charge=charge)
        witnessed=package.verify_and_acl(c.ROOT/'shadow',prepared,work/'post-acl.jsonl',guard=guard,charge=charge)
        guard(True)
        exclusive_json(work/'prepared.json',dict(prepared,status='F2Q2_NATIVE_PACKAGE_PASS_NOT_RELEASE',
            fixtures=tested,links=links,post_acl=witnessed,security=isolation,measured=latest,
            publication_registration_sha256=pin,source_zip_sha256=reg['source_zip_sha256'],
            predecessor_result_sha256=c.RESULT,authority_sha256=c.AUTHORITY))
    except BaseException as exc:
        exclusive_json(work/'failure.json',dict(status='F2Q2_NATIVE_FAILED_RETAINED_NOT_RELEASE',
            error_type=type(exc).__name__,reason=str(exc)[:300],measured=latest))
        raise
    finally:signal.alarm(0)
