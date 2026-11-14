"""Finite P1 publication contract. No activation, launch or CAS on import."""
import math
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as old
from tools.okx_overnight import dr1_release_handoff as handoff
from tools.okx_overnight import n03_probe as probe
from tools.run_okx_nonbook_t1_20261112 import IDENTITY

GIB,MIB=1024**3,1024**2
PACKET='H10-DR1-P1-20261114'
RUN=old.RUNTIME/'state/okx_historical/phase_h10_dr1_release/20261114-P1-v1'
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')
SLICE=Path(probe.P1_CGROUP).name
NAME=probe.P1_NAME
PROFILE='DR1-P1'
CAPS=dict(wall_seconds=5400,cpu_seconds=3600,read_bytes=192*GIB,
    temp_bytes=2*GIB,output_bytes=512*MIB,package_starts=1,native_user_starts=4,
    child_cpus=1,child_memory_bytes=2*GIB,controller_cpus=.25,controller_memory_bytes=256*MIB)
PREP_CPU,CONTROLLER_CPU=120,360
PREP_READ,CONTROLLER_READ=64*MIB,4*GIB
WORKER_READ,NATIVE_READ=64*GIB,5*GIB
PREP_OUTPUT=8*MIB
LIMITS={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
SOURCE_PACKET=old.REPO/'configs/okx_dr1_p1_source_20261114.json'


def source_packet(value,*,bundle_sha256,members,readers,manifest_sha256):
    """A separate code-only JSON pin avoids a self-referential ZIP checksum."""
    require(value==dict(schema='hmd-okx-dr1-p1-source-registration-v1',packet=PACKET,
        source_zip_sha256=bundle_sha256,source_members=members,reader_modules=readers,
        read_manifest_sha256=manifest_sha256,caps=CAPS)
        and handoff._pin(bundle_sha256) and handoff._pin(manifest_sha256)
        and type(members) is int and 0<members<=1024
        and type(readers) is int and readers==25,'P1_EXACT_REGISTERED_CODE_CAPS_AND_MANIFEST')
    return value


def physical(logical):
    """Explicit pinned-volume path, NOT resolve() of a logical bind mount."""
    logical=Path(logical)
    require(logical.is_absolute() and '..' not in logical.parts and logical.is_relative_to(old.RUNTIME),
        'P1_ONLY_EXACT_HMD_LOGICAL_ROOT_MAPPING')
    return PHYSICAL/logical.relative_to(old.RUNTIME)


def activate(ready,actuals,*,now,manifest_sha256):
    """Pure proposal after genuine DR1 success and BOTH actual terminal IDs.

    Caller must persist this once before queue/start, never recompute it to
    renew a clock. No publisher is allowed to infer data acceptance for V06.
    """
    holders=handoff.manifest_pin_holders(actuals)
    require(not holders['running_container_ids'],'P1_BOTH_PIN_HOLDERS_MUST_BE_TERMINAL')
    require(ready['status']=='DR1_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'
        and ready['consumer_released'] is False and ready['manifest_changed'] is False
        and ready['source_rows']==145113167 and ready['prior_budgets_reset'] is False
        and set(ready['receipt_sha256'])==set(handoff.REQUIRED),'P1_FULL_DR1_HANDOFF_REQUIRED')
    require(type(now) in (int,float) and math.isfinite(now) and now>0
        and now+900<probe.P1_DEADLINE and handoff._pin(manifest_sha256),'P1_FINITE_NEW_CLOCK_AND_READ_PIN')
    return dict(packet=PACKET,status='AUTO_APPROVED_ORDERED_GOAL_ONE_FINITE_STAGE',
        activated_epoch=now,deadline_epoch=min(now+CAPS['wall_seconds'],probe.P1_DEADLINE),caps=dict(CAPS),
        manifest_sha256=manifest_sha256,predecessor_receipt_sha256=dict(ready['receipt_sha256']),
        predecessor_packet=handoff.dr1.PACKET,old_read_terminal_tail='UNKNOWN_NOT_REFUNDED',
        prior_budgets_reset=False,consumer_released=False,network_requests=0,raw_deleted=0)


def validate_activation(value,*,now):
    require(value['packet']==PACKET and value['caps']==CAPS
        and type(value['activated_epoch']) in (int,float) and math.isfinite(value['activated_epoch'])
        and value['activated_epoch']>0 and type(now) in (int,float) and math.isfinite(now)
        and value['deadline_epoch']==min(value['activated_epoch']+CAPS['wall_seconds'],probe.P1_DEADLINE)
        and value['activated_epoch']<=now<value['deadline_epoch']-60
        and value['old_read_terminal_tail']=='UNKNOWN_NOT_REFUNDED'
        and value['predecessor_packet']==handoff.dr1.PACKET
        and set(value['predecessor_receipt_sha256'])==set(handoff.REQUIRED)
        and all(handoff._pin(pin) for pin in value['predecessor_receipt_sha256'].values())
        and handoff._pin(value['manifest_sha256'])
        and value['prior_budgets_reset'] is value['consumer_released'] is False,
        'P1_IMMUTABLE_CLOCK_CAPS_AND_NO_OLD_COST_RESET')


def child_resources(reg,*,now,phase_cpu,rchar,logical,output,temp):
    """P1 child/read reservations; source proof is not borrowed DR1 quota."""
    phase=reg['activation'];validate_activation(phase,now=now)
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0
        for v in (phase_cpu,rchar,logical,output,temp,reg['phase_cpu_start_seconds']))
        and phase_cpu>=reg['phase_cpu_start_seconds'],'P1_MONOTONIC_FINITE_CHILD_COSTS')
    cpu=PREP_CPU+CONTROLLER_CPU+phase_cpu-reg['phase_cpu_start_seconds']
    # Conservative double charge where explicit logical reads overlap own
    # syscalls, and nonrefundable child reservations for exited processes.
    reads=rchar+logical
    require(cpu<CAPS['cpu_seconds']-60 and reads<=WORKER_READ
        and output+PREP_OUTPUT<CAPS['output_bytes']-8*MIB
        and temp<=CAPS['temp_bytes'],'P1_CHILD_CPU_READ_TEMP_OUTPUT_CAP')
    return dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,output_bytes=output+PREP_OUTPUT,
        temp_bytes=temp,consumer_released=False)


def controller_resources(reg,*,now,phase_cpu,controller_cpu,rchar,logical,output,temp):
    phase=reg['activation'];validate_activation(phase,now=now)
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0
        for v in (phase_cpu,controller_cpu,rchar,logical,output,temp,reg['phase_cpu_start_seconds']))
        and phase_cpu>=reg['phase_cpu_start_seconds'],'P1_FINITE_CONTROLLER_COSTS')
    require(controller_cpu<CONTROLLER_CPU and rchar<CONTROLLER_READ+2*24*GIB,
        'P1_CONTROLLER_BOUNDED_SUPERVISION_AND_POST_ACL_READS')
    cpu=PREP_CPU+max(CONTROLLER_CPU,controller_cpu)+phase_cpu-reg['phase_cpu_start_seconds']
    reads=PREP_READ+WORKER_READ+4*NATIVE_READ+logical+rchar
    require(cpu<CAPS['cpu_seconds']-60 and reads<=CAPS['read_bytes']
        and output+PREP_OUTPUT<CAPS['output_bytes']-8*MIB
        and temp<=CAPS['temp_bytes'],'P1_PHASE_CPU_READ_TEMP_OUTPUT_CAP')
    return dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,
        read_basis='NONREFUNDABLE_WORKER_AND_FOUR_NATIVE_RESERVATIONS_PLUS_HOST_LOGICAL_AND_RCHAR',
        output_bytes=output+PREP_OUTPUT,temp_bytes=temp,consumer_released=False)


def package_argv(reg,source):
    """ONE offline native package child; no provider/network/image/pip.

    The common private OKX-state mount is RW to allow SAME-mount hardlinks,
    not separate bind mounts/EXDEV copies. Canonical stays read-only. Only
    frozen reviewed code writes the exact new P1 namespace. This does not
    grant host permissions or expose operator state to consumers.
    """
    require(Path(source).is_absolute() and Path(source).name=='source','P1_EXACT_FROZEN_SOURCE_DIRECTORY')
    phase=reg['activation'];validate_activation(phase,now=reg['registered_epoch'])
    run=Path(reg['physical_run']);state=physical(RUN.parents[1])
    require(run==physical(RUN) and Path(source)==run/'source','P1_EXACT_REGISTERED_RUN_SOURCE')
    code=("import sys;sys.path.insert(0,"+repr(str(source))+");"
        "from tools.okx_overnight.dr1_release_worker import inside;inside()")
    seconds=max(1,min(3600,int(phase['deadline_epoch']-reg['registered_epoch']-120)))
    return ['sudo','-n','systemd-run','--unit='+NAME+'package','--wait','--pipe','--collect',
        '--uid=1000','--gid=1000','--working-directory='+str(source),
        '--property=Slice='+SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(seconds),
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes',
        '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
        '--property=ProtectSystem=strict','--property=ReadWritePaths='+str(state),
        '--property=ReadOnlyPaths='+str(source)+' '+str(run/'registration.json')+' '+str(run/'predecessor')
            +' '+str(run/'source-packet.json'),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1','--setenv=OMP_NUM_THREADS=1',
        '--setenv=TMPDIR='+str(run/'out/_tmp'),
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
