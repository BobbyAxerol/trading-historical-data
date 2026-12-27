"""Frozen F4 container descriptors/evidence checks, NOT a launcher or timer.

Reuse the established kernel/inspect validator. The owner controller must
collect exact-ID observations and admit the finite/shared-ledger work itself.
Generated documents and rendered argv never attest actual commissioning.
No dependency on either entry point of the withdrawn native N204 runner.
"""
from datetime import datetime
from pathlib import PurePosixPath
import re

from collectors.okx.commissioning_readiness import (
    ExecutionProfile,GIB,PINNED_IMAGE,execution_evidence,require)

PHYSICAL='/mnt/primus_market_data_01/primus/historical-market-data'
CONTROL=PHYSICAL+'/state/okx_historical/phase_f_finish/20261115-F-v1'
MODES=('fixtures','canary','scheduled')


def profile(mode):
    require(mode in MODES,'F4_EXACT_QUALIFICATION_MODE')
    return ExecutionProfile(1,2*GIB,'none' if mode=='fixtures' else 'bridge')


def mount_map(source):
    """The ONE private RW mount contains both finite and shared-day ledgers.

    This is the whole approved F private control root, NOT a claim that only
    the worker's child directory is writable. Canonical and source stay RO.
    Host admission must independently verify physical device/ACL/identities.
    Never alias the live SQLite ledger through a hardlink or copy/reset it.
    """
    require(type(source) is str,'F4_PHYSICAL_FROZEN_SOURCE_PATH')
    path=PurePosixPath(source)
    require(str(path)==source and '..' not in path.parts
        and source.startswith(CONTROL+'/f4-') and source.endswith('/source.zip')
        and ',' not in source and '\n' not in source,'F4_PHYSICAL_FROZEN_SOURCE_PATH')
    return {'/source.zip':(source,False),'/canonical':(PHYSICAL+'/storage',False),
        '/output':(CONTROL,True)}


def create_argv(*,mode,name,source,command):
    """Render docker CREATE only; never start/pull/build/install anything.

    Freeze exact command/source/config before admission. Keep the container
    after exit so the controller can authenticate terminal/OOM/restart facts.
    Source/manifest/monitor/spacing/accounting/watchdogs are additional gates.
    """
    p=profile(mode)
    require(type(name) is str and re.fullmatch('primus-hmd-okx-f4-[a-z0-9-]{1,48}',name)
        and type(command) is list and 1<=len(command)<=16
        and all(type(v) is str and '\x00' not in v and 0<len(v)<=65536 for v in command)
        and sum(map(len,command))<=120000,'F4_EXACT_BOUNDED_FROZEN_COMMAND')
    mounts=mount_map(source)
    argv=['sudo','-n','docker','create','--pull','never','--name',name,
        '--user','1000:1000','--cpus','1','--memory',str(p.memory_bytes),
        '--memory-swap',str(p.memory_bytes),'--pids-limit','128','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--restart','no',
        '--network',p.network,'--ipc','private','--cgroup-parent','primus-build.slice',
        '--tmpfs','/tmp:rw,noexec,nosuid,size=128m',
        '--env','PYTHONDONTWRITEBYTECODE=1','--env','PYTHONUNBUFFERED=1',
        '--env','OMP_NUM_THREADS=1','--env','OPENBLAS_NUM_THREADS=1',
        '--env','MALLOC_ARENA_MAX=2','--entrypoint','python']
    for target,(origin,writable) in mounts.items():
        argv+=['--mount','type=bind,src='+origin+',dst='+target+('' if writable else ',readonly')]
    return argv+[PINNED_IMAGE,*command]


def check_execution(document,kernel,*,mode,container_id,command,source_zip_sha256,
                    source,host_namespaces,terminal=False):
    """Content validation only; actual collection/ledger/data gates remain.

    A running container's default ExitCode0 is never a clean terminal. Both
    observations must come from the actual admitted container, not a mock.
    """
    require(type(terminal) is bool,'F4_EXPLICIT_TERMINAL_CHECK')
    checked=execution_evidence(document,kernel,container_id=container_id,
        command=command,source_zip_sha256=source_zip_sha256,
        host_namespaces=host_namespaces,expected_mounts=mount_map(source),profile=profile(mode))
    if terminal:
        state=document.get('State',{})
        require(state.get('Status')=='exited' and state.get('Running') is False
            and type(state.get('ExitCode')) is int and state['ExitCode']==0
            and type(state.get('Pid')) is int and state['Pid']==0
            and all(state.get(k) is False for k in ('OOMKilled','Dead','Restarting','Paused'))
            and state.get('Error')==''
            and isinstance(state.get('FinishedAt'),str)
            and bool(re.fullmatch(r'20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z',state['FinishedAt'])),
            'F4_ACTUAL_CLEAN_EXIT_NOT_RUNNING_DEFAULT_EXITCODE')
        try:datetime.fromisoformat(state['FinishedAt'][:-1]+'+00:00')
        except ValueError:require(False,'F4_REAL_TERMINAL_CALENDAR_TIMESTAMP')
    return dict(checked,mode=mode,terminal_content_checked=terminal,
        shared_daily_ledger_checked=False,actual_scheduled_cycle_attested=False,
        source_data_accepted=False,timer_enabled=False,consumer_released=False)
