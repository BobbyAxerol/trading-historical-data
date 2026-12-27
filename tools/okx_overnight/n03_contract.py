"""Pure N03 invocation/cgroup/probe contract; never executes these commands.

ONE project child slice bounds Docker AND the real native Linux-user probe
units together to1CPU/2GiB within the unchanged3CPU/8GiB shared build slice.
The future controller must hold the ordinary slot throughout, gate actual A1,
verify phase/host pins, and meter every attempt. No persistent unit is added.
"""
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as a
from tools.okx_overnight.n03_probe import command as probe_command
from tools.okx_overnight.n03_probe import execution_settings,P1_NAME
from tools.run_okx_nonbook_t1_20261112 import IMAGE,IDENTITY,LEASES

SLICE='primus-build-n03.slice'
CGROUP='/primus.slice/primus-build.slice/'+SLICE
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')
BULK=a.RUNTIME/'state/okx_historical/phase_n_release/20261113-N-v1'
WHEELHOUSE=a.RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'
NAME='primus-hmd-okx-n-20261113-n03-'


def slice_commands(*,execution_profile='N03'):
    """Runtime-only owned child; NEVER change the shared parent or other units."""
    selected=Path(execution_settings(execution_profile)['cgroup']).name
    return [['sudo','-n','systemctl','set-property','--runtime',selected,'CPUQuota=100%',
        'MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],
        ['sudo','-n','systemctl','start',selected]]


def validate_slice(relative,own,parent,*,execution_profile='N03'):
    selected=execution_settings(execution_profile)['cgroup']
    require(relative==selected and own=={'cpu.max':'100000 100000','memory.max':str(2*a.GIB),
        'memory.swap.max':'0','pids.max':'128'} and parent=={'cpu.max':'300000 100000','memory.max':str(8*a.GIB)},
        'N03_ONE_CPU_TWO_GIB_AGGREGATE_WITH_UNCHANGED_PARENT')
    return dict(shared_phase_slice=selected,aggregate_phase_cpu_limit=1,aggregate_phase_memory_bytes=2*a.GIB)


def bootstrap(digest,attempt):
    require(attempt in {'a1','a2'} and isinstance(digest,str) and len(digest)==64
        and all(c in '0123456789abcdef' for c in digest),'N03_EXACT_FROZEN_SOURCE_AND_ATTEMPT')
    code=("import hashlib,os,sys,zipfile,runpy;from pathlib import Path;"
        f"p=Path({str(a.RUN/f'n03-{attempt}-source.zip')!r});"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={digest!r};"
        "z=zipfile.ZipFile(p);names=z.namelist();assert len(names)==len(set(names));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/okx_overnight/n03_worker.py',run_name='__main__')")
    return ['-I','-B','-c',code]


def mounts():
    # The one physical common root avoids EXDEV between separate bind mounts.
    # Only storage and state/okx_historical are real migrated host aliases;
    # monitor/locks/log floors/backend/identity remain explicit extra binds.
    return ((PHYSICAL,str(a.RUNTIME),False),(a.RUNTIME/'state/monitoring','/monitor',True),
        (a.RUNTIME/'state/locks','/locks',False),(a.RUNTIME/'logs','/local-check',True),
        (WHEELHOUSE,'/wheelhouse',True),(IDENTITY,'/identity.json',True),
        (Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        (Path('/sys/fs/cgroup'+CGROUP),'/phase-cgroup',True),
        *[(path,f'/lease-{i}.lock',False) for i,path in enumerate(LEASES)])


def argv(digest,attempt):
    result=['sudo','-n','docker','run','-d','--pull','never','--name',NAME+attempt,
        '--restart','no','--read-only','--network','none','--cgroup-parent',SLICE,
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1','--memory','2g',
        '--memory-swap','2g','--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '-e','PRIMUS_N03_ATTEMPT='+attempt]
    for source,destination,readonly in mounts():
        result+=['--mount',f'type=bind,src={source},dst={destination}'+(',readonly' if readonly else '')]
    return result+['--entrypoint','python',IMAGE,*bootstrap(digest,attempt)]


def native_probe_argv(params,source_bytes,*,source_sha256,attempt,gid,groups,wall_seconds,execution_profile='N03'):
    selected=execution_settings(execution_profile)
    require(attempt in ({'a1','a2'} if execution_profile=='N03' else {'p1'})
        and type(gid) is int and gid>0 and type(groups) is list
        and groups==sorted(set(groups)) and gid in groups and all(type(v) is int and v>0 for v in groups)
        and type(wall_seconds) is int and 1<=wall_seconds<=120,'N03_FROZEN_REAL_HOST_GROUPS_AND_PROBE_LIMIT')
    require(params['username']!='thanhvuong' or 996 in groups,'N03_EXISTING_HOST_READER_GROUP_REQUIRED')
    native=probe_command(params,source_bytes,source_sha256=source_sha256,execution_profile=execution_profile)[5:]
    name=(NAME+attempt+'-' if execution_profile=='N03' else selected.get('unit_name',P1_NAME))+params['mode']+'-'+params['username']
    pool='/home/'+params['username']+'/pool_alpha'
    return ['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect',
        '--uid='+str(params['uid']),'--gid='+str(gid),'--working-directory='+pool,
        '--property=Slice='+Path(selected['cgroup']).name,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(wall_seconds),
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes',
        '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
        '--property=ProtectSystem=strict','--property=ReadOnlyPaths='+pool,
        # This exception is namespace-only, NOT a host grant: genuine Linux
        # EACCES must be tested, not EROFS manufactured by a probe RO mount.
        '--property=ReadWritePaths='+str(a.RUNTIME/'storage'),
        '--property=SupplementaryGroups='+' '.join(map(str,groups)),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=OMP_NUM_THREADS=1',*native]


def terminal(document,registration,launch):
    state,host,config=document['State'],document['HostConfig'],document['Config']
    require(document['Id']==launch['container_id'] and document['Image']==IMAGE and document['RestartCount']==0
        and host['RestartPolicy']['Name']=='no' and host['NanoCpus']==1000000000
        and host['Memory']==host['MemorySwap']==2*a.GIB and host['PidsLimit']==128
        and host['ReadonlyRootfs'] is True and host['NetworkMode']=='none'
        and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
        and host['CgroupParent']==SLICE and config['User']=='1000:1000'
        and config['Entrypoint']==['python']
        and config['Cmd']==bootstrap(registration['source_zip_sha256'],registration['attempt']),
        'N03_EXACT_FROZEN_OFFLINE_WORKER_CONFIGURATION')
    expected={(str(source),destination,not readonly) for source,destination,readonly in mounts()}
    require({(m['Source'],m['Destination'],m['RW']) for m in document['Mounts'] if m['Type']=='bind'}==expected
        and all(m['Type']=='bind' or m['Type']=='tmpfs' and m['Destination']=='/tmp' for m in document['Mounts']),
        'N03_EXACT_APPROVED_PROJECT_BINDS_NO_SOCKET_OR_HOME')
    require(not any(state[k] for k in ('OOMKilled','Dead','Paused','Restarting')) and not state['Error'],
        'N03_NO_UNCLEAN_OR_OOM_TERMINAL')
    if state['Running']:return dict(status='WAIT_ACTUAL_N03_TERMINAL_NOT_PUBLICATION_PROOF',complete=False)
    require(state['Status']=='exited' and state['ExitCode']==0,'N03_ACTUAL_CLEAN_EXIT_REQUIRED')
    from tools.okx_overnight.n01 import docker_epoch
    started=docker_epoch(state['StartedAt']);finished=docker_epoch(state['FinishedAt'])
    require(registration['phase_started_epoch']<=started<=finished<=registration['deadline_epoch'],
        'N03_ACTUAL_EXIT_WITHIN_SAME_PHASE_CLOCK')
    return dict(status='N03_CLEAN_EXIT_REQUIRES_PUBLICATION_AND_BOTH_USER_RECEIPTS',
        started_epoch=started,finished_epoch=finished,complete=False)
