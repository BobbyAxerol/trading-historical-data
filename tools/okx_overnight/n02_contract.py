"""Pure frozen A1 invocation/security contract; no Docker execution or IO.

The future controller must hold the NORMAL primus-build slot throughout the
worker lifecycle. A test exception is never permission to bypass that slot for
real A1. Registration, clean248 and actual tests remain separate prerequisites.
"""
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as a
from tools.run_okx_nonbook_t1_20261112 import OUTPUT,S1,IMAGE,IDENTITY,LEASES

BULK=a.RUNTIME/'state/okx_historical/phase_n_a1/20261113-N-v1'
NAME='primus-hmd-okx-n-20261113-n02-'


def bootstrap(digest,attempt):
    require(attempt in {'a1','a2'} and isinstance(digest,str) and len(digest)==64
        and all(c in '0123456789abcdef' for c in digest),'N02_EXACT_SOURCE_DIGEST_AND_ATTEMPT')
    code=("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        f"p=Path('/n/n02-{attempt}-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={digest!r};"
        "z=zipfile.ZipFile(p);names=z.namelist();"
        "assert len(names)==len(set(names));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/okx_overnight/n02_worker.py',run_name='__main__')")
    return ['-I','-B','-c',code]


def mounts():
    return ((a.RUN,'/n',False),(BULK,'/a1',False),(OUTPUT,'/t1',True),(S1,'/s1',True),
        (a.RUNTIME/'storage','/storage',True),(a.RUNTIME/'state/monitoring','/monitor',True),
        (a.RUNTIME/'logs','/local-check',True),(a.RUNTIME/'state/locks','/locks',False),
        (IDENTITY,'/identity.json',True),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        *[(path,f'/lease-{i}.lock',False) for i,path in enumerate(LEASES)])


def argv(digest,attempt):
    command=bootstrap(digest,attempt)
    result=['sudo','-n','docker','run','-d','--pull','never','--name',NAME+attempt,
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory','4g',
        '--memory-swap','4g','--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
        '-e','PRIMUS_N02_ATTEMPT='+attempt]
    for source,destination,readonly in mounts():
        result+=['--mount',f'type=bind,src={source},dst={destination}'+(',readonly' if readonly else '')]
    return result+['--entrypoint','python',IMAGE,*command]


def validate_slot(relative,fd_targets,limits):
    """Caller supplies actual /proc self observations, not an env-variable claim."""
    require(isinstance(relative,str) and relative.startswith('/primus.slice/primus-build.slice/primus-build-')
        and relative.count('/')==3 and '..' not in relative,'N02_NORMAL_BUILD_CGROUP_REQUIRED')
    require('/home/bobby/.cache/primus-build/slot.lock' in fd_targets,'N02_INHERITED_NORMAL_BUILD_SLOT_REQUIRED')
    require(limits=={'cpu.max':'300000 100000','memory.max':str(8*a.GIB)},'N02_UNCHANGED_SHARED_BUILD_ENVELOPE')
    return dict(normal_build_slot_observed=True,shared_cpus=3,shared_memory_bytes=8*a.GIB)


def terminal(document,registration,launch):
    """Actual inspect required; an A1 progress/result JSON alone cannot pass."""
    state,host,config=document['State'],document['HostConfig'],document['Config']
    require(document['Id']==launch['container_id'] and document['Image']==IMAGE
        and document['RestartCount']==0 and host['RestartPolicy']['Name']=='no'
        and host['NanoCpus']==2000000000 and host['Memory']==host['MemorySwap']==4*a.GIB
        and host['PidsLimit']==128 and host['ReadonlyRootfs'] is True
        and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
        and host['NetworkMode']=='none' and host['CgroupParent']=='primus-build.slice'
        and config['User']=='1000:1000' and config['Entrypoint']==['python']
        and config['Cmd']==bootstrap(registration['source_zip_sha256'],registration['attempt']),
        'N02_EXACT_OFFLINE_WORKER_CONFIGURATION')
    require(not any(state[k] for k in ('OOMKilled','Dead','Paused','Restarting'))
        and not state['Error'],'N02_UNCLEAN_WORKER_STOP')
    if state['Running']:
        require(state['Status']=='running','N02_RUNNING_WORKER_STATE')
        return dict(status='WAIT_ACTUAL_A1_CLEAN_EXIT',acceptance_pass=False,consumer_released=False)
    require(state['Status']=='exited' and state['ExitCode']==0,'N02_ACTUAL_CLEAN_EXIT_REQUIRED')
    from tools.okx_overnight.n01 import docker_epoch
    start=docker_epoch(state['StartedAt']);finish=docker_epoch(state['FinishedAt'])
    require(registration['phase_started_epoch']<=start<=finish<=registration['deadline_epoch']
        and finish-start<=10800,'N02_ACTUAL_WORKER_WITHIN_ONE_PHASE_CLOCK')
    return dict(status='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION',
        started_epoch=start,finished_epoch=finish,acceptance_pass=False,consumer_released=False)
