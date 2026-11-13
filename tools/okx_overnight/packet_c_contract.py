"""Pure, finite packet-C invocation. No execution, network or publication."""
from pathlib import Path
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import packet_c as c
from tools.run_okx_nonbook_t1_20261112 import IMAGE,OUTPUT,S1,IDENTITY,LEASES

NAME='primus-hmd-okx-c-20261113-'


def bootstrap(pin,stage):
    require(stage in ('tests','f0','a1','v04') and isinstance(pin,str) and len(pin)==64
        and all(x in '0123456789abcdef' for x in pin),'C_EXACT_STAGE_SOURCE')
    code=("import hashlib,os,sys,zipfile;from pathlib import Path;"
        "p=Path('/n/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.packet_c_worker import main;"
        f"main({stage!r})")
    return ['-I','-B','-c',code]


def mounts(stage):
    if stage=='tests':return ((c.RUN,'/n',True),(c.BULK/'fixtures','/fixture-tmp',False))
    return ((c.RUN,'/n',False),(c.BULK,'/a1',False),(c.V04,'/v04',False),
        (c.CAPTURE,'/capture',True),(c.VENUE,'/venue',True),(OUTPUT,'/t1',True),(S1,'/s1',True),
        (c.old.RUNTIME/'storage','/storage',True),(c.old.RUNTIME/'state/monitoring','/monitor',True),
        (c.old.RUNTIME/'logs','/local-check',True),(c.old.RUNTIME/'state/locks','/locks',False),
        (IDENTITY,'/identity.json',True),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        *[(p,f'/lease-{i}.lock',False) for i,p in enumerate(LEASES)])


def argv(pin,stage):
    caps=c.CAPS['A1' if stage=='tests' else stage.upper()]
    command=['sudo','-n','docker','run','-d','--pull','never','--name',NAME+stage,
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus',str(caps['cpus']),
        '--memory',str(caps['memory']),'--memory-swap',str(caps['memory']),'--pids-limit','128',
        '--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=2m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '-e','TMPDIR=/fixture-tmp' if stage=='tests' else 'TMPDIR=/tmp']
    for source,target,ro in mounts(stage):
        command+=['--mount',f'type=bind,src={source},dst={target}'+(',readonly' if ro else '')]
    return command+['--entrypoint','python',IMAGE,*bootstrap(pin,stage)]


def terminal(actual,reg,launch):
    stage=reg['stage'];caps=c.CAPS['A1' if stage=='tests' else stage.upper()]
    h,s,cfg=actual['HostConfig'],actual['State'],actual['Config']
    require(actual['Id']==launch['container_id'] and actual['Image']==IMAGE
        and actual['RestartCount']==0 and h['RestartPolicy']['Name']=='no'
        and h['NanoCpus']==caps['cpus']*10**9 and h['Memory']==h['MemorySwap']==caps['memory']
        and h['PidsLimit']==128 and h['ReadonlyRootfs'] is True and h['CapDrop']==['ALL']
        and h['SecurityOpt']==['no-new-privileges'] and h['NetworkMode']=='none'
        and h['CgroupParent']=='primus-build.slice' and cfg['User']=='1000:1000'
        and cfg['Entrypoint']==['python'] and cfg['Cmd']==bootstrap(reg['source_zip_sha256'],stage),
        'C_EXACT_ACTUAL_OFFLINE_WORKER')
    require({(m['Source'],m['Destination'],not m['RW']) for m in actual['Mounts'] if m['Type']=='bind'}
        =={(str(source),target,ro) for source,target,ro in mounts(stage)},'C_EXACT_ACTUAL_BINDINGS')
    require(not any(s[k] for k in ('OOMKilled','Dead','Paused','Restarting','Error')),'C_ACTUAL_UNCLEAN_STOP')
    if s['Running']:
        require(s['Status']=='running','C_ACTUAL_RUNNING_STATE')
        return dict(status='C_WAIT_SAME_ACTUAL_HANDLE',acceptance_pass=False)
    require(s['Status']=='exited' and s['ExitCode']==0,'C_ACTUAL_EXIT_ZERO_REQUIRED')
    from tools.okx_overnight.n01 import docker_epoch
    start,finish=map(docker_epoch,(s['StartedAt'],s['FinishedAt']))
    require(reg['phase_started_epoch']<=start<=finish<=reg['deadline_epoch']
        and finish-start<=caps['wall'],'C_ACTUAL_ONE_CLOCK')
    return dict(status='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION'
        if stage=='a1' else 'C_ACTUAL_CLEAN_EXIT_REQUIRES_REPORT',
        started_epoch=start,finished_epoch=finish,actual_exit_code=0,oom=False,restarts=0,
        container_id=actual['Id'],acceptance_pass=False)
