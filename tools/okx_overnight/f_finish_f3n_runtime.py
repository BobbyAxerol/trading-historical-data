"""Exact F3 offline CREATE descriptor and inspect/kernel content checks.

Never launches a container or grants admission. ONE native worker contains
builder plus fresh reader child; original caps/phase clock remain shared.
Advisory Linux lock files are mounted RO, leaving only the private output RW.
"""
from datetime import datetime
from pathlib import Path

from collectors.okx.commissioning_readiness import ExecutionProfile,execution_evidence,PINNED_IMAGE
from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as budget
from tools.run_okx_nonbook_t1_20261112 import IDENTITY,LEASES

GIB=1024**3
RUN=a.RUN.parent/'20261117-N3-v1/f3n-stage-1'
NAME='primus-hmd-okx-f3n-native-20261117-1'
PROFILE=ExecutionProfile(1,2*GIB,'none')
WHEELHOUSE=a.RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'


def bindings():
    return {'/source.zip':(str(RUN/'source.zip'),False),
        '/reader-input.zip':(str(RUN/'reader-input.zip'),False),
        '/canonical':(str(a.PHYSICAL/'storage'),False),'/output':(str(RUN/'out'),True),
        '/control':(str(RUN/'control'),False),'/wheelhouse':(str(WHEELHOUSE),False),
        '/monitor':(str(a.RUNTIME/'state/monitoring'),False),'/local-check':(str(a.RUNTIME/'logs'),False),
        '/identity.json':(str(IDENTITY),False),'/policy.json':('/etc/primus-hmd-volume/policy.json',False),
        '/heavy.lock':(str(a.RUNTIME/'state/locks/maintenance__single_heavy.lock'),False),
        **{f'/lease-{i}.lock':(str(path),False) for i,path in enumerate(LEASES)}}


def bootstrap(source_pin,registration_pin):
    budget.digest(source_pin);budget.digest(registration_pin)
    code=('import hashlib,os,sys,zipfile;from pathlib import Path;'
        f'p=Path("/source.zip");assert hashlib.sha256(p.read_bytes()).hexdigest()=={source_pin!r};'
        'z=zipfile.ZipFile(p);names=z.namelist();assert names and len(names)==len(set(names));'
        'assert all(str(Path(n))==n and not Path(n).is_absolute() and ".." not in Path(n).parts '
        'and "\\\\" not in n for n in names);'
        'assert sum(i.file_size for i in z.infolist())<=4194304;'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f_finish_f3n_codecs import install;install();'
        'from tools.okx_overnight.f_finish_f3n_worker import inside_safe;'
        f'inside_safe({registration_pin!r})')
    return ['-I','-B','-c',code]


def create_argv(source_pin,registration_pin):
    argv=['sudo','-n','docker','create','--pull','never','--name',NAME,
        '--user','1000:1000','--cpus','1','--memory',str(2*GIB),'--memory-swap',str(2*GIB),
        '--pids-limit','128','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
        '--restart','no','--network','none','--ipc','private','--cgroup-parent','primus-build.slice',
        '--tmpfs','/tmp:rw,nosuid,noexec,size=32m','--log-driver','json-file',
        '--log-opt','max-size=2m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','PYTHONUNBUFFERED=1',
        '-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1','-e','MALLOC_ARENA_MAX=2',
        '-e','TMPDIR=/output/_tmp/fixtures']
    for target,(path,writable) in bindings().items():
        argv+=['--mount',f'type=bind,src={path},dst={target}'+('' if writable else ',readonly')]
    return argv+['--entrypoint','python',PINNED_IMAGE,*bootstrap(source_pin,registration_pin)]


def check_execution(actual,kernel,reg,*,container_id,registration_pin,terminal=False):
    budget.digest(container_id);budget.digest(registration_pin)
    require(type(terminal) is bool and actual.get('Name')=='/'+NAME,'F3_EXACT_NAMED_ACTUAL_CONTAINER')
    command=bootstrap(reg['source_zip_sha256'],registration_pin)
    checked=execution_evidence(actual,kernel,container_id=container_id,command=command,
        source_zip_sha256=reg['source_zip_sha256'],host_namespaces=reg['host_namespaces'],
        expected_mounts=bindings(),profile=PROFILE)
    host=actual['HostConfig'];config=actual['Config']
    require(host.get('Tmpfs')=={'/tmp':'rw,nosuid,noexec,size=32m'}
        and host.get('LogConfig')=={'Type':'json-file','Config':{'max-size':'2m','max-file':'2'}}
        and config.get('Entrypoint')==['python'] and {'PYTHONDONTWRITEBYTECODE=1','PYTHONUNBUFFERED=1',
            'OMP_NUM_THREADS=1','OPENBLAS_NUM_THREADS=1','MALLOC_ARENA_MAX=2',
            'TMPDIR=/output/_tmp/fixtures'}<=set(config.get('Env',[])),
        'F3_EXACT_FINITE_TMP_LOG_THREADS_AND_BOOTSTRAP_ENV')
    if terminal:
        state=actual.get('State',{})
        require(state.get('Status')=='exited' and state.get('Running') is False
            and type(state.get('Pid')) is type(state.get('ExitCode')) is int
            and state['Pid']==state['ExitCode']==0 and state.get('Error')==''
            and all(state.get(k) is False for k in ('OOMKilled','Dead','Restarting','Paused')),
            'F3_ACTUAL_CLEAN_TERMINAL_NOT_RUNNING_DEFAULT_EXITCODE')
        try:stamp=datetime.fromisoformat(state['FinishedAt'].replace('Z','+00:00'))
        except (KeyError,TypeError,ValueError):require(False,'F3_ACTUAL_TERMINAL_FINISH_TIMESTAMP')
        require(stamp.tzinfo is not None,'F3_ACTUAL_TERMINAL_TIMEZONE')
    return dict(checked,terminal_content_checked=terminal,actual_host_settled=False,
        consumer_released=False,actual_two_user_gate=False)
