"""F2-R explicit new runtime context; original frozen module unchanged."""
"""Exact F2 qualification container factory, not admission or a launcher.

Normal-slot controller, finite ledger reservation, stopped-writer/A1 and
manifest-predecessor authentication remain mandatory before calling Docker.
Command rendering and generated profile tests are never live kernel evidence.
"""
from pathlib import Path
import re

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_f2_qualification as q
from tools.okx_overnight import f_finish_f2m_budget as recovery
from tools.run_okx_nonbook_t1_20261112 import IMAGE,IDENTITY,LEASES

RECOVERY=a.RUN.parent/'20261116-F2-M-v1'
RUN=RECOVERY/'worker-1'
NAME='primus-hmd-okx-f2m-stage-20261116-1'
INPUT=a.PHYSICAL/'state/okx_historical/phase_venue_compat/20261114-v06-v1'
PRIOR=a.PHYSICAL/'state/okx_historical/phase_venue_acceptance/20261115-source-r2/out'


def recovery_envelope(reg,*,authority_raw=None):
    """Original policy is inherited evidence, NOT original-ledger admission."""
    raw=a.read(RECOVERY/'authority.json') if authority_raw is None else authority_raw
    require(reg.get('f2m_authority_sha256')==__import__('hashlib').sha256(raw).hexdigest()
        and reg.get('f2m_first_prep_epoch')==recovery.FIRST
        and reg.get('f2m_deadline_epoch')==recovery.DEADLINE
        and reg.get('f2m_controller_cpu_reserve')==2500
        and reg.get('starts_consumed')==3
        and reg.get('worker_deadline_epoch')<=reg.get('publication_deadline_epoch')<=recovery.DEADLINE
        and reg.get('f2m_original_failure_reclassified') is False,
        'F2R_EXPLICIT_NEW_AUTHORITY_NOT_OLD_LEDGER_ADMISSION')
    return reg


def bindings():
    return [(RUN/'out','/out',False),(RUN/'control','/control',True),
        (RUN/'source.zip','/source.zip',True),(INPUT,'/input',True),(PRIOR,'/prior',True),
        (a.PHYSICAL/'storage','/storage',True),(a.RUNTIME/'state/monitoring','/monitor',True),
        (a.RUNTIME/'logs','/local-check',True),(IDENTITY,'/identity.json',True),
        (Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        (a.RUNTIME/'state/locks/maintenance__single_heavy.lock','/heavy.lock',False),
        *[(path,f'/lease-{i}.lock',False) for i,path in enumerate(LEASES)]]


def bootstrap(source_pin,registration_pin):
    require(all(isinstance(n,str) and re.fullmatch('[a-f0-9]{64}',n)
        for n in (source_pin,registration_pin)),'F2_RUNTIME_EXACT_BOOTSTRAP_PINS')
    code=("import hashlib,os,sys,zipfile;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={source_pin!r};"
        "z=zipfile.ZipFile(p);names=z.namelist();assert names and len(names)==len(set(names));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f2m_stage import inside;"
        f"inside({registration_pin!r})")
    return ['-I','-B','-c',code]


def argv(source_pin,registration_pin):
    command=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2',
        '--memory',str(4*q.GIB),'--memory-swap',str(4*q.GIB),'--pids-limit','128',
        '--user','1000:1000','--tmpfs','/tmp:rw,nosuid,noexec,size=32m',
        '--log-driver','json-file','--log-opt','max-size=2m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '-e','TMPDIR=/out/_scratch/fixtures']
    for path,target,readonly in bindings():
        command+=['--mount',f'type=bind,src={path},dst={target}'+(',readonly' if readonly else '')]
    return command+['--entrypoint','python',IMAGE,*bootstrap(source_pin,registration_pin)]


def actual_profile(actual,reg,cid):
    """Compare exact inspected ID/config/mounts, not desired argv alone."""
    recovery_envelope(reg)
    host,state=actual['HostConfig'],actual['State']
    require(isinstance(cid,str) and re.fullmatch('[a-f0-9]{64}',cid)
        and actual['Id']==cid and actual['Name']=='/'+NAME and actual['Image']==IMAGE
        and type(actual['RestartCount']) is int and actual['RestartCount']==0
        and host['NanoCpus']==2*10**9 and host['Memory']==host['MemorySwap']==4*q.GIB
        and host['PidsLimit']==128 and host['ReadonlyRootfs'] is True
        and host['NetworkMode']=='none' and host['CgroupParent']=='primus-build.slice'
        and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
        and host['RestartPolicy']['Name']=='no' and actual['Config']['User']=='1000:1000'
        and actual['Config']['Entrypoint']==['python']
        and actual['Config']['Cmd']==bootstrap(reg['source_zip_sha256'],reg['registration_sha256'])
        and {'PYTHONDONTWRITEBYTECODE=1','OMP_NUM_THREADS=1','OPENBLAS_NUM_THREADS=1',
            'TMPDIR=/out/_scratch/fixtures'}<=set(actual['Config']['Env'])
        and not host.get('Privileged',False) and not host.get('Binds') and not host.get('Devices')
        and not host.get('CapAdd') and not host.get('DeviceRequests') and host.get('PidMode','')==''
        and host['LogConfig']==dict(Type='json-file',Config={'max-size':'2m','max-file':'2'})
        and host['Tmpfs']=={'/tmp':'rw,nosuid,noexec,size=32m'}
        and {(m['Source'],m['Destination'],not m['RW']) for m in actual['Mounts'] if m['Type']=='bind'}
            =={(str(path),target,readonly) for path,target,readonly in bindings()}
        and all(type(state[k]) is bool for k in ('Running','OOMKilled','Dead','Paused','Restarting'))
        and type(state['ExitCode']) is type(state['Pid']) is int
        and ((state['Running'] and state['Status']=='running' and state['Pid']>0)
            or (not state['Running'] and state['Status']=='exited' and state['Pid']==0))
        and all(not state[k] for k in ('OOMKilled','Dead','Paused','Restarting'))
        and not state.get('Error'),'F2_RUNTIME_EXACT_ACTUAL_PROFILE')
    return state
