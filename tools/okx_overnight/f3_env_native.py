"""Frozen own-user HMD-only environment inspection/install, never admission.

Executed by a separate host controller ONLY after genuine F3 publication.
No import of a checkout reader, network, broad sync or other user's paths.
Prepared source only: no host admission/controller or activation is supplied
by this module. Actual environment qualification has NOT run.
"""
import base64
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import pwd
import re
import resource
import signal
import subprocess
import sys
import sysconfig
import time
import types
import zipfile

MIB,GIB=1024**2,1024**3
LIMITS={'inspect':dict(cpu=40,read=256*MIB,wall=120),
    'install':dict(cpu=240,read=2*GIB,wall=300),'lock':dict(cpu=40,read=256*MIB,wall=120)}

def require(ok,reason):
    if not ok:raise ValueError(reason)

def sha(raw):return hashlib.sha256(raw).hexdigest()

def bounded(path,maximum):
    path=Path(path);before=path.stat()
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and 0<before.st_size<=maximum,'F3_ENV_NATIVE_OWN_BOUNDED_FILE')
    raw=path.read_bytes();after=path.stat()
    identity=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
    require(identity(before)==identity(after) and len(raw)==before.st_size,'F3_ENV_NATIVE_FILE_CHANGED')
    return raw

def inventory(site,contract):
    require(site.is_dir() and site.resolve()==site,'F3_ENV_NATIVE_ACTUAL_OWN_SITE')
    result={};records=[];old_files=None;total=0
    for distribution in importlib.metadata.distributions(path=[str(site)]):
        name=re.sub(r'[-_.]+','-',distribution.metadata['Name']).lower()
        require(name not in result,'F3_ENV_NATIVE_UNIQUE_DISTRIBUTIONS')
        path=Path(distribution._path)
        require(path.parent==site and path.name.endswith('.dist-info'),'F3_ENV_NATIVE_WHEEL_DISTRIBUTION_ONLY')
        meta=bounded(path/'METADATA',4*MIB);record=bounded(path/'RECORD',4*MIB)
        total+=len(meta)+len(record);require(total<=32*MIB,'F3_ENV_NATIVE_METADATA_READ_BOUND')
        result[name]=dict(version=distribution.version,metadata_sha256=sha(meta),record_sha256=sha(record))
        if name==contract.NAME:old_files=contract.record_names(record)
        else:records.append(record)
    require(old_files is not None and 1<=len(old_files)<=128,'F3_ENV_NATIVE_EXISTING_READER_REQUIRED')
    return result,records,old_files

def kernel(params):
    uid={'bobby':1000,'thanhvuong':1001}[params['user']]
    require(os.getuid()==os.geteuid()==uid and os.getgid()==uid
        and sorted({*os.getgroups(),os.getgid()})==params['groups']
        and pwd.getpwuid(uid).pw_name==params['user'],'F3_ENV_NATIVE_ACTUAL_OWN_USER')
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    phase='/primus.slice/primus-build.slice/primus-build-hmdf3release.slice'
    limits={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(relative==phase+'/'+params['unit']+'.service' and all(
        (Path('/sys/fs/cgroup'+root)/key).read_text().strip()==value
        for root in (relative,phase) for key,value in limits.items()),'F3_ENV_NATIVE_ACTUAL_AGGREGATE_PROFILE')
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    require(status['NoNewPrivs'].strip()=='1' and all(status[k].strip()=='0'*16
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')) and interfaces=={'lo'},'F3_ENV_NATIVE_NO_NETWORK_CAPS')
    return dict(cgroup=relative,uid=uid,groups=params['groups'],private_network=True,
        capabilities_dropped=True,no_new_privileges=True,cpu=1,memory_bytes=2*GIB,swap_bytes=0)

def run(params,contract_source,contract_pin):
    require(type(contract_source) is str and sha(contract_source.encode())==contract_pin,
        'F3_ENV_NATIVE_FROZEN_PURE_CONTRACT')
    scope={'__name__':'_frozen_hmd_env_contract'}
    exec(compile(contract_source,'<frozen-hmd-env-contract>','exec'),scope)
    contract=types.SimpleNamespace(**scope)
    user=params['user'];pool=contract.pool(user);mode=params['mode'];limits=LIMITS[mode]
    require(type(params['deadline_epoch']) in (int,float) and time.time()<params['deadline_epoch']-60,
        'F3_ENV_NATIVE_ORIGINAL_FIXED_END')
    require(Path.cwd()==pool,'F3_ENV_NATIVE_OWN_POOL_CWD');security=kernel(params)
    wall=time.monotonic();cpu=time.process_time()
    group=Path('/sys/fs/cgroup'+security['cgroup'])
    start_cpu=int(dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    reads=lambda:int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0])
    before_reads=reads()
    def guard():
        measured_cpu=int(dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-start_cpu
        require(time.time()<params['deadline_epoch']-60 and time.monotonic()-wall<limits['wall']-5
            and measured_cpu<limits['cpu'] and reads()-before_reads<limits['read'],
            'F3_ENV_NATIVE_INCLUSIVE_MODE_CAP')
        require(int(dict(line.split() for line in (group/'memory.events').read_text().splitlines())['oom_kill'])==0,
            'F3_ENV_NATIVE_OOM_STOP')
    resource.setrlimit(resource.RLIMIT_CPU,(limits['cpu'],limits['cpu']+1))
    resource.setrlimit(resource.RLIMIT_FSIZE,(4*MIB,4*MIB))
    signal.alarm(limits['wall'])
    wheel=params['wheel'];contract.wheel_reference(wheel)
    raw=bounded(wheel['path'],2*MIB);require(sha(raw)==wheel['sha256'],'F3_ENV_NATIVE_QUALIFIED_WHEEL_HASH')
    environment=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',UV_COMPILE_BYTECODE='false',
        UV_CACHE_DIR=str(pool/'.cache/uv'),OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1')
    if mode=='inspect':
        require(params['venv']=='.venv' and Path(sys.prefix)==pool/'.venv','F3_ENV_NATIVE_INSPECT_EXISTING_MAIN')
        configs={name:base64.b64encode(bounded(pool/name,2*MIB)).decode() for name in ('pyproject.toml','uv.lock')}
        inventories={}
        for venv in (('.venv','.venv-hmd-reader') if user=='bobby' else ('.venv',)):
            guard();site=pool/venv/'lib/python3.12/site-packages'
            before,records,old_files=inventory(site,contract)
            with zipfile.ZipFile(wheel['path']) as archive:incoming={m.filename for m in archive.infolist() if not m.is_dir()}
            existing=[name for name in incoming|set(old_files) if (site/name).exists()]
            contract.collision_check(raw,other_records=records,existing_files=existing,old_reader_files=old_files)
            inventories[venv]=before
        payload=dict(configs=configs,inventories=inventories)
    elif mode=='install':
        venv=params['venv'];require(Path(sys.prefix)==pool/venv,'F3_ENV_NATIVE_INSTALL_OWN_EXISTING_PREFIX')
        site=Path(sysconfig.get_path('purelib'));before,records,old_files=inventory(site,contract)
        require(before==params['expected_inventory'],'F3_ENV_NATIVE_ENV_CHANGED_SINCE_PREPARATION')
        for name,pin in params['config_sha256'].items():
            require(name in {'pyproject.toml','uv.lock'} and sha(bounded(pool/name,2*MIB))==pin,
                'F3_ENV_NATIVE_EXACT_APPLIED_HMD_ONLY_CONFIGS')
        with zipfile.ZipFile(wheel['path']) as archive:incoming={m.filename for m in archive.infolist() if not m.is_dir()}
        contract.collision_check(raw,other_records=records,
            existing_files=[name for name in incoming|set(old_files) if (site/name).exists()],old_reader_files=old_files)
        command=contract.install_argv(user=user,venv=venv,wheel=wheel)
        guard();result=subprocess.run(command,stdin=subprocess.DEVNULL,capture_output=True,timeout=90,env=environment)
        require(len(result.stdout)+len(result.stderr)<=256*1024 and result.returncode==0,'F3_ENV_NATIVE_EXACT_UV_NO_DEPS_INSTALL')
        guard();after,_,_=inventory(site,contract);proof=contract.compare_dependencies(before,after)
        payload=dict(venv=venv,proof=proof,before=before,after=after,uv_exit=0,
            uv_log_sha256=sha(result.stdout+result.stderr),only_hmd_distribution_changed=True)
    else:
        require(mode=='lock' and params['venv']=='.venv' and Path(sys.prefix)==pool/'.venv','F3_ENV_NATIVE_LOCK_OWN_MAIN')
        before={name:sha(bounded(pool/name,2*MIB)) for name in ('pyproject.toml','uv.lock')}
        require(before==params['config_sha256'],'F3_ENV_NATIVE_EXACT_LOCK_CHECK_INPUTS')
        guard();result=subprocess.run(contract.lock_check_argv(user),stdin=subprocess.DEVNULL,
            capture_output=True,timeout=80,env=environment)
        require(result.returncode==0 and len(result.stdout)+len(result.stderr)<=256*1024,
            'F3_ENV_NATIVE_UV_LOCK_CHECK_OFFLINE_FAILED')
        require(before=={name:sha(bounded(pool/name,2*MIB)) for name in before},'F3_ENV_NATIVE_LOCK_CHECK_MUTATED_CONFIG')
        payload=dict(uv_lock_check_exit=0,configs_unchanged=True,config_sha256=before)
    guard();signal.alarm(0)
    return dict(status='ACTUAL_OWN_USER_HMD_ENV_STEP_NOT_F3_COMPLETION',user=user,mode=mode,
        security=security,own_pool=str(pool),own_prefix=sys.prefix,payload=payload,
        cpu_seconds=time.process_time()-cpu,read_rchar_bytes=reads()-before_reads,
        wall_seconds=time.monotonic()-wall,network_requests=0)

def main(params,contract_source,contract_pin):
    print(json.dumps(run(params,contract_source,contract_pin),sort_keys=True))
