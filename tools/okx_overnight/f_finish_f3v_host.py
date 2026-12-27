"""F3 finite host primitives; import does not activate or reserve anything.

The execution controller must first authenticate F2 and own the ordinary
build slot. Source/config, exact Docker/kernel, finite accounting, actual
users and manifest-lock/CAS remain independent mandatory gates.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import time
import tomllib

from collectors.okx.venue_bars import require
from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_control as c2,f_finish_f3v_protocol as p
from tools.okx_overnight import f_finish_f3v_runtime as runtime,f_finish_f3n_artifact as artifact
from tools.okx_overnight import f_finish_f3_env as environment
from tools.okx_overnight import f_finish_f3v_admission as admission
from tools.okx_overnight import f_finish_f3v_budget as recovery
from tools.okx_overnight import f3u_predecessor as frozen_predecessor
from tools.okx_overnight import a1_meter as meter,n03_bundle as bundle
from tools.okx_overnight.authority import host_admission
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import IDENTITY

MIB,GIB=1024**2,1024**3
CONFIG=a.REPO/'configs/okx_finish_f3v_20261117_r1.json'
ASSET_COMMIT='4d869fb9206a72f38c2e417494b20c35344c379a'
VERSION='0.1.0rc13'
CONTROLLER=dict(cpu_seconds=500,read_bytes=512*MIB,output_bytes=8*MIB)
RESERVATION=f.costs(cpu_millis=(p.CAPS['worker_cpu_seconds']+p.CAPS['finalization_cpu_seconds']+500)*1000,
    read_bytes=p.CAPS['worker_read_bytes']+p.CAPS['finalization_read_bytes']+CONTROLLER['read_bytes'],
    output_bytes=p.CAPS['worker_output_bytes']+p.CAPS['finalization_output_bytes']+CONTROLLER['output_bytes'])
TOKEN=hashlib.sha256(b'F3V-EXPLICIT-OWNER-METADATA-CLOCK-RECOVERY-20261117').hexdigest()
POLICY=Path('/etc/primus-hmd-volume/policy.json')
HOST_TESTS=('tests.test_okx_finish_f3_admission','tests.test_okx_finish_f3_probe',
    'tests.test_okx_finish_f3_release','tests.test_okx_finish_f3_host',
    'tests.test_okx_finish_f3_env')


def reader_files():
    names=['data_loader.py','storage_manifest.py']+[path.relative_to(a.REPO).as_posix()
        for directory in ('loaders','primus') for path in sorted((a.REPO/directory).rglob('*.py'))]
    files={name:a.read(a.REPO/name) for name in names}
    for name in bundle.ASSETS:
        raw=subprocess.check_output(['git','show',ASSET_COMMIT+':'+name],cwd=a.REPO,timeout=20)
        require(0<len(raw)<=4*MIB,'F3_HOST_BOUNDED_IMMUTABLE_COMMITTED_BUILD_ASSET');files[name]=raw
    original_version=tomllib.loads(files['pyproject.toml'].decode())['project']['version']
    original,pins=bundle.pack(files,version=original_version)
    # Only the new-version collision check uses the immutable baseline here.
    # At actual admission the authenticated F2 manifest is checked AGAIN.
    previous=a.document(a.RUN/'baseline-manifest.json')
    _,prepared,proof=artifact.inputs(files,previous=previous,version=VERSION)
    return files,original,dict(pins,reader_build_zip_sha256=hashlib.sha256(prepared).hexdigest(),
        reader_input_zip_sha256=hashlib.sha256(original).hexdigest(),asset_git_commit=ASSET_COMMIT,
        asset_sha256={name:hashlib.sha256(files[name]).hexdigest() for name in bundle.ASSETS},
        artifact_version=VERSION,version_only_proof=proof)


def source():
    readers=['data_loader.py','storage_manifest.py']+[path.relative_to(a.REPO).as_posix()
        for directory in ('loaders','primus') for path in sorted((a.REPO/directory).rglob('*.py'))]
    roots=[*readers,'tools/okx_overnight/f_finish_f3v_host.py',
        'tools/okx_overnight/f_finish_f3v_control.py',
        'tools/okx_overnight/f_finish_f3v_prep.py',
        'tools/okx_overnight/f3v_env_host.py',
        'tools/okx_overnight/f3v_dispatch.py',
        *[name.replace('.','/')+'.py' for name in (*p.TESTS,*HOST_TESTS)]]
    return pack(closure(a.REPO,roots))


def candidate_config():
    raw,pins=source();_,_,reader=reader_files()
    require(0<len(raw)<=4*MIB and len(pins)<=512,'F3_HOST_BOUNDED_COMPLETE_SOURCE_CLOSURE')
    return dict(schema='HMD_FINISH_F3_EXECUTION_V1',source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        source_sha256=pins,source_members=len(pins),reader_inputs=reader,tests=list(p.TESTS),
        expected_tests=p.EXPECTED_TESTS,host_tests=list(HOST_TESTS),caps=p.CAPS,controller_caps=CONTROLLER,
        reservation=RESERVATION,f_deadline_epoch=p.DEADLINE,f_policy_sha256=f.policy_sha(),
        environment_finalization_reserve=environment.FINALIZATION,
        activation_sha256=sha(a.RUN/'activation.json'),image=runtime.PINNED_IMAGE,
        recovery_authority_sha256=recovery.AUTHORITY,original_accounting_sha256=recovery.SNAPSHOT,
        whole_cpu_clarification_sha256=recovery.CLARIFICATION,whole_caps=recovery.WHOLE_CAPS,
        first_prep_epoch=recovery.FIRST,approved_manifest_sha256=admission.MANIFEST,
        f2_execution_config_sha256=sha(c2.CONFIG),
        n3_predecessor_completion_sha256=admission.COMPLETION,max_new_data_worker_starts=1,
        automatic_worker_retry=False,network_requests=0,raw_delete=False)


def checked_config():
    actual=a.read(CONFIG);config=json.loads(actual);expected=candidate_config()
    require(f.encoded(config)==f.encoded(expected),'F3_HOST_EXACT_SEPARATELY_COMMITTED_CONFIG')
    committed_source(a.REPO,*source())
    require(subprocess.check_output(['git','show','HEAD:'+CONFIG.relative_to(a.REPO).as_posix()],
        cwd=a.REPO,timeout=20)==actual,'F3_HOST_CONFIGURATION_ALREADY_COMMITTED')
    frozen_predecessor.frozen_configs()
    return config


def registration(config,predecessor,*,started,host):
    require(predecessor.get('status')=='F3N_AUTHENTICATED_GENUINE_N3_F2_RELEASE_NOT_WORKER_ADMISSION'
        and f.ACTIVATED<=started==1794888433.319444 and started<=time.time()<p.DEADLINE-120,
        'F3_HOST_AUTHENTICATED_F2_AND_FIXED_FIRST_ADMISSION_CLOCK')
    reader=config['reader_inputs'];storage=a.PHYSICAL/'storage';stat=storage.stat()
    reg=dict(schema=p.SCHEMA,caps=p.CAPS,phase_started_epoch=started,worker_admitted_epoch=time.time(),
        deadline_epoch=p.DEADLINE,
        worker_deadline_epoch=p.WORKER_DEADLINE,f_deadline_epoch=p.DEADLINE,
        activation_sha256=config['activation_sha256'],finite_token=TOKEN,
        source_zip_sha256=config['source_zip_sha256'],source_sha256=config['source_sha256'],
        reader_input_zip_sha256=reader['reader_input_zip_sha256'],
        reader_build_zip_sha256=reader['reader_build_zip_sha256'],reader_sha256=reader['reader_sha256'],
        artifact_version=VERSION,manifest_sha256=predecessor['manifest_sha256'],
        predecessor_receipt_sha256=predecessor['predecessor_receipt_sha256'],
        boot_id=host['boot_id'],storage_identity=[stat.st_dev,stat.st_ino],
        host_namespaces={name:os.readlink('/proc/self/ns/'+name) for name in ('net','pid','ipc')},
        identity_sha256=sha(IDENTITY),policy_sha256=sha(POLICY),
        tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS)
    p.registration(reg,now=time.time());return reg


def cap_controller():
    normal_slot();own=meter.own_cgroup()
    require(own.name.startswith('primus-build-') and own.name.endswith('.scope'),
        'F3_HOST_ORDINARY_EXCLUSIVE_BOBBY_BUILD_SLOT')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],
        check=True,capture_output=True,timeout=20)
    limits={'cpu.max':'25000 100000','memory.max':str(256*MIB),'memory.swap.max':'0','pids.max':'64'}
    require({key:(own/key).read_text().strip() for key in limits}==limits,'F3_HOST_ACTUAL_LIGHTWEIGHT_PROFILE')
    resource.setrlimit(resource.RLIMIT_CPU,(CONTROLLER['cpu_seconds'],CONTROLLER['cpu_seconds']+15))
    return own


def controller_costs(*,cpu,read_bytes,output_bytes,now,deadline):
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0
        for n in (cpu,read_bytes,output_bytes,now,deadline))
        and cpu<CONTROLLER['cpu_seconds']-30 and read_bytes<CONTROLLER['read_bytes']
        and output_bytes<CONTROLLER['output_bytes']-MIB and now<min(deadline,f.DEADLINE)-60,
        'F3_HOST_INCLUSIVE_FIXED_CONTROLLER_COST_AND_CLOCK_STOP')
    return dict(cpu_seconds=cpu,read_bytes=read_bytes,output_bytes=output_bytes)


def host_health(reg,*,expected_manifest,check_monitor=True):
    require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id']
        and sha(IDENTITY)==reg['identity_sha256'] and sha(POLICY)==reg['policy_sha256'],
        'F3_HOST_REBOOT_IDENTITY_OR_MOUNT_POLICY_DRIFT')
    storage=a.PHYSICAL/'storage';stat=storage.stat()
    require([stat.st_dev,stat.st_ino]==reg['storage_identity']
        and sha(storage/'_primus_metadata/release_manifest.json')==expected_manifest,
        'F3_HOST_ORIGINAL_STORAGE_IDENTITY_AND_AUTHENTICATED_MANIFEST')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
        'F3_HOST_RUNTIME_MEMORY_FLOOR')
    host_admission(bulk=a.PHYSICAL,local=a.RUNTIME/'logs',headroom=False)
    if check_monitor:
        from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
        health=MonitorPause(a.RUNTIME/'state/monitoring/discord_monitor.json',
            persist=EventJournal(runtime.RUN/'control/monitor-events'))
        health.wait(hard_guard=lambda:host_health(reg,expected_manifest=expected_manifest,check_monitor=False))


def worker_cgroup(actual,*,container_id):
    """Actual ONLY exact live Docker PID; never another project/process tree."""
    require(actual.get('Id')==container_id and actual.get('State',{}).get('Running') is True,
        'F3_HOST_ONLY_EXACT_LIVE_CID_CPU_OBSERVATION')
    pid=actual['State']['Pid'];require(type(pid) is int and pid>0,'F3_HOST_ACTUAL_DOCKER_PID')
    raw=Path('/proc/'+str(pid)+'/cgroup').read_text().strip()
    require(raw.startswith('0::/'),'F3_HOST_ACTUAL_CGROUP_V2')
    relative=raw.split('::',1)[1];path=Path('/sys/fs/cgroup')/relative.lstrip('/')
    require(path.name=='docker-'+container_id+'.scope'
        and path.parent.name=='primus-build.slice','F3_HOST_EXACT_CONTAINER_BUILD_CGROUP')
    limits={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(all((path/key).read_text().strip()==value for key,value in limits.items()),
        'F3_HOST_ACTUAL_NATIVE_CPU_MEMORY_SWAP_PID_CAPS')
    cpu=int(dict(line.split() for line in (path/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    require(int(dict(line.split() for line in (path/'memory.events').read_text().splitlines())['oom_kill'])==0,
        'F3_HOST_NATIVE_OOM_STOP_NO_AUTOMATIC_RETRY')
    require(cpu<p.CAPS['worker_cpu_seconds']-30,'F3_HOST_NATIVE_CPU_STOP_BEFORE_CAP')
    return dict(cpu_seconds=cpu,observed_epoch=time.time(),cgroup=str(path),
        memory_current_bytes=int((path/'memory.current').read_text()),
        memory_peak_bytes=int((path/'memory.peak').read_text()) if (path/'memory.peak').exists() else None)


def cpu_upper_bound(sample,*,now,started):
    """Lost final cgroup read is bounded at its actual ONE CPU, never zero.

    A missing first sample retains the WHOLE elapsed wall upper bound. It is
    not a fake measured terminal counter or a refund of any historical debit.
    """
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in (now,started))
        and started<=now,'F3_HOST_FINITE_CPU_OBSERVATION_CLOCK')
    if sample is None:return math.ceil(now-started)+1
    cpu,at=sample['cpu_seconds'],sample['observed_epoch']
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in (cpu,at))
        and started<=at<=now and cpu<p.CAPS['worker_cpu_seconds'],
        'F3_HOST_AUTHENTICATED_ONE_CPU_SAMPLE_REQUIRED')
    # Never clamp an observed upper bound to its allowance. An overrun must
    # remain an overrun in the durable ledger, not disappear behind min().
    return math.ceil(cpu+now-at)+1


def ack(reg,registration_pin,*,qualified):
    require(type(qualified) is bool,'F3_HOST_EXPLICIT_PROFILE_ACK')
    host_health(reg,expected_manifest=reg['manifest_sha256'])
    atomic_json(runtime.RUN/'control/guard.json',dict(registration_sha256=registration_pin,
        manifest_sha256=reg['manifest_sha256'],actual_predecessor_clean_terminal=True,
        profile_qualified=qualified,epoch=time.time()))


def failure_fault(failure,actual,original,reg,*,registration_pin,now):
    """Pure classification; actual private receipt/CID/source IO is external."""
    fallback=c2.failure_fault(failure,actual)
    if fallback in f.HARD_FAILURES or original is None:return fallback
    state=actual.get('State',{})
    require(actual.get('Id') and actual.get('Image')==runtime.PINNED_IMAGE
        and actual.get('Config',{}).get('Cmd')==runtime.bootstrap(reg['source_zip_sha256'],registration_pin)
        and actual.get('RestartCount')==0 and state.get('Status')=='exited'
        and state.get('Running') is False and state.get('Pid')==0 and state.get('ExitCode')==1
        and state.get('OOMKilled') is False
        and original.get('status')=='F3_PRIVATE_ORIGINAL_FAILURE_NOT_RETRY_AUTHORITY'
        and original.get('registration_sha256')==registration_pin
        and original.get('entry') in {'native','supervisor'}
        and type(original.get('observed_epoch')) in (int,float)
        and math.isfinite(original['observed_epoch'])
        and reg['phase_started_epoch']<=original['observed_epoch']<=now,
        'F3_HOST_ORIGINAL_FAILURE_NOT_AN_AUTHENTICATED_ACTUAL_TERMINAL')
    reason=original.get('reason','');kind=original.get('error_type','')
    actual_fault=c2.failure_fault(dict(reason=reason,error_type=kind),actual)
    if actual_fault in f.HARD_FAILURES:return actual_fault
    if kind in {'ImportError','ModuleNotFoundError'}:return 'IMPORT'
    if kind in {'NameError','AttributeError'}:return 'CONTROLLER'
    if reason=='F3_ALL_MATCHING_NATIVE_FIXTURES_PASS_NO_SKIP':return 'HARNESS'
    return actual_fault
