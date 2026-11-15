"""One normal-slot paired whole-part measurement. No DB, A1 retry or release."""
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import a1_digest_packet as p
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight import v06_audit_runtime as shared
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission


def _context(context):return p if context is None else context


def source(*,context=None):return shared.source(context=_context(context))


def packet(*,context=None):
    p=_context(context)
    raw,pins=source(context=p);value=shared.control_json(p.SOURCE_PACKET.read_bytes())
    require(value==dict(p.policy(),source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        source_sha256=pins),'M2_EXACT_PRECOMMITTED_SOURCE_POLICY')
    for name,pin in pins.items():
        require(hashlib.sha256(subprocess.check_output(['git','show','HEAD:'+name])).hexdigest()==pin,
            'M2_COMMITTED_MEMBER:'+name)
    require(subprocess.check_output(['git','show','HEAD:configs/'+p.SOURCE_PACKET.name])
        ==p.SOURCE_PACKET.read_bytes(),'M2_COMMITTED_CONFIG')
    return value,raw


def pinned_metadata(*,context=None):
    p=_context(context)
    if hasattr(p,'pinned_metadata'):return p.pinned_metadata()
    require(sha(p.NORM_ROOT/'registration.json')==p.NORM_PIN,'M2_ORIGINAL_NORM_REGISTRATION')
    old=shared.control_json((p.NORM_ROOT/'registration.json').read_bytes())
    for name,pin in p.DR3_PINS.items():require(sha(p.DR3_ROOT/name)==pin,'M2_RETAIN_DR3_RECEIPT')
    terminal=shared.control_json((p.DR3_ROOT/'out/terminal.json').read_bytes())
    actual=shared.inspect_bounded('ed0f49a5a7ab04edee506549439adc5a2ad966501abd8d5771a63f9336f5bd95')
    return p.selected(old['selected']),p.predecessor(terminal,actual)


def bindings(reg,*,context=None):
    p=_context(context)
    from tools.run_okx_nonbook_t1_20261112 import IDENTITY,OUTPUT
    result=[(p.RUN/'source.zip','/source.zip',True),(p.RUN/'control','/control',True),
        (p.RUN/'out','/out',False),
        (p.NORM_ROOT/'registration.json','/norm-registration.json',True),
        (p.RUNTIME/'storage/_primus_metadata/release_manifest.json','/manifest.json',True),
        (p.RUNTIME/'state/monitoring','/monitor',True),(p.RUNTIME/'logs','/local-check',True),
        (IDENTITY,'/identity.json',True),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True)]
    for item in reg['selected']:
        relative=Path(item['artifact']['relative']);root=OUTPUT/relative
        require(root.resolve()==root and root.is_dir(),'M2_FIXED_PHYSICAL_CAPTURE_ROOT')
        result.append((root,item['artifact']['root'],True))
    return result+([] if not hasattr(p,'extra_bindings') else p.extra_bindings(reg))


def argv(reg,pin,*,context=None):
    p=_context(context);cpus,memory=getattr(p,'RESOURCE_PROFILE',(1,2*p.GIB))
    from tools.run_okx_nonbook_t1_20261112 import IMAGE
    code=shared.bootstrap(reg['source_zip_sha256'],pin,context=p)
    result=['sudo','-n','docker','run','-d','--pull','never','--name',p.NAME,
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus',str(cpus),
        '--memory',str(memory),'--memory-swap',str(memory),'--pids-limit','128',
        '--user','1000:1000','--tmpfs','/tmp:rw,nosuid,noexec,size=64m',
        '--log-driver','json-file','--log-opt','max-size=1m','--log-opt','max-file=1',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '-e','TMPDIR=/out/_scratch/fixtures']
    for root,target,ro in bindings(reg,context=p):
        result+=['--mount',f'type=bind,src={root},dst={target}'+(',readonly' if ro else '')]
    return result+['--entrypoint','python',IMAGE,*code]


def profile(actual,reg,pin,*,context=None):
    p=_context(context)
    from tools.okx_overnight.n204_offline_profile import validate
    require(actual['Name']=='/'+p.NAME,'M2_EXACT_NEW_WORKER_NAME')
    inside=shared.control_json((p.RUN/'out/kernel.json').read_bytes())
    result=validate(actual,inside,container_id=actual['Id'],
        command=shared.bootstrap(reg['source_zip_sha256'],pin,context=p),
        host_netns=reg['host_netns'],resource_profile=getattr(p,'RESOURCE_PROFILE',(1,2*p.GIB)))
    h=actual['HostConfig']
    require({(m['Source'],m['Destination'],not m['RW']) for m in actual['Mounts'] if m['Type']=='bind'}
        =={(str(root),target,ro) for root,target,ro in bindings(reg,context=p)}
        and h['Tmpfs']=={'/tmp':'rw,nosuid,noexec,size=64m'}
        and not h.get('Binds') and not h.get('Devices') and not h.get('DeviceRequests')
        and h['LogConfig']['Type']=='json-file'
        and h['LogConfig']['Config']=={'max-size':'1m','max-file':'1'},'M2_EXACT_MOUNTS_TMP_LOGS')
    return result


def quiescent(*,context=None):
    p=_context(context)
    actual=shared.inspect_bounded(p.V06_ID)
    state=actual['State']
    require(state['Status']=='exited' and not state['Running'] and state['Pid']==0
        and not state['OOMKilled'] and actual['RestartCount']==0,'M2_WAIT_ACTUAL_V06_TERMINAL')
    raw=subprocess.check_output(['sudo','-n','systemctl','show',p.V06_UNIT,
        '--property=MainPID,ActiveState'],timeout=20)
    values=dict(line.split('=',1) for line in raw.decode().splitlines())
    require(values['MainPID']=='0' and values['ActiveState'] in ('inactive','failed'),
        'M2_WAIT_ACTUAL_V06_CONTROLLER_TERMINAL')
    return dict(container_id=actual['Id'],exit_code=state['ExitCode'],
        source_audit_accepted=False,unit=values,
        extra=None if not hasattr(p,'extra_quiescence') else p.extra_quiescence())


def register(*,context=None):
    p=_context(context)
    require(os.getuid()==1000 and Path.cwd().resolve()==p.REPO
        and os.environ.get(getattr(p,'APPROVAL_ENV','PRIMUS_HMD_A1_M2_20261115_APPROVED'))=='approved',
        'M2_EXACT_ORDERED_GOAL_ACTIVATION')
    require(len(os.sched_getaffinity(0))==1
        and resource.getrlimit(resource.RLIMIT_AS)==(512*p.MIB,512*p.MIB)
        and resource.getrlimit(resource.RLIMIT_CPU)==(p.PREP_CPU-5,p.PREP_CPU),
        'M2_PREIMPORT_PREPARATION_LIMITS')
    p.admission(time.time());value,raw=packet(context=p);selected,retained=pinned_metadata(context=p)
    shared.host_checks(context=p)
    require(not p.RUN.exists() and not subprocess.check_output(['sudo','-n','docker','ps','-a',
        '--filter','name=^/'+p.NAME+'$','--format','{{.ID}}'],timeout=20).strip(),
        'M2_NEW_GENERATION_ONE_START_NO_RETRY')
    from tools.run_okx_nonbook_t1_20261112 import IDENTITY,POLICY
    require(sha('/etc/primus-hmd-volume/policy.json')==POLICY,'M2_POLICY_PIN')
    own=meter.process_measurement()
    require(own['process_tree_cpu_seconds']<p.PREP_CPU-30
        and own['process_io']['rchar']<p.PREP_READ-16*p.MIB,'M2_PREPARATION_COST_RESERVE')
    os.umask(0o027);p.RUN.mkdir(parents=True)
    for name in ('control','out','out/_scratch/fixtures'):(p.RUN/name).mkdir(parents=True)
    exclusive_bytes(p.RUN/'source.zip',raw)
    reg=dict(value,selected=selected,retained=retained,identity_sha256=sha(IDENTITY),
        policy_sha256=POLICY,output_device=p.RUN.stat().st_dev,
        host_netns=os.readlink('/proc/self/ns/net'),
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),registered_epoch=time.time())
    exclusive_json(p.RUN/'control/registration.json',reg);pin=sha(p.RUN/'control/registration.json')
    code=('import hashlib,sys;from pathlib import Path;'+f'p=Path({str(p.RUN/"source.zip")!r});'
        +f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={value["source_zip_sha256"]!r};'
        +f'sys.path.insert(0,str(p));from {p.ENTRY_MODULE} import run;run({pin!r})')
    command=['sudo','-n','systemd-run','--unit='+p.UNIT,'--uid=bobby','--gid=bobby',
        '--slice=primus-build.slice','--property=CPUQuota=25%','--property=MemoryMax=512M',
        '--property=MemorySwapMax=0','--property=TasksMax=64','--property=Restart=no',
        '--property=RuntimeMaxSec='+str(int(p.DEADLINE-time.time()+30)),
        '--property=WorkingDirectory='+str(p.REPO),'/usr/local/bin/primus-build','--wait','--',
        '/usr/bin/python3','-I','-B','-c',code]
    exclusive_json(p.RUN/'controller-command.json',dict(argv=command))
    subprocess.run(command,check=True,timeout=30)
    print(json.dumps(dict(status='M2_QUEUED_NORMAL_SLOT_NOT_WORKER_START',registration_sha256=pin)))


def run(registration_pin,*,context=None):
    p=_context(context)
    from contextlib import ExitStack
    import fcntl
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.run_okx_nonbook_t1_20261112 import LEASES
    normal_slot();controller_profile=shared.controller_profile()
    resource.setrlimit(resource.RLIMIT_CPU,(p.CONTROLLER_CPU-5,p.CONTROLLER_CPU))
    require(sha(p.RUN/'control/registration.json')==registration_pin,'M2_FIXED_REGISTRATION')
    reg=shared.control_json((p.RUN/'control/registration.json').read_bytes())
    require(all(reg[k]==v for k,v in p.policy().items()),'M2_CONTROLLER_EXACT_POLICY')
    p.selected(reg['selected'])
    cid=None;actual=None;failure=None;qualified=False;terminal=None;settlement_start=None
    def abort(*_):raise TimeoutError('M2_CONTROLLER_FINITE_STOP_NO_RETRY')
    for sig in (signal.SIGTERM,signal.SIGXCPU,signal.SIGALRM):signal.signal(sig,abort)
    try:
        p.admission(time.time());items,retained=pinned_metadata(context=p)
        require(items==reg['selected'] and retained==reg['retained'],'A1_MEASUREMENT_REGISTERED_METADATA_UNCHANGED')
        settled=quiescent(context=p)
        with ExitStack() as stack:
            for path in (p.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                handle=stack.enter_context(Path(path).open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            normal_slot();shared.host_checks(all_holders=True,context=p)
            require(all(sha(p.REPO/name)==pin for name,pin in reg['source_sha256'].items()),
                'M2_SOURCE_BEFORE_START')
            reg.update(worker_started_epoch=time.time(),worker_deadline_epoch=min(p.DEADLINE,time.time()+p.WORKER_WALL),
                v06_actual_terminal=settled)
            exclusive_json(p.RUN/'control/worker-registration.json',reg)
            pin=sha(p.RUN/'control/worker-registration.json');command=argv(reg,pin,context=p)
            exclusive_json(p.RUN/'command.json',dict(argv=command,start_number=1,retries=0))
            signal.alarm(p.WORKER_WALL+30)
            try:cid=subprocess.check_output(command,text=True,timeout=30).strip()
            except subprocess.TimeoutExpired:cid=shared.inspect_bounded(p.NAME)['Id']
            exclusive_json(p.RUN/'launch.json',dict(container_id=cid))
            while True:
                actual=shared.inspect_bounded(cid)
                if not actual['State']['Running']:break
                if (p.RUN/'out/kernel.json').exists() and not qualified:
                    evidence=profile(actual,reg,pin,context=p)
                    exclusive_json(p.RUN/'control/profile.json',dict(passed=True,profile=evidence,
                        registration_sha256=pin));qualified=True
                own=meter.process_measurement()
                require(own['process_tree_cpu_seconds']<p.CONTROLLER_CPU-15
                    and own['process_io']['rchar']<p.CONTROLLER_READ-8*p.MIB
                    and time.time()<reg['worker_deadline_epoch']+10,'M2_CONTROLLER_FULL_COSTS')
                require(sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')==p.MANIFEST
                    and monitor_health(p.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                    'M2_CURRENT_AUTHORITY_HEALTH')
                host_admission(bulk=p.RUN,local=p.RUNTIME/'logs',headroom=False)
                atomic_json(p.RUN/'control/guard.json',dict(epoch=time.time(),registration_sha256=pin))
                time.sleep(2 if not qualified else 10)
            settlement_start=(time.monotonic(),time.process_time(),meter.process_io()['rchar'])
            require(qualified and actual['State']['Status']=='exited' and actual['State']['ExitCode']==0
                and not actual['State']['OOMKilled'] and actual['RestartCount']==0,'M2_ACTUAL_CLEAN_EXIT')
            terminal=shared.control_json((p.RUN/'out/terminal.json').read_bytes())
            require(terminal['status']==getattr(p,'WORKER_SUCCESS','M2_PAIRED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE')
                and terminal['failure'] is None and len(terminal['measurements'])==8
                and terminal['cpu_seconds_charged']+30<=p.CAPS['cpu_seconds']
                and terminal['read_bytes_charged']+p.MIB<=p.CAPS['read_bytes'],
                'M2_GENUINE_COMPLETE_MEASUREMENT')
            if hasattr(p,'validate_measurements'):p.validate_measurements(terminal)
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
        if cid:
            actual=shared.inspect_bounded(cid)
            if actual['State']['Running']:
                profile(actual,reg,pin,context=p)
                subprocess.run(['sudo','-n','docker','kill','--signal=USR1',cid],check=True,timeout=20)
                for _ in range(18):
                    actual=shared.inspect_bounded(cid)
                    if not actual['State']['Running']:break
                    time.sleep(2)
    finally:
        signal.alarm(0)
        if actual is not None and not actual['State']['Running']:exclusive_json(p.RUN/'actual-terminal.json',actual)
        sizes=meter.allocation(p.RUN)
        if sizes['output_bytes']+p.MIB>p.CAPS['output_bytes'] or sizes['temp_bytes']+64*p.MIB>p.CAPS['temp_bytes']:
            failure=failure or dict(type='ResourceCap',reason='M2_ALL_ROOT_FINAL_ALLOCATION')
        settlement=None if settlement_start is None else dict(
            wall_seconds=time.monotonic()-settlement_start[0],cpu_seconds=time.process_time()-settlement_start[1],
            rchar_bytes=meter.process_io()['rchar']-settlement_start[2],
            scope='TERMINAL_VALIDATION_AND_ALLOCATION_BEFORE_COMPLETION_WRITE;NOT_QUEUE_OR_WORKER_WAIT')
        exclusive_json(p.RUN/'completion.json',dict(status=getattr(p,'CONTROL_SUCCESS','M2_COMPLETE_NOT_ACCEPTANCE') if failure is None else getattr(p,'STOP','M2_STOP_RETAINED_NO_RETRY'),
            failure=failure,container_id=cid,controller=meter.process_measurement(),controller_profile=controller_profile,
            worker=terminal,allocated=sizes,successor_full_conservative_debit=p.CAPS,prior_costs=p.PRIOR,
            prior_budgets_reset=False,data_accepted=False,consumer_released=False,controller_settlement=settlement))
    require(failure is None,'M2_MEASUREMENT_STOP_NO_RETRY')


def inside(registration_pin,*,context=None):
    p=_context(context)
    from tools.okx_overnight.a1_digest_measurement import measure
    from tools.okx_overnight.n204_offline_profile import kernel_facts
    from tools.okx_overnight.packet_c_worker import run_tests
    out=Path('/out');reg=shared.control_json(Path('/control/worker-registration.json').read_bytes())
    require(sha('/control/worker-registration.json')==registration_pin
        and all(reg[k]==v for k,v in p.policy().items()),'M2_EXACT_WORKER_POLICY')
    measure=getattr(p,'measure_item',measure)
    logical=0;last=-float('inf');latest={};measured={};failure=None;group=meter.own_cgroup();profile_ready=False;additional=None
    def guard():
        nonlocal last,latest
        require(time.time()<reg['worker_deadline_epoch']-30,'M2_FIXED_WORKER_CLOCK')
        if time.monotonic()-last<.5:return
        own=meter.process_measurement();sizes=meter.allocation(out)
        used=dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        cpu=p.PREP_CPU+p.CONTROLLER_CPU+max(own['process_tree_cpu_seconds'],int(used['usage_usec'])/1e6)
        reads=p.PREP_READ+p.CONTROLLER_READ+max(logical,own['process_io']['rchar'])
        require(cpu<p.CAPS['cpu_seconds']-30 and reads<p.CAPS['read_bytes']-p.MIB
            and sizes['output_bytes']+8*p.MIB<p.CAPS['output_bytes']-p.MIB
            and sizes['temp_bytes']+64*p.MIB<=p.CAPS['temp_bytes'],'M2_ALL_COSTS_FENCE')
        require(sha('/manifest.json')==p.MANIFEST and sha('/identity.json')==reg['identity_sha256']
            and sha('/policy.json')==reg['policy_sha256'] and out.stat().st_dev==reg['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id'],
            'M2_FIXED_AUTHORITY_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'M2_MONITOR')
        host_admission(bulk=out,local='/local-check',headroom=False)
        live=Path('/control/guard.json')
        require(not profile_ready or live.exists(),'M2_LIVE_CONTROLLER_REQUIRED_AFTER_ACK')
        if live.exists():
            evidence=shared.control_json(live.read_bytes())
            require(0<=time.time()-evidence['epoch']<=60 and evidence['registration_sha256']==registration_pin,
                'M2_LIVE_CONTROLLER')
        latest=dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,**sizes,
            process_peak_rss_kib=own['process_peak_rss_kib'])
        atomic_json(out/'progress.json',dict(epoch=time.time(),groups=len(measured),**latest));last=time.monotonic()
    def charge(count):
        nonlocal logical
        require(type(count) is int and count>=0,'M2_EXACT_READ_DEBIT');logical+=count;guard()
    def abort(*_):raise TimeoutError('M2_SIGNAL_OR_FINITE_GUARD')
    for sig in (signal.SIGUSR1,signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,abort)
    resource.setrlimit(resource.RLIMIT_CPU,getattr(p,'WORKER_CPU_LIMIT',(210,220)))
    signal.alarm(max(1,int(reg['worker_deadline_epoch']-time.time()-30)))
    try:
        cpus,memory=getattr(p,'RESOURCE_PROFILE',(1,2*p.GIB))
        require(all((group/k).read_text().strip()==v for k,v in {'cpu.max':f'{cpus*100000} 100000',
            'memory.max':str(memory),'memory.swap.max':'0','pids.max':'128'}.items()),'M2_KERNEL_LIMITS')
        require(sha('/source.zip')==reg['source_zip_sha256']
            and all(sha(Path('/tmp/source')/name)==pin for name,pin in reg['source_sha256'].items()),
            'M2_ALL_FROZEN_SOURCE_MEMBERS')
        exclusive_json(out/'kernel.json',kernel_facts());until=time.monotonic()+60
        while not Path('/control/profile.json').exists():
            guard();require(time.monotonic()<until,'M2_PROFILE_HANDSHAKE');time.sleep(.25)
        ack=shared.control_json(Path('/control/profile.json').read_bytes())
        require(ack['passed'] is True and ack['registration_sha256']==registration_pin,'M2_ACTUAL_PROFILE_ACK')
        profile_ready=True
        tests=run_tests(p.TESTS);exclusive_json(out/'tests.json',tests)
        require(tests['passed'] and tests['skipped']==0 and tests['tests_run']>=getattr(p,'MIN_TESTS',24)
            and tests['codec_versions']=={'pyarrow':'20.0.0','duckdb':'1.5.5'},'M2_ALL_MATCHING_NATIVE_FIXTURES')
        guard();require(sha('/norm-registration.json')==p.NORM_PIN,'M2_SAME_ORIGINAL_EIGHT_PARTS')
        original=shared.control_json(Path('/norm-registration.json').read_bytes())
        require(p.selected(original['selected'])==reg['selected'],'M2_AUTHENTIC_DENOMINATORS')
        if hasattr(p,'verify_worker_inputs'):p.verify_worker_inputs(reg)
        for item in reg['selected']:
            measured[item['group']]=measure(item,guard=guard,charge=charge)
            atomic_json(out/'measurements.json',measured);guard()
        require(len(measured)==8 and sum(v['rows'] for v in measured.values())==77089,
                'M2_ALL_EIGHT_WHOLE_PARTS_PARITY')
        if hasattr(p,'finalize_measurement'):
            additional=p.finalize_measurement(reg,guard=guard,charge=charge)
            atomic_json(out/'additional-measurement.json',additional);guard()
    except BaseException as exc:failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
    finally:
        signal.alarm(0);own=meter.process_measurement();sizes=meter.allocation(out)
        used=dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        peak=group/'memory.peak'
        exclusive_json(out/'terminal.json',dict(status=getattr(p,'WORKER_SUCCESS','M2_PAIRED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE') if failure is None else getattr(p,'STOP','M2_STOP_RETAINED_NO_RETRY'),
            failure=failure,measurements=measured,additional_measurement=additional,observed_resources=own,allocation=sizes,
            cgroup_memory_peak_bytes=int(peak.read_text()) if peak.exists() else None,
            cgroup_memory_peak_status='MEASURED' if peak.exists() else 'UNAVAILABLE_NOT_FABRICATED',
            cpu_seconds_charged=p.PREP_CPU+p.CONTROLLER_CPU+max(own['process_tree_cpu_seconds'],int(used['usage_usec'])/1e6),
            read_bytes_charged=p.PREP_READ+p.CONTROLLER_READ+max(logical,own['process_io']['rchar']),
            prior_costs=p.PRIOR,prior_budgets_reset=False,network_requests=0,raw_deleted=0,
            original_db_opened=False,measurement_db_opened=getattr(p,'MEASUREMENT_DB_ACCESS',False),fixture_database_possible=True,
            consumer_released=False,data_accepted=False,finished_epoch=time.time()))
    if failure:raise SystemExit(1)


if __name__=='__main__':
    require(sys.argv[1:]==['--register-approved-goal'],'M2_EXACT_REGISTER_MODE')
    register()
