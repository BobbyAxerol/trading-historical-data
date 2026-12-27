"""One ordinary-slot fixture -> full A1 controller, zero retries or publication."""
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_full as f, a1_meter as meter, n2_r1 as engine, a1_full_worker
from tools.okx_overnight.n02_tests import inspect,normal_slot
from tools.okx_overnight.n2_r2_measurement import actual_memory
from tools.okx_overnight.n204_offline_profile import validate
from tools.run_okx_nonbook_t1_20261112 import OUTPUT,S1,IMAGE,IDENTITY,LEASES,POLICY


def bootstrap(pin,mode):
    require(mode in {'fixture','full'} and isinstance(pin,str) and len(pin)==64
        and all(c in '0123456789abcdef' for c in pin),'FULL_A1_EXACT_BOOTSTRAP')
    return ['-I','-B','-c',
        "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.a1_full_worker import inside;"+f"inside({mode!r})"]


def host(admission=False):
    require(time.time()<f.DEADLINE-60 and sha(engine.MANIFEST)==f.MANIFEST
        and sha('/etc/primus-hmd-volume/policy.json')==POLICY
        and sha(IDENTITY)==f.c.IDENTITY_SHA
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==f.n.BOOT,
        'FULL_A1_FIXED_PUBLIC_AUTHORITY_VOLUME_BOOT')
    health=monitor_health(f.n.RUNTIME/'state/monitoring/discord_monitor.json',time.time())
    require(health['healthy'],'FULL_A1_MONITOR_HEALTH')
    mount=json.loads(subprocess.check_output(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','FULL_A1_ACTIVE_BINDINGS')
    return dict(monitor=health,mount=mount,host=f.old.host_admission(
        bulk=f.n.RUNTIME/'state/okx_historical',local=f.n.RUNTIME/'logs',headroom=admission))


def predecessors():
    files=[(engine.OLD_FAILURE,f.OLD_FAILURE_SHA),(f.R1/'completion.json',f.R1_COMPLETION_SHA),
        (f.R2/'final-audit.json',f.R2_FINAL_SHA),(f.R2/'measurement/result.json',f.R2_RESULT_SHA),
        (f.R2/'source.zip',f.R2_SOURCE_SHA)]
    require(all(sha(path)==pin for path,pin in files),'FULL_A1_ALL_OLD_RECEIPTS_UNCHANGED')
    old=json.loads(engine.OLD_FAILURE.read_bytes())['charged_resources']
    r1=json.loads((f.R1/'completion.json').read_bytes())
    r2=json.loads((f.R2/'final-audit.json').read_bytes())['resource_accounting']
    cpu=old['cpu_seconds_charged']+r1['cpu_seconds_charged']+r2['final_cpu_seconds_charged']
    reads=old['read_bytes_charged']+r1['read_bytes_charged']+r2['final_read_bytes_charged']
    require(abs(cpu-f.PRIOR_CPU)<0.000001 and reads==f.PRIOR_READ,'FULL_A1_NO_PRIOR_DEBIT_REFUND')
    alloc=meter.allocation_many([f.OLD_A1,f.R1,f.R2])
    alloc['output_bytes']=max(alloc['output_bytes'],old['output_bytes']+r1['output_bytes']+
        r2['observed_allocation']['output_bytes']+r2['output_allowance_bytes'])
    alloc['temp_bytes']=max(alloc['temp_bytes'],old['temp_bytes']+r1['temp_bytes']+
        r2['observed_allocation']['temp_bytes'])
    return dict(cpu_seconds=cpu,read_bytes=reads,allocations=alloc,
        receipts=[dict(path=str(path),sha256=pin) for path,pin in files])


def mounts(mode):
    common=[(f.RUN/'source.zip','/source.zip',False),(f.RUN/'activation.json','/activation.json',False),
        (engine.MANIFEST,'/manifest.json',False),(IDENTITY,'/identity.json',False),
        (Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
        (f.n.RUNTIME/'state/monitoring','/monitor',False),(f.n.RUNTIME/'logs','/local-check',False),
        (f.n.RUNTIME/'state/locks','/locks',True),
        *[(path,f'/lease-{i}.lock',True) for i,path in enumerate(LEASES)]]
    if mode=='fixture':
        return common+[(f.RUN/'fixture-registration.json','/registration.json',False),
            (f.RUN/'fixture','/out',True),(f.RUN/'fixture/_tmp','/worker-tmp',True)]
    return common+[(f.RUN,'/n',True),(f.BULK,'/a1',True),(f.BULK/'_tmp','/worker-tmp',True),
        (OUTPUT,'/t1',False),(S1,'/s1',False),(f.c.CAPTURE,'/capture',False),
        (f.R2,'/r2',False),(engine.INVENTORY,'/retained-inventory.json',False),
        (f.n.RUNTIME/'storage','/storage',False)]


def argv(pin,mode):
    cpus,memory=(1,2*f.GIB) if mode=='fixture' else (2,4*f.GIB)
    command=['sudo','-n','docker','run','-d','--pull','never','--name',
        'primus-hmd-okx-a1-full-20261114-'+mode,'--restart','no','--read-only','--network','none',
        '--cgroup-parent','primus-build.slice','--cap-drop','ALL','--security-opt','no-new-privileges',
        '--cpus',str(cpus),'--memory',str(memory),'--memory-swap',str(memory),'--pids-limit','128',
        '--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m',
        '--log-opt','max-file=1','-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1','-e','PRIMUS_N02_ATTEMPT=a1']
    for src,dst,writable in mounts(mode):
        command+=['--mount',f'type=bind,src={src.resolve()},dst={dst}'+('' if writable else ',readonly')]
    return command+['--entrypoint','python',IMAGE,*bootstrap(pin,mode)]


def verify_profile(actual,kernel,pin,mode,host_netns):
    profile=validate(actual,kernel,container_id=actual['Id'],command=bootstrap(pin,mode),
        host_netns=host_netns,resource_profile=(1,2*f.GIB) if mode=='fixture' else (2,4*f.GIB))
    expected={dst:(str(src.resolve()),rw) for src,dst,rw in mounts(mode)}
    observed={v['Destination']:(v['Source'],v['RW']) for v in actual['Mounts'] if v['Type']=='bind'}
    require(expected==observed,'FULL_A1_ACTUAL_EXACT_MOUNT_PROFILE')
    return profile


def clean(actual):
    state=actual['State']
    require(state['Status']=='exited' and state['ExitCode']==0 and not state['Error']
        and not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and actual['RestartCount']==0,'FULL_A1_ACTUAL_EXIT0_NOOOM_NO_RESTART')


def run():
    os.umask(0o027)
    require(os.getuid()==1000 and Path.cwd().resolve()==f.n.REPO
        and os.environ.get(f.APPROVAL_ENV)=='approved','FULL_A1_EXACT_OWNER_BOBBY_PROJECT')
    require(not f.RUN.exists(),'FULL_A1_SINGLE_ACTIVATION_ZERO_RETRY')
    normal_slot();admission=host(True);old=predecessors();actual_memory()
    approved=subprocess.check_output(['git','show',f.PROPOSAL_COMMIT+':'+f.PROPOSAL],timeout=15)
    require(hashlib.sha256(approved).hexdigest()==f.PROPOSAL_SHA,'FULL_A1_APPROVED_PROPOSAL_VERSION')
    source,pins=engine.source(context=f);pin=hashlib.sha256(source).hexdigest()
    require('tools/okx_overnight/a1_full_worker.py' in pins,'FULL_A1_DYNAMIC_ENTRYPOINT_IN_FROZEN_CLOSURE')
    require(all(pins[name]==json.loads((f.R2/'activation.json').read_bytes())['source_sha256'][name]
        for name in f.SEMANTIC_FILES),'FULL_A1_REUSE_UNCHANGED_MEASURED_PIPELINE')
    scope=meter.own_cgroup().name
    require(scope.startswith('primus-build-') and scope.endswith('.scope'),'FULL_A1_OWN_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',scope,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    f.RUN.mkdir(parents=True,mode=0o750);f.BULK.mkdir();(f.BULK/'_tmp').mkdir()
    activation=dict(packet=f.PACKET_ID,owner_reply=f.OWNER_REPLY,proposal_sha256=f.PROPOSAL_SHA,
        proposal_commit=f.PROPOSAL_COMMIT,started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,
        caps=f.A1_CAPS,manifest_sha256=f.MANIFEST,clock_domain=f.n.BOOT,max_starts=2,
        identity_sha256=sha(IDENTITY),source_zip_sha256=pin,source_sha256=pins,
        source_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        registered_epoch=time.time(),admission=admission,predecessor=old,
        prep_cpu_debit=f.PREP_CPU,prep_read_debit=f.PREP_READ,
        controller_cpu_reservation=f.CONTROLLER_CPU,controller_read_reservation=f.CONTROLLER_READ,
        prior_budgets_reset=False,network_requests=0,raw_deleted=0,consumer_released=False)
    f.validate_activation(activation,now=time.time())
    f.old.exclusive_json(f.RUN/'activation.json',activation)
    f.old.exclusive_bytes(f.RUN/'source.zip',source)
    f.old.exclusive_bytes(f.RUN/'n02-a1-source.zip',source)
    for name,digest in f.CLOSEOUT_PINS.items():
        path=f.OLD_CLOSEOUT/name;require(sha(path)==digest,'FULL_A1_F0_RECEIPT_PIN')
        f.old.exclusive_bytes(f.RUN/name,path.read_bytes())
    observed=json.loads((f.RUN/'f0-observed.json').read_bytes());clean(inspect(observed['container_id']))
    ready=f.c.readiness(json.loads((f.RUN/'f0-result.json').read_bytes()),observed)
    phase=dict(packet=f.PACKET_ID,phase_started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,
        predecessor_readiness_sha256=f.digest(ready))
    f.old.exclusive_json(f.RUN/'n02-activation.json',phase)
    cid=None;failure=None;workers=[];fixture=None;full=None;actual=None
    def stop_signal(*_):raise TimeoutError('FULL_A1_CONTROLLER_SIGNAL')
    signal.signal(signal.SIGTERM,stop_signal);signal.signal(signal.SIGALRM,stop_signal)
    signal.alarm(max(1,int(f.DEADLINE-time.time()-30)))
    try:
        for mode in ('fixture','full'):
            normal_slot();host(True);actual_memory()
            require(engine.source(context=f)[1]==pins,'FULL_A1_SAME_COMMITTED_TESTED_SOURCE')
            if mode=='fixture':
                destination=f.RUN/'fixture';destination.mkdir();(destination/'_tmp').mkdir()
                registration=dict(mode=mode,source_zip_sha256=pin,source_sha256=pins,
                    host_netns=os.readlink('/proc/self/ns/net'),cpu_debit=f.PREP_CPU,
                    read_debit=f.PREP_READ,output_debit=f.CONTROLLER_OUTPUT,worker_cpu_cap=300)
                f.old.exclusive_json(f.RUN/'fixture-registration.json',registration)
            else:
                require(fixture is not None and fixture['passed'] and fixture['skipped']==0,
                    'FULL_A1_REAL_FIXTURE_BEFORE_FULL')
                current=meter.allocation(f.RUN)
                registration=dict(packet=f.PACKET_ID,phase='N02',caps=f.A1_CAPS,attempt='a1',prior_attempts=[],
                    phase_started_epoch=f.STARTED,deadline_epoch=f.DEADLINE,
                    activation_sha256=f.digest(activation),phase_activation_sha256=f.digest(phase),
                    readiness=ready,closeout_pins=f.CLOSEOUT_PINS,manifest_sha256=f.MANIFEST,
                    identity_sha256=sha(IDENTITY),policy_sha256=POLICY,clock_domain=f.n.BOOT,
                    output_device=f.BULK.stat().st_dev,host_netns=os.readlink('/proc/self/ns/net'),
                    source_zip_sha256=pin,source_sha256=pins,
                    cpu_seconds_debit=math.ceil(f.PRIOR_CPU+f.PREP_CPU+f.CONTROLLER_CPU+
                        fixture['accounting']['cpu_seconds']+2),
                    read_bytes_debit=f.PRIOR_READ+f.PREP_READ+f.CONTROLLER_READ+
                        fixture['accounting']['read_bytes']+f.MIB,
                    retained_temp_bytes_debit=old['allocations']['temp_bytes']+current['temp_bytes']+64*f.MIB,
                    metadata_output_bytes_debit=old['allocations']['output_bytes']+current['output_bytes']+f.CONTROLLER_OUTPUT,
                    regression=dict(passed=True,skipped=0,tests_run=fixture['tests_run'],codec_versions=fixture['codecs']))
                f.validate_registration(registration,phase,activation,ready,now=time.time())
                f.old.exclusive_json(f.RUN/'n02-a1-registration.json',registration)
            command=argv(pin,mode)
            # Worker full takes its own five leases; do NOT keep them held in
            # this controller across docker start (would deadlock admission).
            with ExitStack() as stack:
                for path in [f.n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
                    handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
                f.old.exclusive_json(f.RUN/(mode+'-start.json'),dict(command=command,
                    started_epoch=time.time(),no_retry=True,start_number=1 if mode=='fixture' else 2))
            cid=subprocess.check_output(command,text=True,timeout=30).strip();workers.append(cid)
            f.old.exclusive_json(f.RUN/(mode+'-launch.json'),dict(container_id=cid))
            print(json.dumps(dict(status='STARTED',mode=mode,container_id=cid)),flush=True)
            begun=time.monotonic();last_host=0
            while True:
                actual=inspect(cid)
                if not actual['State']['Running']:break
                own=meter.process_measurement()
                require(own['process_tree_cpu_seconds']<f.CONTROLLER_CPU and
                    own['process_io']['rchar']<f.CONTROLLER_READ and time.time()<f.DEADLINE-60,
                    'FULL_A1_CONTROLLER_RESERVED_CPU_READ_CLOCK')
                normal_slot()
                if time.monotonic()-last_host>=30:host();last_host=time.monotonic()
                if mode=='fixture':require(time.monotonic()-begun<900,'FULL_A1_FIXTURE_WALL_CAP')
                else:
                    path=f.RUN/'full-kernel.json'
                    if path.exists():verify_profile(actual,json.loads(path.read_bytes()),pin,mode,registration['host_netns'])
                    progress=f.RUN/'n02-a1-progress.json'
                    if progress.exists():
                        value=json.loads(progress.read_bytes())
                        require(time.time()-progress.stat().st_mtime<120,'FULL_A1_FRESH_WORKER_PROGRESS')
                        f.old.exclusive_json(f.RUN/'full-first-progress.json',value) if not (f.RUN/'full-first-progress.json').exists() else None
                    else:require(time.monotonic()-begun<90,'FULL_A1_BOUNDED_BOOTSTRAP')
                time.sleep(10)
            f.old.exclusive_json(f.RUN/(mode+'-actual-terminal.json'),actual)
            logs=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=20)
            require(len(logs)<=f.MIB,'FULL_A1_BOUNDED_CONTAINER_LOG')
            f.old.exclusive_bytes(f.RUN/(mode+'-container.log'),logs)
            clean(actual)
            if mode=='fixture':
                fixture=json.loads((f.RUN/'fixture/result.json').read_bytes())
                require(fixture['passed'] and fixture['skipped']==0 and fixture['tests_run']>=76
                    and fixture['source_zip_sha256']==pin,'FULL_A1_ZERO_SKIP_MATCHING_FIXTURES')
                qualification=verify_profile(actual,fixture['kernel'],pin,mode,registration['host_netns'])
                f.old.exclusive_json(f.RUN/'fixture-qualification.json',dict(qualification,
                    result_sha256=sha(f.RUN/'fixture/result.json')))
            else:
                qualification=verify_profile(actual,json.loads((f.RUN/'full-kernel.json').read_bytes()),
                    pin,mode,registration['host_netns'])
                full=json.loads((f.RUN/'n02-a1-result.json').read_bytes())
                require(full['status']=='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'
                    and full['source_proof_verified'] and full['all248_raw_ledger_part_hashes_verified']
                    and full['acceptance']['source_rows']==145113167 and full['acceptance']['gap_buckets']==0
                    and not full['consumer_released'] and full['network_requests']==full['raw_deleted']==0,
                    'FULL_A1_ACTUAL_COMPLETE_REPORT_REQUIRED')
                f.old.exclusive_json(f.RUN/'full-qualification.json',dict(qualification,
                    result_sha256=sha(f.RUN/'n02-a1-result.json')))
            cid=None
        host();require(engine.source(context=f)[1]==pins,'FULL_A1_FROZEN_SOURCE_AFTER')
    except Exception as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:240])
        if cid:
            subprocess.run(['sudo','-n','docker','stop','--time','10',cid],check=False,timeout=25)
    finally:
        signal.alarm(0)
        if fixture is None and (f.RUN/'fixture/result.json').exists():
            fixture=json.loads((f.RUN/'fixture/result.json').read_bytes())
        charged_cpu=f.PRIOR_CPU+f.PREP_CPU+f.CONTROLLER_CPU
        charged_read=f.PRIOR_READ+f.PREP_READ+f.CONTROLLER_READ
        if fixture is not None:
            charged_cpu+=math.ceil(fixture['accounting']['cpu_seconds'])+2
            charged_read+=fixture['accounting']['read_bytes']+f.MIB
        elif (f.RUN/'fixture-start.json').exists():
            charged_cpu+=300;charged_read+=16*f.GIB
        if (f.RUN/'full-start.json').exists():
            measured=None
            for path in (f.RUN/'n02-a1-result.json',f.RUN/'n02-a1-failure.json',f.RUN/'n02-a1-progress.json'):
                if path.exists():
                    document=json.loads(path.read_bytes())
                    candidate=document.get('charged_resources',document)
                    if 'cpu_seconds_charged' in candidate:measured=candidate;break
            # Missing measurements consume, not refund, the remaining grant.
            charged_cpu=max(charged_cpu,measured['cpu_seconds_charged'] if measured else f.A1_CAPS['cpu_seconds'])
            charged_read=max(charged_read,measured['read_bytes_charged'] if measured else f.A1_CAPS['read_bytes'])
        allocated=meter.allocation(f.RUN)
        temporary=old['allocations']['temp_bytes']+allocated['temp_bytes']
        output=old['allocations']['output_bytes']+allocated['output_bytes']
        within=(charged_cpu<=110000 and charged_read<=256*f.GIB and temporary<=128*f.GIB
            and output<=24*f.GIB and time.time()<=f.DEADLINE)
        final=dict(status='FULL_A1_COMPLETE_PRIVATE_NOT_PUBLISHED' if failure is None and full and within else 'FULL_A1_STOP_RETAINED_NO_RETRY',
            failure=failure,container_ids=workers,deadline_epoch=f.DEADLINE,finished_epoch=time.time(),
            source_zip_sha256=pin,controller=meter.process_measurement(),allocation=allocated,
            cpu_seconds_charged=charged_cpu,read_bytes_charged=charged_read,
            temp_bytes=temporary,output_bytes=output,within_caps=within,
            predecessor_cpu_seconds=f.PRIOR_CPU,predecessor_read_bytes=f.PRIOR_READ,
            consumer_released=False,raw_deleted=0,network_requests=0,prior_budgets_reset=False)
        f.old.exclusive_json(f.RUN/'completion.json',final)
        print(json.dumps(dict(status=final['status'],failure=failure)),flush=True)
    return 0 if failure is None and full and within else 1


if __name__=='__main__':raise SystemExit(run())
