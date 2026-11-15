"""One fixed-budget coordinator: fixtures -> genuine full A1 -> publication.

Only the approved COMPLETE successor. No fetch/build/install/timer/deletion.
No restart of a full worker, no mutable source injection into an active run.
"""
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time
import zipfile

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha, sync_dir
from storage_manifest import write_release_manifest
from tools.okx_overnight import a1_complete as p, a1_complete_publish as pub, a1_meter as meter
from tools.okx_overnight import a1_complete_worker  # explicit AST/frozen closure
from tools.okx_overnight import n02_bundle, n03_acl as acl, n03_worker, n03_contract
from tools.okx_overnight import dr3_release_handoff as older
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_tests import normal_slot, inspect
from tools.okx_overnight.n204_offline_profile import validate
from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, S1, IDENTITY, LEASES


def source():
    roots=[p.ENTRY_MODULE.replace('.','/')+'.py',
        *[name.replace('.','/')+'.py' for name in (*p.TESTS,*p.READER_TESTS)],
        'primus/historical_market_data/__init__.py','data_loader.py']
    return n02_bundle.pack(n02_bundle.closure(p.REPO,roots))


def checked_json(path, maximum=4*p.MIB):
    path=Path(path); require(path.resolve()==path and not path.is_symlink()
        and 0<path.stat().st_size<=maximum,'COMPLETE_BOUNDED_PHYSICAL_CONTROL_JSON')
    before=path.stat(); raw=path.read_bytes(); after=path.stat()
    require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)==
        (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns),
        'COMPLETE_CONTROL_METADATA_UNCHANGED')
    from tools.okx_overnight.v06_audit_runtime import control_json
    return control_json(raw)


def host(reg=None, *, expected=p.MANIFEST):
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==p.REPO,
        'COMPLETE_EXACT_BOBBY_PROJECT')
    require(sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')==expected,
        'COMPLETE_NO_SILENT_MANIFEST_REPIN')
    mount=json.loads(subprocess.check_output(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','COMPLETE_EXACT_MOUNT_GUARD')
    require(monitor_health(p.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
        'COMPLETE_FRESH_OPERATIONAL_MONITOR')
    floors=host_admission(bulk=p.ROOT,local=p.RUNTIME/'logs',headroom=False)
    if reg:
        require(sha(IDENTITY)==reg['identity_sha256']
            and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id'],
            'COMPLETE_REGISTERED_POLICY_UUID_BOOT')
    return dict(mount=mount,floors=floors)


def old_holders():
    actuals=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',*older.PIN_HOLDERS],timeout=20))
    require(len(json.dumps(actuals))<=p.MIB,'COMPLETE_BOUNDED_OLD_EXACT_INSPECTIONS')
    require(not older.manifest_pin_holders(actuals)['running_container_ids'],
        'COMPLETE_WAIT_ALL_PREDECESSORS_TERMINAL')
    return actuals


def bootstrap(pin,mode):
    require(mode in ('fixture','full') and len(pin)==64,'COMPLETE_EXACT_BOOTSTRAP')
    code=("import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        f"from tools.okx_overnight.a1_complete_worker import inside;inside({mode!r})")
    return ['-I','-B','-c',code]


def bindings(mode):
    run=p.physical(p.RUN)
    return [(run/'source.zip','/source.zip',False),(run/'registration.json','/registration.json',False),
        (run/mode,'/out',True),(run/mode/'_tmp','/worker-tmp',True),
        (p.physical(p.OLD),'/old',False),(p.physical(p.DR1),'/dr1',False),
        (p.physical(p.DR2),'/dr2',False),(OUTPUT.resolve(),'/t1',False),(S1.resolve(),'/s1',False),
        ((p.RUNTIME/'storage').resolve(),'/storage',False),
        ((p.RUNTIME/'storage/_primus_metadata/release_manifest.json').resolve(),'/manifest.json',False),
        (IDENTITY,'/identity.json',False),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
        ((p.RUNTIME/'state/monitoring').resolve(),'/monitor',False),((p.RUNTIME/'logs').resolve(),'/local-check',False)]


def argv(reg,mode):
    command=['sudo','-n','docker','run','-d','--pull','never','--name',p.NAME+'-'+mode,
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory',str(4*p.GIB),
        '--memory-swap',str(4*p.GIB),'--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=1',
        '-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1']
    for src,dst,rw in bindings(mode):
        command+=['--mount',f'type=bind,src={src},dst={dst}'+('' if rw else ',readonly')]
    return command+['--entrypoint','python',IMAGE,*bootstrap(reg['source_zip_sha256'],mode)]


def register():
    """Small source/metadata preparation; activation once, finite queued unit."""
    resource.setrlimit(resource.RLIMIT_AS,(p.GIB,p.GIB))
    resource.setrlimit(resource.RLIMIT_CPU,(500,600))
    require(not p.RUN.exists(),'COMPLETE_NO_SECOND_ACTIVATION')
    admitted=host(); previous=old_holders(); model=p.cost.report(); p.admission(model,now=time.time())
    raw,pins=source(); committed=committed_source(p.REPO,raw,pins)
    config=checked_json(p.SOURCE_PACKET)
    require(config==dict(policy=p.policy(),source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        source_members=len(pins)), 'COMPLETE_SEPARATE_EXACT_COMMITTED_CONFIG')
    require(subprocess.check_output(['git','show','HEAD:configs/'+p.SOURCE_PACKET.name])==p.SOURCE_PACKET.read_bytes(),
        'COMPLETE_CONFIG_COMMITTED_BEFORE_ACTIVATION')
    # Use the actual fixed ID from the original validated reuse context.
    from tools.okx_overnight.a1_s1_reuse import prior as reuse_prior
    dr2=inspect(reuse_prior.CONTAINER_ID)
    reader=pub.freeze_reader(p.PHYSICAL/'storage',checked_json(
        (p.RUNTIME/'storage/_primus_metadata/release_manifest.json').resolve()),guard=lambda:None,charge=lambda n:None)
    run=p.physical(p.RUN); run.mkdir(parents=True,mode=0o750)
    for name in ('source','fixture/_tmp','full/_tmp','publication/_tmp'):
        (run/name).mkdir(parents=True,mode=0o750)
    reg=dict(policy=p.policy(),source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,
        committed_source=committed,source_config_sha256=sha(p.SOURCE_PACKET),model=model,
        registered_epoch=time.time(),identity_sha256=sha(IDENTITY),
        policy_sha256=sha('/etc/primus-hmd-volume/policy.json'),
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),host_netns=os.readlink('/proc/self/ns/net'),
        output_device=run.stat().st_dev,dr2_actual=dr2,published_reader=reader,users=pub.users(),
        admission=admitted,consumer_released=False,network_requests=0,raw_deleted=0)
    exclusive_bytes(run/'source.zip',raw); exclusive_json(run/'registration.json',reg)
    exclusive_bytes(run/'source-config.json',p.SOURCE_PACKET.read_bytes())
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        for name in archive.namelist():
            target=run/'source'/name;target.parent.mkdir(parents=True,exist_ok=True,mode=0o750)
            exclusive_bytes(target,archive.read(name))
    code="import sys;sys.path.insert(0,"+repr(str(run/'source'))+");from tools.okx_overnight.a1_complete_control import run;run()"
    command=['sudo','-n','systemd-run','--unit='+p.NAME,'--uid=1000','--gid=1000',
        '--working-directory='+str(p.REPO),'--property=Slice=primus-build.slice',
        '--property=CPUQuota=25%','--property=MemoryMax=256M','--property=MemorySwapMax=0',
        '--property=TasksMax=64','--property=RuntimeMaxSec='+str(int(p.DEADLINE-time.time())),
        '--property=TimeoutStopSec=45','--property=KillMode=control-group','--property=Restart=no',
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1','--setenv=OMP_NUM_THREADS=1',
        '/usr/local/bin/primus-build','--wait','--','/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(run/'controller-start.json',dict(command=command,started_epoch=time.time()))
    subprocess.run(command,check=True,timeout=20)
    print(json.dumps(dict(status='COMPLETE_CONTROLLER_REGISTERED_WAIT_NORMAL_SLOT',unit=p.NAME+'.service',
        run=str(run),deadline_epoch=p.DEADLINE,worker_started=False)))


def run():
    run=p.physical(p.RUN);reg=checked_json(run/'registration.json')
    require(reg['policy']==p.policy(),'COMPLETE_REGISTERED_FIXED_POLICY')
    normal_slot(); host(reg); p.admission(reg['model'],now=time.time())
    own=meter.own_cgroup();require(own.name.startswith('primus-build-') and own.name.endswith('.scope'),
        'COMPLETE_ORDINARY_OWN_BUILD_SLOT')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=20)
    require({k:(own/k).read_text().strip() for k in ('cpu.max','memory.max','memory.swap.max','pids.max')}==
        {'cpu.max':'25000 100000','memory.max':str(256*p.MIB),'memory.swap.max':'0','pids.max':'64'},
        'COMPLETE_ACTUAL_LIGHT_CONTROLLER_PROFILE')
    require(sha(run/'source.zip')==reg['source_zip_sha256'] and all(
        sha(run/'source'/name)==pin for name,pin in reg['source_sha256'].items()),'COMPLETE_FROZEN_CLOSURE_BEFORE_START')
    cpu_start=meter.process_measurement()['process_tree_cpu_seconds']; last_host=last_alloc=0
    full_starts=0; container_starts=0; logical=0; allocation={}; expected=p.MANIFEST
    failure=None; cid=None; result=None
    def guard(force=False):
        nonlocal last_host,last_alloc,allocation
        normal_slot();now=time.monotonic()
        if force or now-last_host>60:host(reg,expected=expected);last_host=now
        facts=meter.process_measurement()
        require(time.time()<p.DEADLINE-60 and facts['process_tree_cpu_seconds']-cpu_start<p.CONTROL_CPU
            and facts['process_io']['rchar']+logical<p.CONTROL_READ,'COMPLETE_CONTROLLER_SAME_CLOCK_CPU_READ')
        if force or now-last_alloc>60:
            allocation=meter.allocation(run);last_alloc=now
        require(allocation['temp_bytes']<=p.CAPS['temp_bytes']
            and allocation['output_bytes']<=p.CAPS['output_bytes'],'COMPLETE_ALL_RETAINED_NEW_DISK_CAPS')
        atomic_json(run/'progress.json',dict(status='COMPLETE_CONTROLLER_ACTIVE',updated_epoch=time.time(),
            container_starts=container_starts,full_starts=full_starts,allocated=allocation,
            controller=facts,consumer_released=expected!=p.MANIFEST))
    def charge(n):
        nonlocal logical
        require(type(n) is int and n>=0,'COMPLETE_CONTROLLER_INTEGER_CHARGE');logical+=n;guard()
    def stopped(*_):raise TimeoutError('COMPLETE_CONTROLLER_SIGNAL_OR_DEADLINE')
    signal.signal(signal.SIGTERM,stopped);signal.signal(signal.SIGALRM,stopped)
    signal.alarm(max(1,int(p.DEADLINE-time.time()-30)))
    resource.setrlimit(resource.RLIMIT_CPU,(p.CONTROL_CPU-30,p.CONTROL_CPU))
    try:
        with ExitStack() as stack:
            # Never retain a partial lock set while waiting for another job.
            while True:
                pending=ExitStack()
                try:
                    for path in (p.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                        handle=pending.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:
                    pending.close();guard();p.admission(reg['model'],now=time.time());time.sleep(10)
                else:
                    stack.enter_context(pending);break
            old_holders();guard(True)
            for mode in ('fixture','full'):
                from tools.okx_overnight.n2_r2_measurement import actual_memory
                actual_memory()
                require(not (run/(mode+'-start.json')).exists(),'COMPLETE_NO_CONSUMED_START_RETRY')
                if mode=='full':require(full_starts==0,'COMPLETE_ONE_FULL_ONLY');full_starts+=1
                container_starts+=1;require(container_starts<=5,'COMPLETE_TOTAL_START_CAP')
                command=argv(reg,mode);exclusive_json(run/(mode+'-start.json'),dict(command=command,started_epoch=time.time()))
                cid=subprocess.check_output(command,text=True,timeout=30).strip()
                exclusive_json(run/(mode+'-launch.json'),dict(container_id=cid))
                begun=time.monotonic();qualified=False
                while True:
                    actual=inspect(cid)
                    if not actual['State']['Running']:break
                    guard()
                    if (run/mode/'kernel.json').exists() and not qualified:
                        checked=validate(actual,checked_json(run/mode/'kernel.json'),container_id=cid,
                            command=bootstrap(reg['source_zip_sha256'],mode),host_netns=reg['host_netns'],resource_profile=(2,4*p.GIB))
                        require({v['Destination']:(v['Source'],v['RW']) for v in actual['Mounts'] if v['Type']=='bind'}==
                            {dst:(str(src),rw) for src,dst,rw in bindings(mode)},'COMPLETE_ACTUAL_EXACT_RO_INPUT_MOUNTS')
                        atomic_json(run/mode/'profile.json',dict(passed=True,profile=checked,source_zip_sha256=reg['source_zip_sha256']))
                        qualified=True
                    require(qualified or time.monotonic()-begun<60,'COMPLETE_BOUNDED_BOOTSTRAP')
                    if qualified and (run/mode/'progress.json').exists():
                        require(time.time()-(run/mode/'progress.json').stat().st_mtime<120,'COMPLETE_FRESH_WORKER_HEARTBEAT')
                    time.sleep(1 if not qualified else 30)
                exclusive_json(run/(mode+'-actual-terminal.json'),actual)
                state=actual['State'];terminal=checked_json(run/mode/'terminal.json')
                require(qualified and state['Status']=='exited' and state['ExitCode']==0 and state['Pid']==0
                    and not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
                    and not state.get('Error') and actual['RestartCount']==0 and terminal['failure'] is None
                    and terminal['source_zip_sha256']==reg['source_zip_sha256'], 'COMPLETE_ACTUAL_CLEAN_SETTLEMENT')
                if mode=='fixture':
                    require(terminal['status']=='A1_COMPLETE_FIXTURES_PASS'
                        and terminal['result']['skipped']==0,'COMPLETE_FIXTURE_GATE')
                else:p.accepted(terminal)
                exclusive_json(run/(mode+'-completion.json'),dict(status='COMPLETE_FULL_ACTUALLY_SETTLED_PASS' if mode=='full'
                    else 'COMPLETE_FIXTURE_ACTUALLY_SETTLED_PASS',container_id=cid,terminal_sha256=sha(run/mode/'terminal.json'),
                    actual_sha256=sha(run/(mode+'-actual-terminal.json')),source_zip_sha256=reg['source_zip_sha256'],
                    finished_epoch=time.time(),full_starts=full_starts,old_costs=p.PRIOR,budgets_reset=False))
                p.next_stage(mode,passed=True,full_starts=full_starts);cid=None
            guard(True)
            # Publication gets no implicit retry/full restart. All source was
            # frozen before full A1, including reader and user-probe context.
            def manifest_committed(pin):
                nonlocal expected
                expected=pin
            result=publication(reg,guard=guard,charge=charge,stack=stack,manifest_committed=manifest_committed)
            expected=result['manifest_sha256'];guard(True)
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:400])
        if cid:
            actual=inspect(cid)
            if actual['State']['Running']:
                subprocess.run(['sudo','-n','docker','stop','--time','30',cid],timeout=45,check=False)
    finally:
        signal.alarm(0)
        full_terminal=checked_json(run/'full/terminal.json') if (run/'full/terminal.json').exists() else None
        new_cpu=p.PREP_CPU+p.FIXTURE_CPU+p.CONTROL_CPU+p.PUBLICATION_CPU
        new_read=p.PREP_READ+p.FIXTURE_READ+p.CONTROL_READ+p.PUBLICATION_READ
        if full_starts:
            new_cpu+=p.WORKER_CPU if full_terminal is None else full_terminal['cpu_seconds_charged']
            new_read+=p.WORKER_CAPS['read_bytes'] if full_terminal is None else full_terminal['read_bytes_charged']
        atomic_json(run/'completion.json',dict(status='COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS' if failure is None
            else 'COMPLETE_STOP_RETAINED',failure=failure,result=result,full_starts=full_starts,
            container_starts=container_starts,finished_epoch=time.time(),old_costs=p.PRIOR,
            conservative_prep_cpu=p.PREP_CPU,conservative_fixture_cpu=p.FIXTURE_CPU,
            conservative_control_cpu=p.CONTROL_CPU,conservative_publication_cpu=p.PUBLICATION_CPU,
            full_worker=full_terminal,new_cpu_debit=new_cpu,new_read_debit=new_read,
            cumulative_cpu_debit=p.PRIOR['cpu_seconds']+new_cpu,
            debit_basis='RESERVATIONS_PLUS_ACTUAL_FULL_OR_FULL_ALLOWANCE_IF_NO_TERMINAL',
            controller=meter.process_measurement(),prior_budgets_reset=False,consumer_released=failure is None,
            network_requests=0,raw_deleted=0))
    if failure:raise SystemExit(1)


def publication(reg,*,guard,charge,stack,manifest_committed):
    """Finite native package + two real-user shadows + one-dataset CAS + smoke."""
    run=p.physical(p.RUN); public=p.PHYSICAL/'storage'/pub.PREFIX
    require(not public.exists(),'COMPLETE_NO_PUBLIC_PREFIX_OVERWRITE')
    for command in n03_contract.slice_commands(execution_profile=pub.PROFILE):
        subprocess.run(command,check=True,capture_output=True,timeout=20)
    phase=Path('/sys/fs/cgroup/primus.slice/primus-build.slice/'+pub.SLICE)
    require('populated 0' in (phase/'cgroup.events').read_text(),'COMPLETE_EMPTY_PUBLICATION_SLICE')
    phase_start=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    pubreg=dict(reg,full_terminal_sha256=sha(run/'full/terminal.json'),
        full_completion_sha256=sha(run/'full-completion.json'))
    exclusive_json(run/'publication/registration.json',pubreg)
    source=run/'source';code="import sys;sys.path.insert(0,"+repr(str(source))+");from tools.okx_overnight.a1_complete_publish import inside;inside()"
    def owned(command,name):
        guard(True);exclusive_json(run/'publication'/(name+'-start.json'),dict(argv=command,started_epoch=time.time()))
        with (run/'publication'/(name+'.log')).open('xb') as log:
            process=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
            try:
                while process.poll() is None:
                    guard();cpu=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-phase_start
                    require(cpu<p.PUBLICATION_CPU-60,'COMPLETE_ALL_PUBLICATION_NATIVE_CPU')
                    require(log.tell()<=4*p.MIB,'COMPLETE_PUBLICATION_LOG_CAP');time.sleep(2)
                require(process.returncode==0,'COMPLETE_NATIVE_UNIT_FAILED_RETAINED')
            finally:
                if process.poll() is None:
                    subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=20,check=False)
                    process.wait(timeout=15)
        guard(True)
        return (run/'publication'/(name+'.log')).read_bytes()
    owned(pub.native_argv(code,pubreg),pub.NAME+'package')
    prepared=checked_json(run/'publication/prepared.json')
    require(prepared['status']=='COMPLETE_PRIVATE_PACKAGE_PASS','COMPLETE_PRIVATE_PACKAGE_GATE')
    working=run/'publication/work/shadow';value=prepared['candidate']
    require(prepared['post_acl_verification']['parts']==value['parts'],
        'COMPLETE_CHILD_FULL_POST_ACL_HASH_RECEIPT')
    lock=stack.enter_context((p.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);old_holders();guard(True)
    parent=p.PHYSICAL/'storage/crypto/okx'
    for name in ('nonbook_history','version=v1'):
        parent/=name
        if not parent.exists():parent.mkdir(mode=0o750)
        acl.grant_read(parent,guard=guard)
    require(parent==public.parent and not public.exists(),'COMPLETE_SAME_VOLUME_NEW_PREFIX')
    os.rename(working/pub.PREFIX,public);sync_dir(parent)
    # Real-user pre-CAS reader uses a PUBLIC immutable shadow root, never
    # private state nor monkeypatched compatibility. Payloads remain same inode.
    shadowroot=public/'_reader_shadow';shadowroot.mkdir(mode=0o750)
    nested=shadowroot/pub.PREFIX;nested.mkdir(parents=True,mode=0o750)
    for item in public.iterdir():
        if item.is_file():os.link(item,nested/item.name,follow_symlinks=False)
    proposed=checked_json(run/'publication/work/proposed-manifest.json')
    write_release_manifest(shadowroot,proposed)
    for directory,folders,files in os.walk(shadowroot):
        acl.grant_read(Path(directory),guard=guard)
        # Payload nodes already have verified access ACLs from the package
        # child. Hardlinks share them; only the NEW shadow manifest needs ACL.
        for name in files:
            if name=='release_manifest.json':acl.grant_read(Path(directory)/name,guard=guard)
    identities=pub.users();require(identities==reg['users'],'COMPLETE_SAME_NATIVE_USER_IDENTITIES')
    probe_source=(source/'tools/okx_overnight/n03_probe.py').read_bytes();probes={}
    for mode in ('acl','endpoint'):
        if mode=='endpoint':
            old_holders();guard(True)
            before=checked_json((p.RUNTIME/'storage/_primus_metadata/release_manifest.json').resolve())
            target=pub.projection.additive_manifest(before,snapshot_reference=prepared['snapshot_reference'],
                catalogue_reference=prepared['catalogue_reference'],wheel=prepared['wheel'],stamp=proposed['updated_at'])
            require(target==proposed and sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')==p.MANIFEST,
                'COMPLETE_EXACT_ONE_DATASET_CAS')
            write_release_manifest(p.RUNTIME/'storage',proposed)
            manifest_committed(sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json'))
            atomic_json(run/'publication/cas.json',dict(previous_sha256=p.MANIFEST,
                manifest_sha256=sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')))
        for user in ('bobby','thanhvuong'):
            logical_public=p.RUNTIME/'storage'/pub.PREFIX
            params=dict(mode=mode,username=user,uid=identities[user]['uid'],deadline_epoch=p.DEADLINE,
                artifact=str(p.RUNTIME/'storage'/prepared['wheel']['path']),artifact_sha256=prepared['wheel']['sha256'],
                snapshot_sha256=prepared['snapshot_reference']['sha256'],cases=prepared['cases'],
                public_files=[str(logical_public/name) for name in (Path(prepared['wheel']['path']).name,
                    'release.json','index.sqlite','part-00000001.parquet','qualification.json','snapshots.jsonl')]
                    +[str(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')],
                public_directories=[str(p.RUNTIME/'storage'),str(p.RUNTIME/'storage/_primus_metadata'),str(logical_public)])
            if mode=='acl':params['shadow_root']=str(logical_public/'_reader_shadow')
            command=n03_contract.native_probe_argv(params,probe_source,
                source_sha256=reg['source_sha256']['tools/okx_overnight/n03_probe.py'],attempt='p1',
                gid=identities[user]['gid'],groups=identities[user]['groups'],wall_seconds=120,execution_profile=pub.PROFILE)
            raw=owned(command,pub.NAME+mode+'-'+user)
            report=json.loads(raw.splitlines()[-1]);require(report['status']=='ACTUAL_A1_COMPLETE_USER_PROBE_PASS_NOT_PUBLICATION'
                and len(report['queries'])==len(prepared['cases']) and report['username']==user,
                'COMPLETE_ACTUAL_SHADOW_OR_POST_CAS_USER_QUERY')
            exclusive_json(run/'publication'/(mode+'-'+user+'-receipt.json'),report);probes[mode+'-'+user]=report
    return dict(manifest_sha256=sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json'),
        snapshot_reference=prepared['snapshot_reference'],reader_artifact=prepared['wheel'],probes=probes,
        consumer_released=True,source_proof_verified=True,old_costs=p.PRIOR)


if __name__=='__main__':
    require(sys.argv[1:]==['--register-approved'],'COMPLETE_ONLY_OWNER_APPROVED_REGISTRATION')
    register()
