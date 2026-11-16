"""ONE finite F2 controller, normal Bobby build slot, no automatic retry.

Ordered source/native/whole-original -> actual clean Docker terminal -> exact
wheel/package -> BOTH real-user shadows -> one-dataset CAS -> BOTH post probes.
No provider IO, new image, old worker retry, raw deletion or environment edit.
An actual live A1 is WAIT BEFORE registration/reservation/start, never repinned.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import pwd
import resource
import signal
import sqlite3
import subprocess
import time
import unittest
import zipfile

from collectors.okx.core30 import monitor_health
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from collectors.okx.snapshot_catalog import project_advance
from loaders.okx_venue import OHLCV_ID,CONTRACT
from storage_manifest import read_release_manifest,write_release_manifest
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_direction_a as direction
from tools.okx_overnight import f_finish_f2_admission as admission,f_finish_f2_stage as stage
from tools.okx_overnight import f_finish_f2_runtime as runtime,f_finish_f2_release as release
from tools.okx_overnight import f_finish_f2_probe as probe,f_finish_f2_package as package,f_finish_f2_publish as publication
from tools.okx_overnight import a1_meter as meter,v06_audit_runtime as v06
from tools.okx_overnight.authority import exclusive_json,exclusive_bytes,host_admission
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import IMAGE,IDENTITY,LEASES

MIB,GIB=1024**2,1024**3
CONFIG=a.REPO/'configs'/direction.CONFIG_NAME
CONTROL_CAPS=dict(cpu_seconds=600,read_bytes=512*MIB,output_bytes=16*MIB)
RESERVATION=f.costs(cpu_millis=(stage.CAPS['cpu_seconds']+publication.CAPS['publication_cpu_seconds']+600)*1000,
    read_bytes=stage.CAPS['read_bytes']+publication.READ_CAP+CONTROL_CAPS['read_bytes'],
    output_bytes=stage.CAPS['output_bytes']+publication.CAPS['publication_output_bytes']+CONTROL_CAPS['output_bytes'])
POLICY=Path('/etc/primus-hmd-volume/policy.json')
MINUTE_PIN=dict(identity=[2048,29687883,8869806080,1794678922637653069,1794678922637653069],
    sha256='2067f5a0539ed1e459d6ba4552b0a12e1ecc8972e20909a992bfc81e6ad46670')
AUDIT_SHA='1005640e2458f145ca1581b8a33c1cb9d2da95836444ec52145aeb3c296cec10'


def source():
    readers=['data_loader.py','storage_manifest.py']+[path.relative_to(a.REPO).as_posix()
        for folder in ('loaders','primus') for path in sorted((a.REPO/folder).rglob('*.py'))]
    roots=[*readers,'tools/okx_overnight/f_finish_f2_control.py',
        'tests/test_okx_finish_direction_a.py',
        *[name.replace('.','/')+'.py' for name in (*stage.TESTS,*package.READER_TESTS)]]
    return pack(closure(a.REPO,roots))


def test_count():
    suite=unittest.defaultTestLoader.loadTestsFromNames(stage.TESTS)
    def cases(value):
        if isinstance(value,unittest.TestSuite):
            for item in value:yield from cases(item)
        else:yield value
    values=list(cases(suite))
    require(values and all(type(value).__name__!='_FailedTest' for value in values),
        'F2_CONTROL_ALL_MATCHING_TEST_MODULES_LOAD_WITHOUT_FAILURE')
    return len(values)


def candidate_config():
    raw,pins=source()
    return dict(schema='HMD_FINISH_F2_EXECUTION_V1',f_deadline_epoch=f.DEADLINE,
        direction_a_document_sha256=sha(a.REPO/direction.DOCUMENT),
        f_policy_sha256=f.policy_sha(),f_activation_sha256=sha(a.RUN/'activation.json'),
        baseline_manifest_sha256=direction.baseline.PIN,original_f_baseline_sha256=f.BASELINE,
        baseline_amendment_sha256=sha(a.REPO/direction.baseline.DOCUMENT),
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        source_sha256=pins,worker_tests=stage.TESTS,native_test_count=test_count(),
        native_package_tests=list(package.READER_TESTS),worker_caps=stage.CAPS,
        qualification_caps=stage.q.CAPS,publication_caps=publication.CAPS,controller_caps=CONTROL_CAPS,
        reservation=RESERVATION,original_input_sha256=v06.INPUT_PINS,minute_database_pin=MINUTE_PIN,
        prior_windows_sha256=sha(runtime.PRIOR/'windows.jsonl'),
        source_r2_result_sha256=AUDIT_SHA,max_new_data_worker_starts=1,auto_retry=False,
        image=IMAGE,provider_requests=0,raw_delete=False,updater=False)


def checked_config():
    expected=candidate_config();raw=a.read(CONFIG);config=json.loads(raw)
    require(f.encoded(config)==f.encoded(expected),'F2_CONTROL_EXACT_SEPARATELY_COMMITTED_CONFIG')
    committed_source(a.REPO,*source())
    # Configuration is separate from the functional Python closure, but must
    # itself already be committed. No dirty whole-worktree assertion.
    stored=subprocess.check_output(['git','show','HEAD:'+CONFIG.relative_to(a.REPO).as_posix()],
        cwd=a.REPO,timeout=20,stderr=subprocess.DEVNULL)
    require(stored==raw,'F2_CONTROL_CONFIGURATION_COMMITTED_BYTES')
    return config


def users():
    result={}
    for name,uid in (('bobby',1000),('thanhvuong',1001)):
        value=pwd.getpwnam(name);groups=sorted(set(os.getgrouplist(name,value.pw_gid)))
        require(value.pw_uid==value.pw_gid==uid and value.pw_dir=='/home/'+name
            and uid in groups and (name!='thanhvuong' or 996 in groups),
            'F2_CONTROL_EXISTING_EXACT_USER_IDENTITIES')
        result[name]=dict(uid=uid,gid=uid,groups=groups)
    return result


def inspect(cid):
    f.digest(cid)
    for attempt in range(3):
        try:
            raw=subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=20)
            break
        except (subprocess.TimeoutExpired,subprocess.CalledProcessError):
            if attempt==2:raise
            time.sleep(1)
    require(0<len(raw)<=2*MIB,'F2_CONTROL_ACTUAL_INSPECT_BOUND')
    values=json.loads(raw);require(len(values)==1 and values[0]['Id']==cid,'F2_CONTROL_ACTUAL_EXACT_ID')
    return values[0]


def clean_prior():
    """Actual A1 and V06; no old audit receipt grants a fresh source write."""
    actual=inspect(a.A1_CID)
    raw=subprocess.check_output(['sudo','-n','systemctl','show',a.A1_UNIT,'-p','MainPID','-p','ActiveState',
        '-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,timeout=20)
    unit=dict(line.split('=',1) for line in raw.splitlines())
    if actual['State'].get('ExitCode')==1:
        completion,full=direction.receipts()
        direction.retained_actual(actual['State'],unit,completion,full)
        require(actual['RestartCount']==0,'F2_CONTROL_RETAINED_A1_NO_RESTART')
    else:
        require(unit==dict(MainPID='0',ActiveState='inactive',SubState='dead',Result='success',ExecMainStatus='0')
        and actual['State']['Status']=='exited' and not actual['State']['Running']
        and actual['State']['ExitCode']==0 and actual['RestartCount']==0
        and not any(actual['State'][key] for key in ('OOMKilled','Dead','Paused','Restarting')),
            'F2_CONTROL_A1_ACTUAL_CLEAN_NOT_ONLY_COMPLETION_FILE')
    from tools import run_okx_venue_v06_20261114 as launch
    writer=inspect(v06.WRITER);old=json.loads(a.read(v06.INPUT/'attempt-3/registration.json'))
    require(sha(v06.INPUT/'attempt-3/registration.json')==v06.INPUT_PINS['attempt-3/registration.json'],
        'F2_CONTROL_ORIGINAL_WRITER_REGISTRATION_SHA')
    launch.verify_profile(writer,old['source_zip_sha256'],control=v06.INPUT/'attempt-3',attempt=3,settled_recovery=True)
    require(writer['State']['Status']=='exited' and writer['State']['ExitCode']==0
        and writer['State']['Pid']==0 and writer['RestartCount']==0
        and not any(writer['State'][key] for key in ('Running','OOMKilled','Dead','Paused','Restarting')),
        'F2_CONTROL_ACTUAL_SOURCE_WRITER_CLEAN_TERMINAL')
    return dict(actual_a1_terminal=True,actual_source_writer_terminal=True)


def controller_costs(*,started,now,cpu,rchar,logical):
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in (started,now,cpu,rchar,logical))
        and f.ACTIVATED<=started<=now<f.DEADLINE-120 and cpu<CONTROL_CAPS['cpu_seconds']-30
        and rchar+logical<=CONTROL_CAPS['read_bytes'],'F2_CONTROL_FIXED_CLOCK_ALL_CLIENT_CPU_AND_READS')
    return dict(cpu_seconds=cpu,read_bytes=rchar+logical,consumer_released=False)


def controller_metadata():
    """Own controller source/control/client metadata only, no payload scan."""
    root=runtime.RUN
    value=meter.allocation_many([root/'source',root/'control'])
    total=value['output_bytes']+value['temp_bytes']
    files=[path for path in root.iterdir() if path.is_file()]
    files.extend(path for path in (root/'publication').iterdir() if path.is_file()
        and (path.name.startswith(probe.NAME) or path.name.endswith('-receipt.json')
            or path.name in {'registration.json','cas.json','released.json'}))
    for path in files:
        before=path.lstat();require(path.resolve()==path and not path.is_symlink(),
            'F2_CONTROL_OWN_METADATA_PHYSICAL')
        total+=max(before.st_size,before.st_blocks*512)
    require(total<CONTROL_CAPS['output_bytes']-MIB,'F2_CONTROL_ALL_OWN_METADATA_OUTPUT_CAP')
    return total


def failure_fault(failure,actual=None):
    """Never label a data/unknown failure a harmless technical correction."""
    reason=failure.get('reason','');kind=failure.get('error_type','')
    if actual:
        if actual['State'].get('OOMKilled'):return 'OOM'
        if actual['State'].get('ExitCode')==137:return 'EXIT_137'
    if 'PUBLICATION_PHASE_OOM' in reason:return 'OOM'
    if 'MEMORY_FLOOR' in reason:return 'MEMORY_FLOOR'
    if 'DISK_' in reason or 'INODE_FLOOR' in reason:return 'DISK_FLOOR'
    if 'REBOOT' in reason:return 'REBOOT'
    if 'MOUNT' in reason or 'BINDINGS' in reason:return 'MOUNT'
    if any(token in reason for token in ('SHA','HASH','WITNESS','IDENTITY','MANIFEST_DRIFT')):return 'HASH'
    if 'F2_RUNTIME_EXACT_ACTUAL_PROFILE' in reason:return 'ACCOUNTING'
    if kind in {'NameError','AttributeError'}:return 'CONTROLLER'
    if kind in {'ImportError','ModuleNotFoundError'}:return 'IMPORT'
    if 'F2_QUAL_FRESH_NATIVE_FIXTURES_ZERO_SKIP' in reason:return 'HARNESS'
    return 'UNCLASSIFIED_STOP'


def probe_report(value,params):
    require(value['status']=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION'
        and value['username']==params['username'] and value['mode']==params['mode']
        and all(value[key]==params[key] for key in ('uid','gid','groups'))
        and value['codec_versions']==probe.CODECS and value['artifact_sha256']==params['artifact_reference']['sha256']
        and value['snapshot_sha256']==params['snapshot_reference']['sha256']
        and value['own_pool']=='/home/'+params['username']+'/pool_alpha'
        and value['own_venv']==value['own_pool']+'/.venv'
        and value['environment_changed'] is value['manifest_changed'] is False
        and value['network_requests']==value['raw_deleted']==0
        and value['native_write_and_private_denials_tested'] is (params['username']=='thanhvuong'),
        'F2_CONTROL_EXACT_ACTUAL_USER_RECEIPT_NOT_SYNTHETIC_SUCCESS')
    expected=dict(unit=probe.NAME+params['mode']+'-'+params['username']+'.service',
        phase_cgroup=probe.CGROUP,aggregate_cpus=1,aggregate_memory_bytes=2*GIB,
        network_interfaces=['lo'],all_capabilities_dropped=True,no_new_privileges=True,swap_bytes=0)
    require(value['security']==expected and len(value['queries'])==6,'F2_CONTROL_REAL_QUERY_KERNEL_RECEIPTS')
    for observed,case in zip(value['queries'],params['cases']):
        require(observed['case']==case and type(observed['rows']) is int
            and observed['rows']==min(32,case['expected_rows'])
            and observed['cursor_resumed'] is (case['expected_rows']>16),
            'F2_CONTROL_ALL_SIX_BOUNDED_QUERIES_CONSERVED')
        f.digest(observed['sha256'])
    for key,limit in (('cpu_seconds',100),('wall_seconds',110),('read_rchar_bytes',4*GIB)):
        require(type(value[key]) in (int,float) and math.isfinite(value[key]) and 0<=value[key]<=limit,
            'F2_CONTROL_ACTUAL_PROBE_FINITE_COSTS')
    return value


def stage_registration(config,predecessor,*,now,host,reader,identities,inputs,source_pin):
    """Pure registration projection; actual controller separately owns facts."""
    require(predecessor['status'] in {'F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION',direction.STATUS}
        and f.ACTIVATED<=now<min(f.DEADLINE-27*3600,f.DEADLINE-120)
        and config['source_zip_sha256']==source_pin and config['f_deadline_epoch']==f.DEADLINE,
        'F2_CONTROL_WHOLE_WORKER_AND_PUBLICATION_REMAINING_WINDOW')
    manifest=predecessor['manifest_sha256'];f.digest(manifest)
    if predecessor['status']==direction.STATUS:
        require(manifest==direction.baseline.PIN and predecessor.get('original_f_baseline_sha256')==f.BASELINE
            and predecessor.get('a1_disposition')=='BLOCKED_RETAINED'
            and predecessor.get('a1_retry_authorized') is False
            and predecessor.get('failed_output_accepted') is False
            and predecessor.get('a1_completion_sha256')==direction.PINS['completion.json']
            and predecessor.get('full_terminal_sha256')==direction.PINS['full/terminal.json'],
            'F2_CONTROL_EXACT_APPROVED_INDEPENDENT_BASELINE_AND_RETAINED_FAILURE')
        f.digest(predecessor.get('approval_sha256'))
        f.digest(predecessor.get('baseline_approval_sha256'))
    return dict(schema=stage.SCHEMA,stage='F2',kind='WORKER',starts_consumed=1,
        f_binding=host['binding'],activation_binding=host['binding'],f_policy_sha256=f.policy_sha(),
        caps=stage.CAPS,tests=stage.TESTS,native_test_count=config['native_test_count'],
        provider_gets=0,consumer_released=False,bulk_authorized=True,
        bulk_mode='CONDITIONAL_SAME_WORKER_AFTER_NATIVE_FIT',publication_preparation_complete=True,
        publication_cpu_reserve=6000,controller_cpu_reserve=600,
        worker_started_epoch=now,worker_deadline_epoch=now+24*3600,
        publication_deadline_epoch=now+27*3600,f_deadline_epoch=f.DEADLINE,
        manifest_sha256=manifest,source_zip_sha256=source_pin,source_sha256=config['source_sha256'],
        input_sha256=inputs,database_pin=config['minute_database_pin'],
        f_reservation_token=hashlib.sha256(b'F2-FIRST-WHOLE-PIPELINE-20261115').hexdigest(),
        identity_sha256=host['identity_sha256'],policy_sha256=host['policy_sha256'],
        boot_id=host['boot_id'],host_netns=host['host_netns'],output_device=host['output_device'],
        old_ohlcv_reference=host['old_ohlcv_reference'],published_reader=reader,users=identities,
        predecessor=predecessor,old_budgets_reset=False)


def run():
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved',
        'F2_CONTROL_EXACT_BOBBY_PROJECT_AND_APPROVED_F_CONTEXT')
    normal_slot();predecessor=admission.inspect_predecessor()
    if predecessor['status'].startswith('WAIT_'):
        print(json.dumps(predecessor));return 75
    config=checked_config();raw,pins=source();committed=committed_source(a.REPO,raw,pins)
    require(not runtime.RUN.exists(),'F2_CONTROL_ONE_NEW_GENERATION_NO_RETRY_OR_RESET')
    require(not subprocess.check_output(['sudo','-n','docker','ps','-aq','--no-trunc',
        '--filter','name=^/'+runtime.NAME+'$'],timeout=20).strip(),'F2_CONTROL_EXACT_CONTAINER_NAME_UNUSED')
    host=a.host();clean_prior();host_admission(bulk=a.PHYSICAL,local=a.RUNTIME/'logs',headroom=False)
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*GIB,
        'F2_CONTROL_EIGHT_GIB_ADMISSION_MEMORY')
    require(monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
        'F2_CONTROL_FRESH_MONITOR')
    own=meter.own_cgroup();require(own.name.startswith('primus-build-') and own.name.endswith('.scope'),
        'F2_CONTROL_NORMAL_BUILD_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,capture_output=True,timeout=20)
    expected={'cpu.max':'25000 100000','memory.max':str(256*MIB),'memory.swap.max':'0','pids.max':'64'}
    require({key:(own/key).read_text().strip() for key in expected}==expected,'F2_CONTROL_ACTUAL_LIGHTWEIGHT_CAPS')
    activation=a.document(a.RUN/'activation.json');binding=activation['config_sha256']
    host.update(binding=binding,identity_sha256=sha(IDENTITY),policy_sha256=sha(POLICY),
        host_netns=os.readlink('/proc/self/ns/net'),output_device=runtime.RUN.parent.stat().st_dev)
    # The preceding checks touch only source/host/control metadata. Reserve
    # BEFORE opening the published wheel or any original-input nomination.
    token=hashlib.sha256(b'F2-FIRST-WHOLE-PIPELINE-20261115').hexdigest();reg=None
    db=sqlite3.connect(a.RUN/'budget.sqlite',isolation_level=None);reserved=False;cid=None;failure=None;published=False
    started=time.time();logical=0;last=-float('inf');last_mount=-float('inf');expected_manifest=predecessor['manifest_sha256'];pub_pin=None
    launch_intent=False;phase=None
    def stop(*_):raise TimeoutError('F2_CONTROL_FINITE_OWN_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    resource.setrlimit(resource.RLIMIT_CPU,(600,630))
    signal.alarm(max(1,int(min(started+27*3600,f.DEADLINE)-time.time()-120)))
    def cpu():return sum(value.ru_utime+value.ru_stime for value in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))
    def guard(force=False):
        nonlocal last,last_mount
        require(time.time()<reg['publication_deadline_epoch']-120,'F2_CONTROL_WHOLE_FIXED_FINALIZATION_CLOCK')
        if not force and time.monotonic()-last<15:return
        last=time.monotonic()
        controller_costs(started=started,now=time.time(),cpu=cpu(),rchar=meter.process_io()['rchar'],logical=logical)
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected_manifest,
            'F2_CONTROL_MANIFEST_DRIFT_STOP')
        require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id'],
            'F2_CONTROL_REBOOT_STOP')
        require(monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'F2_CONTROL_STALE_MONITOR_STOP')
        host_admission(bulk=runtime.RUN,local=a.RUNTIME/'logs',headroom=False)
        controller_metadata()
        if time.monotonic()-last_mount>=60:a.host();last_mount=time.monotonic()
        facts=clean_prior()
        atomic_json(runtime.RUN/'control/guard.json',dict(facts,epoch=time.time(),manifest_sha256=expected_manifest,
            registration_sha256=reg['registration_sha256'],pub_registration_sha256=pub_pin,
            actual_f2_clean_terminal=pub_pin is not None))
    try:
        f.reserve(db,binding=binding,token=token,stage='F2',kind='WORKER',source_sha=config['source_zip_sha256'],
            budget=RESERVATION,now_ms=int(time.time()*1000),temp_peak_bytes=stage.CAPS['temp_bytes']+publication.CAPS['package_temp_bytes'])
        reserved=True;os.umask(0o077);runtime.RUN.mkdir(mode=0o700)
        for folder in ('out','control','source','publication'):(runtime.RUN/folder).mkdir(mode=0o700)
        (runtime.RUN/'out/_scratch/fixtures').mkdir(mode=0o700,parents=True)
        (runtime.RUN/'publication/_tmp').mkdir(mode=0o700)
        previous=read_release_manifest(a.PHYSICAL/'storage')
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected_manifest,
            'F2_CONTROL_MANIFEST_DRIFT_BEFORE_REGISTRATION')
        host['old_ohlcv_reference']=next(value['release_index_reference'] for value in previous['datasets'] if value['dataset_id']==OHLCV_ID)
        reader=release.freeze_reader(a.PHYSICAL/'storage',previous,guard=lambda:None,charge=lambda *args:None)
        inputs={key:sha(runtime.INPUT/key.removeprefix('/input/')) if key.startswith('/input/')
            else sha(runtime.PRIOR/key.removeprefix('/prior/')) for key in stage.q.INPUT_PATHS}
        require(inputs['/prior/result.json']==AUDIT_SHA and all(inputs['/input/'+name]==pin
            for name,pin in v06.INPUT_PINS.items() if '/input/'+name in inputs)
            and inputs['/prior/windows.jsonl']==config['prior_windows_sha256'],
            'F2_CONTROL_ORIGINAL_SOURCE_CONTROL_PINS')
        database=runtime.INPUT/'capture/minute/journal.sqlite'
        require(list(v06._identity(database.stat()))==MINUTE_PIN['identity'],'F2_CONTROL_ORIGINAL_MINUTE_DB_UNCHANGED_IDENTITY')
        reg=stage_registration(config,predecessor,now=started,host=host,reader=reader,
            identities=users(),inputs=inputs,source_pin=hashlib.sha256(raw).hexdigest())
        require(reg['f_reservation_token']==token,'F2_CONTROL_ONE_ORIGINAL_RESERVATION_TOKEN')
        stage.validate_registration(reg,now=time.time())
        exclusive_bytes(runtime.RUN/'source.zip',raw)
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(runtime.RUN/'source')
        exclusive_json(runtime.RUN/'config.json',config);exclusive_json(runtime.RUN/'control/worker-registration.json',reg)
        reg['registration_sha256']=sha(runtime.RUN/'control/worker-registration.json')
        exclusive_json(runtime.RUN/'source-qualification.json',committed)
        guard(True);command=runtime.argv(reg['source_zip_sha256'],reg['registration_sha256'])
        exclusive_json(runtime.RUN/'launch-intent.json',dict(argv=command,registered_epoch=time.time(),reservation_token=token))
        launch_intent=True
        cid=subprocess.check_output(command,timeout=30,text=True).strip();f.digest(cid)
        exclusive_json(runtime.RUN/'launch.json',dict(container_id=cid,started_epoch=time.time()))
        qualified=False
        while True:
            guard();actual=inspect(cid);state=runtime.actual_profile(actual,reg,cid)
            if state['Running']:
                require(time.time()<reg['worker_deadline_epoch']-60,'F2_CONTROL_WORKER_FIXED_WALL_STOP')
                if not qualified and (runtime.RUN/'out/kernel.json').is_file():
                    require(a.document(runtime.RUN/'out/kernel.json')['registration_sha256']==reg['registration_sha256'],
                        'F2_CONTROL_ACTUAL_KERNEL_REGISTRATION_BINDING')
                    exclusive_json(runtime.RUN/'control/profile.json',dict(passed=True,
                        registration_sha256=reg['registration_sha256'],source_zip_sha256=reg['source_zip_sha256'],container_id=cid))
                    exclusive_json(runtime.RUN/'control/actual-start.json',actual);qualified=True
                time.sleep(15);continue
            exclusive_json(runtime.RUN/'control/actual-terminal.json',actual)
            require(qualified and state['ExitCode']==0,'F2_CONTROL_ACTUAL_QUALIFIED_CLEAN_WORKER_EXIT')
            result=a.document(runtime.RUN/'out/result.json')
            release.settled_result(reg,result,actual,cid=cid,now=time.time());break
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            # A single exact shared publication slice, not separate caps/user.
            subprocess.run(['sudo','-n','systemctl','start',probe.SLICE],check=True,capture_output=True,timeout=20)
            subprocess.run(['sudo','-n','systemctl','set-property','--runtime',probe.SLICE,'CPUQuota=100%',
                'MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],check=True,capture_output=True,timeout=20)
            phase=Path('/sys/fs/cgroup'+probe.CGROUP)
            require('populated 0' in (phase/'cgroup.events').read_text(),'F2_CONTROL_NEW_EMPTY_PUBLICATION_SLICE')
            baseline=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
            initial_oom=int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])
            pubreg=dict(schema='HMD_F2_NATIVE_PUBLICATION_V1',worker_registration_sha256=reg['registration_sha256'],
                source_zip_sha256=reg['source_zip_sha256'],result_sha256=sha(runtime.RUN/'out/result.json'),
                actual_terminal_sha256=sha(runtime.RUN/'control/actual-terminal.json'),container_id=cid,
                manifest_sha256=expected_manifest,deadline_epoch=reg['publication_deadline_epoch'],
                f_deadline_epoch=f.DEADLINE,phase_cpu_start_seconds=baseline,caps=publication.CAPS)
            exclusive_json(runtime.RUN/'publication/registration.json',pubreg)
            pub_pin=sha(runtime.RUN/'publication/registration.json');guard(True)
            def owned(command,name,*,read_reserve):
                nonlocal logical
                guard(True);logical+=read_reserve;guard(True)
                log=runtime.RUN/'publication'/(name+'.log')
                exclusive_json(runtime.RUN/'publication'/(name+'-start.json'),dict(argv=command,started_epoch=time.time()))
                with log.open('xb') as stream:
                    process=subprocess.Popen(command,stdout=stream,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
                    try:
                        while process.poll() is None:
                            guard();used=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-baseline
                            require(used<6000-60 and log.stat().st_size<4*MIB,'F2_CONTROL_WHOLE_PUBLICATION_CPU_LOG_CAP')
                            require(int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])==initial_oom,
                                'F2_CONTROL_PUBLICATION_PHASE_OOM')
                            time.sleep(2)
                        require(process.returncode==0,'F2_CONTROL_ACTUAL_NATIVE_UNIT_EXIT_ZERO')
                        require(int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-baseline<6000
                            and log.stat().st_size<4*MIB,'F2_CONTROL_FINAL_PUBLICATION_CPU_LOG_CAP')
                        require(int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])==initial_oom,
                            'F2_CONTROL_PUBLICATION_PHASE_OOM')
                    finally:
                        if process.poll() is None:
                            subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=20,check=False,capture_output=True)
                            process.wait(timeout=15)
                guard(True);return log.read_bytes()
            owned(publication.native_argv(pub_pin,pubreg,now=time.time()),publication.NAME,read_reserve=0)
            prepared=a.document(runtime.RUN/'publication/prepared.json')
            require(prepared['status']=='F2_PRIVATE_NATIVE_PACKAGE_PASS_NOT_PUBLICATION'
                and prepared['publication_registration_sha256']==pub_pin
                and prepared['source_zip_sha256']==reg['source_zip_sha256'],'F2_CONTROL_GENUINE_MATCHING_PACKAGE_RECEIPT')
            lock=stack.enter_context((a.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            source_folder=runtime.RUN/'out/public-layout-shadow'/package.PREFIX
            public=a.PHYSICAL/'storage'/package.PREFIX
            require(source_folder.resolve()==source_folder and public.resolve()==public and not public.exists()
                and public.parent.is_dir() and public.parent.stat().st_dev==source_folder.stat().st_dev,
                'F2_CONTROL_NEW_SAME_VOLUME_PHYSICAL_RENAME_NO_COPY')
            os.rename(source_folder,public);sync_dir(public.parent)
            witness=runtime.RUN/'publication/post-acl.jsonl'
            def charge(kind,size):
                nonlocal logical
                require(kind=='read_bytes' and type(size) is int and size>=0,'F2_CONTROL_EXACT_METADATA_READ_DEBIT')
                logical+=size;guard()
            # Native units are charged separately to publication READ_CAP;
            # this lightweight controller retains only metadata witnesses/logs.
            package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
            proposed=a.document(runtime.RUN/'publication/work/proposed-manifest.json')
            samples=[]
            with sqlite3.connect((public/'index.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as index:
                for sid, in index.execute('SELECT id FROM series ORDER BY id'):
                    samples.append(index.execute('SELECT path FROM parts WHERE series_id=? ORDER BY first_ms LIMIT 1',(sid,)).fetchone()[0])
            files=[str(probe.STORAGE/path) for path in (prepared['reader']['reference']['path'],
                package.PREFIX+'/release.json',package.PREFIX+'/index.sqlite',package.PREFIX+'/snapshots.jsonl',
                package.PREFIX+'/qualification.json','_primus_metadata/release_manifest.json',*samples)]
            directories=[str(probe.STORAGE),str(probe.STORAGE/'_primus_metadata'),str(probe.STORAGE/package.PREFIX)]
            probe_source=a.read(runtime.RUN/'source/tools/okx_overnight/f_finish_f2_probe.py',65536);probes={}
            publication_reads=prepared['measured']['read_bytes_charged']+64*MIB
            for mode in ('shadow','post'):
                if mode=='post':
                    guard(True);package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
                    previous=read_release_manifest(a.PHYSICAL/'storage')
                    expected=project_advance(previous,dataset_id=OHLCV_ID,contract=CONTRACT,
                        expected_current_sha256=reg['old_ohlcv_reference']['sha256'],next_reference=prepared['snapshot_reference'],
                        catalog_reference=prepared['catalogue_reference'],catalog_evidence=prepared['catalogue_evidence'],stamp=proposed['updated_at'])
                    require(expected==proposed and sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected_manifest,
                        'F2_CONTROL_EXACT_ONE_DATASET_CAS_NO_EXTERNAL_REPIN')
                    write_release_manifest(a.PHYSICAL/'storage',proposed);expected_manifest=sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json');published=True
                    exclusive_json(runtime.RUN/'publication/cas.json',dict(previous_sha256=reg['manifest_sha256'],manifest_sha256=expected_manifest))
                require(users()==reg['users'],'F2_CONTROL_EXISTING_USER_GROUPS_UNCHANGED')
                for user in ('bobby','thanhvuong'):
                    require(publication_reads+4*GIB<=publication.READ_CAP,'F2_CONTROL_ALL_NATIVE_PUBLICATION_READ_RESERVATIONS')
                    publication_reads+=4*GIB
                    params=dict(mode=mode,username=user,**reg['users'][user],deadline_epoch=reg['publication_deadline_epoch'],
                        artifact_reference=prepared['reader']['reference'],snapshot_reference=prepared['snapshot_reference'],
                        manifest_sha256=prepared['proposed_manifest_sha256'],canonical_manifest_sha256=expected_manifest,
                        shadow_root=str(probe.STORAGE/package.PREFIX/'_reader_shadow'),cases=prepared['cases'],
                        public_files=files,public_directories=directories)
                    command=probe.native_argv(params,probe_source,source_sha256=reg['source_sha256']['tools/okx_overnight/f_finish_f2_probe.py'],now=time.time())
                    raw=owned(command,probe.NAME+mode+'-'+user,read_reserve=0)
                    report=probe_report(json.loads(raw.splitlines()[-1]),params)
                    exclusive_json(runtime.RUN/'publication'/(mode+'-'+user+'-receipt.json'),report);probes[mode+'-'+user]=report
            guard(True);exclusive_json(runtime.RUN/'publication/released.json',dict(status='F2_ACTUAL_BOTH_USERS_RELEASE_PASS',
                manifest_sha256=expected_manifest,snapshot_reference=prepared['snapshot_reference'],probes=probes,
                source_proof_verified=True,consumer_released=True,published_reader=prepared['reader'],publication_read_debit=publication_reads))
    except BaseException as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
        if cid:
            try:
                actual=inspect(cid)
                if actual['State']['Running']:
                    subprocess.run(['sudo','-n','docker','stop','--time','30',cid],timeout=45,check=False,capture_output=True)
                exclusive_json(runtime.RUN/'control/failure-actual-terminal.json',inspect(cid))
            except (subprocess.TimeoutExpired,subprocess.CalledProcessError):
                failure['actual_terminal_unknown']=True
    finally:
        signal.alarm(0)
        if reserved:
            # Unknown final syscall accounting is NOT refunded. Whole original
            # reservation remains charged, even after a technical early stop.
            allocation=meter.allocation_many([runtime.RUN]+([a.PHYSICAL/'storage'/package.PREFIX]
                if (a.PHYSICAL/'storage'/package.PREFIX).exists() else []))
            actual=None;terminal_known=not launch_intent
            if cid:
                try:
                    actual=inspect(cid);terminal_known=not actual['State']['Running'] and actual['State']['Pid']==0
                    exclusive_json(runtime.RUN/'control/settlement-actual.json',actual)
                except (subprocess.TimeoutExpired,subprocess.CalledProcessError):terminal_known=False
            if phase is not None:terminal_known=terminal_known and 'populated 0' in (phase/'cgroup.events').read_text()
            fault=None if failure is None else failure_fault(failure,actual)
            debit=RESERVATION if launch_intent else f.costs(cpu_millis=600000,read_bytes=CONTROL_CAPS['read_bytes'],output_bytes=CONTROL_CAPS['output_bytes'])
            if terminal_known:
                f.settle(db,binding=binding,token=token,actual=debit,
                    outcome='PASS' if failure is None else 'FAILED',fault=fault,now_ms=int(time.time()*1000),
                    temp_peak_bytes=max(allocation['temp_bytes'],stage.CAPS['temp_bytes']+publication.CAPS['package_temp_bytes']) if launch_intent else 0)
            elif failure is None:failure=dict(error_type='UnknownTerminal',reason='F2_CONTROL_PENDING_UNKNOWN_NOT_RENEWED')
            exclusive_json(runtime.RUN/'completion.json',dict(status='F2_RELEASE_ACTUAL_BOTH_USERS_PASS' if failure is None
                else 'F2_STOP_RETAINED_NOT_FULL_RELEASE',failure=failure,published_manifest=published,
                finished_epoch=time.time(),consumer_released=failure is None,reservation_debit=debit,
                actual_terminal_known=terminal_known,reservation_settled=terminal_known,
                whole_reservation_retained_no_accounting_refund=True,allocation=allocation,
                old_budgets_reset=False,provider_requests=0,raw_deleted=0))
        db.close()
    return 0 if failure is None else 1


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--check',action='store_true');parser.add_argument('--run-approved',action='store_true')
    args=parser.parse_args();require(args.check is not args.run_approved,'F2_CONTROL_ONE_EXPLICIT_MODE')
    if args.check:
        print(json.dumps(admission.inspect_predecessor(),sort_keys=True));return 0
    return run()


if __name__=='__main__':raise SystemExit(main())
