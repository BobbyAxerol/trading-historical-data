"""Finite F3 native process, with fresh wheel imports and whole-pipeline fit.

No launcher, provider client, manifest write or user environment change.
The separately admitted controller must authenticate the predecessor, freeze
source/config, debit F, own the normal slot and attest actual Docker facts.
Only stdlib at import time: the native child must bind its NEW wheel BEFORE
importing any project reader or helper which transitively imports a reader.
"""
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time
import unittest
import zipfile
from tools.okx_overnight.f3_bootstrap_clock import registration_window

GIB=1024**3
MIB=1024**2
ROOT=Path('/canonical')
OUT=Path('/output')
REG=Path('/control/registration.json')


def require(ok,reason):
    if not ok:raise ValueError(reason)


def acknowledgement(reg,reg_pin,ack,*,bootstrap,now):
    """Same predicate used by the actual supervisor and delayed-prep fixture."""
    qualified=ack.get('profile_qualified') is True
    require(type(bootstrap) is bool and ack.get('registration_sha256')==reg_pin
        and ack.get('manifest_sha256')==reg['manifest_sha256']
        and ack.get('actual_predecessor_clean_terminal') is True
        and (qualified or (bootstrap and ack.get('profile_qualified') is False))
        and type(ack.get('epoch')) in (int,float) and 0<=now-ack['epoch']<90,
        'F3_FRESH_EXACT_CONTROLLER_PREDECESSOR_AND_PROFILE_ACK')
    if not qualified:registration_window(reg,now=now)
    return qualified


def pinned(path,pin,cap=4*MIB,*,allow_empty=False):
    path=Path(path);before=path.stat(follow_symlinks=False)
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and (0 if allow_empty else 1)<=before.st_size<=cap,'F3_WORKER_PHYSICAL_BOUNDED_PINNED_INPUT')
    with path.open('rb') as stream:raw=stream.read(cap+1)
    after=path.stat(follow_symlinks=False)
    identity=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    require(len(raw)==before.st_size and identity(before)==identity(after)
        and hashlib.sha256(raw).hexdigest()==pin,'F3_WORKER_EXACT_INPUT_HASH_IDENTITY')
    return raw


def reader_environment(reg,wheel,*,modules=None,versions=None):
    """Pure content checks are not physical/kernel or user attestations."""
    actual=sys.modules if modules is None else modules
    found={name:getattr(value,'__file__',None) for name,value in actual.items()
        if name in {'data_loader','storage_manifest'} or name.split('.')[0] in {'loaders','primus'}}
    require({'data_loader','storage_manifest','loaders.okx_options','loaders.okx_selection',
        'loaders.okx_history','loaders.okx_derivative_books','loaders.okx_replay'}<=found.keys()
        and all(type(path) is str and path.startswith(str(wheel)+'/') for path in found.values()),
        'F3_ALL_IMPORTED_READERS_FROM_EXACT_NEW_WHEEL_NOT_SOURCE_OR_OLD_ENV')
    native={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')} if versions is None else versions
    require(native=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'},
        'F3_MATCHING_NATIVE_CODEC_DEPENDENCIES')
    return dict(native_versions=native,reader_modules=found,reader_version=reg['artifact_version'],
        user_environment_changed=False,actual_two_user_gate=False,consumer_released=False)


def bind_reader(reg,wheel,wheel_sha256):
    from_types={'data_loader','storage_manifest','loaders','primus'}
    require(not any(n.split('.')[0] in from_types for n in sys.modules),
        'F3_FRESH_PROCESS_MUST_NOT_PRELOAD_CHECKOUT_OR_OLD_READER')
    raw=pinned(wheel,wheel_sha256,2*MIB)
    # Check code inventory BEFORE import. Native dependencies remain in the
    # pinned existing image; no pip/install/sys.path to another user venv.
    with zipfile.ZipFile(wheel) as archive:
        names=archive.namelist()
        require(len(names)==len(set(names)) and sum(n.file_size for n in archive.infolist())<=8*MIB,
            'F3_BOUNDED_CODE_ONLY_WHEEL_MEMBERS')
        require(all(name in names and hashlib.sha256(archive.read(name)).hexdigest()==pin
            for name,pin in reg['reader_sha256'].items()),'F3_EVERY_NEW_READER_MODULE_PIN')
        metadata='primus_historical_market_data-'+reg['artifact_version']+'.dist-info/METADATA'
        require(metadata in names and archive.getinfo(metadata).file_size<=65536,
            'F3_NEW_READER_METADATA_REQUIRED')
        from email.parser import BytesParser
        fields=BytesParser().parsebytes(archive.read(metadata))
        require(fields.get_all('Name')==['primus-historical-market-data']
            and fields.get_all('Version')==[reg['artifact_version']],
            'F3_EXACT_NEW_READER_DISTRIBUTION')
    sys.path.insert(0,str(wheel))
    # These imports also bind the dynamic public namespaces deliberately.
    for name in ('data_loader','storage_manifest','loaders.okx_history','loaders.okx_options',
            'loaders.okx_selection','loaders.okx_derivative_books','loaders.okx_replay'):
        __import__(name,fromlist=[''])
    proof=reader_environment(reg,wheel)
    proof['wheel_sha256']=hashlib.sha256(raw).hexdigest()
    return proof


def security(kernel,reg):
    require(kernel.get('uid')==kernel.get('euid')==1000
        and kernel.get('source_zip_sha256')==reg['source_zip_sha256']
        and kernel.get('root_readonly') is True and kernel.get('no_new_privileges')=='1'
        and all(kernel.get(k)=='0000000000000000' for k in
            ('capabilities_effective','capabilities_permitted','capabilities_bounding'))
        and kernel.get('interfaces')==['lo']
        and kernel.get('cgroup')=={'cpu.max':'100000 100000','memory.max':str(2*GIB),
            'memory.swap.max':'0','pids.max':'128','oom_kill':0}
        and all(kernel.get('namespaces',{}).get(k)!=v for k,v in reg['host_namespaces'].items())
        and set(kernel.get('namespaces',{}))=={'net','pid','ipc'},
        'F3_ACTUAL_WORKER_OFFLINE_ONE_CPU_TWO_GIB_NO_SWAP_NNP_CAPS_AND_NAMESPACES')
    return kernel


def costs(reg,*,now,cpu,rchar,logical,child_reads,allocation):
    from tools.okx_overnight.f_finish_f3v_protocol import CAPS,BUILD_READ_RESERVE,worker_stop
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0
        for n in (now,cpu,rchar,logical,child_reads)), 'F3_WORKER_FINITE_MEASURED_COUNTERS')
    require(type(allocation) is dict and all(type(allocation.get(k)) is int and allocation[k]>=0
        for k in ('temp_bytes','output_bytes')),'F3_ACTUAL_ALLOCATION_COUNTERS_REQUIRED')
    reads=BUILD_READ_RESERVE+rchar+logical+child_reads
    require(now<worker_stop(reg)-60 and cpu<CAPS['worker_cpu_seconds']-60
        and reads<CAPS['worker_read_bytes'] and allocation['temp_bytes']<CAPS['worker_temp_bytes']
        and allocation['output_bytes']<CAPS['worker_output_bytes'],
        'F3_WORKER_FIXED_CPU_READ_DECODE_DISK_OR_TIME_STOP')
    return dict(cpu_seconds=cpu,read_decode_charged_bytes=reads,process_rchar=rchar,
        logical_decode_bytes=logical,retained_child_read_bytes=child_reads,
        build_read_reserve_bytes=BUILD_READ_RESERVE,allocation=allocation)


class Guard:
    """Actual in-worker guard; the external exact-CID watchdog is ALSO required."""
    def __init__(self,reg,reg_pin):
        from collectors.okx.commissioning_kernel import kernel_facts
        from tools.okx_overnight import a1_meter as meter
        from tools.okx_overnight.f_finish_f3v_protocol import DECODE_RESERVE
        self.reg,self.reg_pin,self.meter=reg,reg_pin,meter
        self.bootstrap=False
        self.logical,self.child_reads,self.last,self.last_host=DECODE_RESERVE+2*GIB,0,-math.inf,-math.inf
        self.waiting_health=False
        self.cgroup=meter.own_cgroup()
        self.kernel=security(kernel_facts(reg['source_zip_sha256']),reg)
        self.measurement=None
    def charge(self,n):
        require(type(n) is int and n>=0,'F3_EXACT_NONREFUNDABLE_LOGICAL_DECODE_CHARGE')
        self.logical+=n
        self(force=True)
    def reserve_decode(self,n):
        from tools.okx_overnight.f_finish_f3v_protocol import DECODE_RESERVE
        require(type(n) is int and n>=DECODE_RESERVE,'F3_MEASURED_DECODE_RESERVE_MINIMUM')
        self.charge(n-DECODE_RESERVE)
    def __call__(self,force=False):
        now=time.monotonic()
        if not force and now-self.last<.5:return
        self.last=now
        cpu=int(dict(line.split() for line in (self.cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        require(int(dict(line.split() for line in (self.cgroup/'memory.events').read_text().splitlines())['oom_kill'])==0,
            'F3_ACTUAL_CGROUP_OOM_STOP')
        self.measurement=costs(self.reg,now=time.time(),cpu=cpu,rchar=self.meter.process_io()['rchar'],
            logical=self.logical,child_reads=self.child_reads,allocation=self.meter.allocation(OUT))
        self.measurement.update(memory_current_bytes=int((self.cgroup/'memory.current').read_text()),
            memory_peak_bytes=int((self.cgroup/'memory.peak').read_text()) if (self.cgroup/'memory.peak').exists() else None,
            memory_peak_status='MEASURED' if (self.cgroup/'memory.peak').exists() else 'UNAVAILABLE_NOT_INVENTED',
            process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        if now-self.last_host<15:return
        self.last_host=now
        require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==self.reg['boot_id'],
            'F3_ACTUAL_BOOT_CHANGE_STOP')
        st=ROOT.stat()
        require([st.st_dev,st.st_ino]==self.reg['storage_identity'] and OUT.stat().st_dev==st.st_dev
            and bool(os.statvfs(ROOT).f_flag & os.ST_RDONLY),'F3_ACTUAL_STORAGE_BIND_IDENTITY_AND_READONLY')
        for path,pin in ((ROOT/'_primus_metadata/release_manifest.json',self.reg['manifest_sha256']),
                (Path('/identity.json'),self.reg['identity_sha256']),
                (Path('/policy.json'),self.reg['policy_sha256'])):pinned(path,pin)
        for path,floor in ((ROOT,305*GIB),(Path('/local-check'),105*GIB)):
            fs=os.statvfs(path)
            require(fs.f_bavail*fs.f_frsize>=floor and fs.f_favail>=100000,'F3_ACTUAL_DISK_AND_INODE_FLOOR')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
            'F3_ACTUAL_HOST_MEMORY_FLOOR')
        if not self.waiting_health:
            from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
            health=MonitorPause(Path('/monitor/discord_monitor.json'),
                persist=EventJournal(OUT/'monitor-events'))
            self.waiting_health=True
            try:health.wait(hard_guard=lambda:self(force=True))
            finally:self.waiting_health=False
        ack=json.loads(Path('/control/guard.json').read_text())
        acknowledgement(self.reg,self.reg_pin,ack,bootstrap=self.bootstrap,now=time.time())


def native(registration_pin,wheel,wheel_pin):
    """Fresh native child; no source reader may already have been imported."""
    reg=json.loads(pinned(REG,registration_pin))
    wheel=Path(wheel)
    require(wheel.resolve()==wheel and wheel.is_relative_to(OUT),'F3_ONLY_NEW_PRIVATE_WHEEL')
    reader=bind_reader(reg,wheel,wheel_pin)
    from collectors.okx.numeric_archive import atomic_json
    from collectors.okx.venue_bars import require as checked
    from tools.okx_overnight import f_finish_f3v_protocol as p
    p.registration(reg,now=time.time())
    guard=Guard(reg,registration_pin);guard(True)
    def stop(*_):raise TimeoutError('F3_OWN_NATIVE_FINITE_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(p.worker_stop(reg)-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_FSIZE,(64*MIB,64*MIB))
    import pyarrow as pa
    pa.set_cpu_count(1);pa.set_io_thread_count(1)
    atomic_json(OUT/'native-kernel.json',dict(guard.kernel,registration_sha256=registration_pin))
    suite=unittest.defaultTestLoader.loadTestsFromNames(p.TESTS)
    checked(suite.countTestCases()==p.EXPECTED_TESTS,'F3_EXACT_NATIVE_MATCHING_FIXTURE_COUNT')
    with (OUT/'native-tests.log').open('x') as log:
        tests=unittest.TextTestRunner(stream=log,verbosity=1).run(suite)
    checked(tests.wasSuccessful() and tests.testsRun==p.EXPECTED_TESTS and not tests.skipped,
        'F3_ALL_MATCHING_NATIVE_FIXTURES_PASS_NO_SKIP')
    guard(True)
    from tools.okx_overnight.h07_native_worker import payload_cases
    from tools.okx_overnight.f3_nested_codec import codec_fixture
    codec=codec_fixture();guard(True)
    from collectors.okx import native_period_acceptance as audit
    from collectors.okx.native_presence_acceptance import NativePresenceOracle,audit_released_presence_day
    from tools.okx_overnight.f_finish_f3_inventory import CORE,BOOK
    from tools.okx_overnight.f_finish_f3_native import START,END,audit_public
    from tools.okx_overnight.f3_payload_v2 import inspect_public
    from tools.okx_overnight.f_finish_f3_reference import audit_public_reference
    reference=audit_public_reference(ROOT,guard=guard)
    # Separate policy/population cost from original-file decoding/hash cost.
    pilot_wall=time.monotonic();cpu0=time.process_time()
    oracle=NativePresenceOracle(reference_pin=CORE,book_pin=BOOK,guard=guard)
    day=audit_released_presence_day(ROOT,oracle=oracle,start_ms=START,end_ms=START+86400000,
        reference_pin=CORE,book_pin=BOOK,guard=guard)
    held,chosen=audit.held_case(ROOT,day_ms=START,reference_pin=CORE,book_pin=BOOK,guard=guard)
    cases=payload_cases(ROOT,held,chosen,guard=guard)
    policy_cpu=time.process_time()-cpu0
    # Stat only pinned OPTION index inventory. The genuine fresh-wheel query
    # below authenticates those bodies in order; no payload or future member
    # participates in an earlier decision. Preserve exact30-day admission.
    from loaders.okx_derivative_books import resolve_bundle,derivative_identity
    from data_loader import HistoricalOptionChain
    from datetime import datetime,timezone
    book,pin=resolve_bundle(ROOT,BOOK);checked(pin==BOOK,'F3V_EXACT_BOOK_FOR_PREFIX_PLAN')
    references={}
    for name,item in book['instruments'].items():
        identity=derivative_identity(name)
        if identity is not None and identity['inst_type']=='OPTION':
            for ref in item['segments']:
                checked(references.setdefault(ref['path'],ref)==ref,'F3V_CONFLICTING_OPTION_DAY_PIN')
    expected=['ETH-USD-optionchain-'+datetime.fromtimestamp((START+i*86400000)/1000,
        timezone.utc).date().isoformat()+'.json' for i in range(30)]
    ordered=sorted(references.values(),key=lambda value:Path(value['path']).name)
    checked([Path(ref['path']).name for ref in ordered]==expected,'F3V_EXACT30_PINNED_PREFIX_INVENTORY')
    day_sizes=[]
    for ref in ordered:
        path=ROOT/ref['path']
        checked(not Path(ref['path']).is_absolute() and '..' not in Path(ref['path']).parts
            and path.resolve()==path and path.is_file(),'F3V_PHYSICAL_PINNED_INDEX_PLAN')
        day_sizes.append(path.stat().st_size)
    from tools.okx_overnight.f3_prefix_cost import prefix_work
    prefix_work(day_sizes);guard(True)
    at=END-60000;cpu0=time.process_time()
    late=HistoricalOptionChain(storage_root=ROOT).select_asof(venue='OKX',underlying='ETH',
        settlement_scope='coin',as_of=datetime.fromtimestamp(at/1000,timezone.utc).isoformat(),
        reference_snapshot_id=CORE,book_snapshot_id=BOOK,check_val=True)
    late_cpu=time.process_time()-cpu0;guard(True)
    checked(late['as_of_ms']==at and late['book_payload_bytes_read']==0
        and late['metadata_bytes_read']==late['metadata_bytes_planned']==sum(day_sizes)
        and late['metadata_read_budget_bytes']<=512*MIB and not late['held_coverage']
        and all(row['first_observed_ms']<=at<row['nominal_expiry_ms']
            and row['entry_eligible'] and not row['held_pin'] for row in late['instruments']),
        'F3V_LATE_CAUSAL_SELECTION_EXACT_PREFIX_HASHES_NO_PAYLOAD')
    atomic_json(OUT/'late-selection-pilot.json',dict(as_of_ms=at,cpu_seconds=late_cpu,
        day_index_sizes=day_sizes,metadata_bytes_read=late['metadata_bytes_read'],
        selected_instruments=len(late['instruments']),book_payload_bytes_read=0,
        status='ACTUAL_FRESH_WHEEL_LATE_SELECTION_NOT_FULL_ACCEPTANCE'))
    cpu0=time.process_time()
    payload=inspect_public(ROOT,cases,guard=guard,charge_decode=guard.charge)
    guard.reserve_decode(payload['decode_reserved_bytes'])
    pilot=audit.replay_witness(ROOT,book_pin=BOOK,guard=guard,**cases[0])
    payload_cpu=time.process_time()-cpu0;guard(True)
    from tools.okx_overnight.f3_fit_capture import recorded_remaining_fit
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
    actual_inputs=dict(charged_cpu_seconds=guard.measurement['cpu_seconds'],
        charged_read_bytes=guard.measurement['read_decode_charged_bytes'],policy_cpu_seconds=policy_cpu,
        first_day_members=day['member_days_in_current_partition'],payload_cpu_seconds=payload_cpu,
        first_day_payload_bytes=payload['first_day_payload_bytes'],two_day_payload_bytes=payload['two_day_payload_bytes'],
        day_index_bytes=day_sizes,late_selection_cpu_seconds=late_cpu)
    def evaluate(**inputs):
        fit=p.remaining_estimate(**inputs)
        wall_ratio=max(1,(time.monotonic()-pilot_wall)/(policy_cpu+payload_cpu+late_cpu))
        remaining_wall=fit['remaining_cpu_estimate']*wall_ratio
        at=time.time()
        exceeded=[]
        if fit['worker_total_cpu_estimate']>p.CAPS['worker_cpu_seconds']:exceeded.append('native_cpu')
        if fit['worker_total_read_estimate']>p.CAPS['worker_read_bytes']:exceeded.append('native_read')
        if at+remaining_wall>=p.worker_stop(reg)-60:exceeded.append('native_wall')
        if at+remaining_wall+6300>=reg['deadline_epoch']-60:exceeded.append('finalization_wall')
        fit.update(measured_pilot_wall_cpu_ratio=wall_ratio,remaining_wall_estimate=remaining_wall,
            fixed_finalization_wall_reserve=6300,observed_epoch=at,exceeded_limits=exceeded,
            worker_stop_epoch=p.worker_stop(reg),phase_stop_epoch=reg['deadline_epoch'])
        exclusive_json(OUT/'fit-estimates.json',dict(fit,payload_plan=payload,pilot=pilot,
            policy_cpu_seconds=policy_cpu,payload_cpu_seconds=payload_cpu,registration_sha256=registration_pin))
        checked(not exceeded,'F3V_WHOLE_REMAINING_NATIVE_OR_FINALIZATION_PIPELINE_DOES_NOT_FIT')
        return dict(fit,status='F3_FULL_NATIVE_REMAINING_FIT_NOT_ACCEPTANCE')
    fit=recorded_remaining_fit(evaluate,lambda name,raw:exclusive_bytes(OUT/name,raw),
        registration_sha256=registration_pin,actual_inputs=actual_inputs,
        limits={key:p.CAPS[key] for key in ('worker_cpu_seconds','worker_read_bytes',
            'finalization_cpu_seconds','finalization_read_bytes')})
    exclusive_json(OUT/'whole-remaining-fit.json',dict(fit,registration_sha256=registration_pin))
    events=0
    def emit(value):
        nonlocal events
        guard();events+=1
        checked(events<=64,'F3_BOUNDED_POLICY_HELD_PROGRESS')
        atomic_json(OUT/'native-progress.json',dict(events=events,observed_epoch=time.time(),
            measurement=guard.measurement,stage=value.get('kind','policy'),
            reference_start_ms=value.get('start_ms'),consumer_released=False))
    result=audit_public(ROOT,guard=guard,emit=emit,reference_report=reference)
    guard(True);reader_environment(reg,wheel)
    atomic_json(OUT/'native-result.json',dict(status='F3_ACTUAL_NATIVE_RESULT_REQUIRES_HOST_SETTLEMENT',
        registration_sha256=registration_pin,source_zip_sha256=reg['source_zip_sha256'],reader=reader,
        tests_passed=tests.testsRun,codec=codec,fit=fit,payload_plan=payload,native=result,
        measured=guard.measurement,finished_epoch=time.time(),consumer_released=False,
        actual_two_user_gate=False,full_h07_accepted=False,raw_deleted=0,network_requests=0))
    signal.alarm(0)


def native_argv(registration_pin,wheel,wheel_pin):
    """Fresh exec, not fork-only state inheritance or source-reader fallback."""
    wheel=Path(wheel)
    require(wheel.is_absolute() and wheel.is_relative_to(OUT)
        and all(type(v) is str and len(v)==64 and set(v)<=set('0123456789abcdef')
            for v in (registration_pin,wheel_pin)), 'F3_FROZEN_NATIVE_EXEC_ARGUMENTS')
    code=('import sys;sys.path[:0]=["/output/native-deps","/tmp/source"];'
        'from tools.okx_overnight.f_finish_f3v_worker import native_safe;'
        f'native_safe({registration_pin!r},{str(wheel)!r},{wheel_pin!r})')
    return [sys.executable,'-I','-B','-c',code]


def inside(registration_pin):
    """Build supervisor -> NEW native process. No host launcher or release.

    Builder imports may bind source readers; those imports never qualify the
    native child. All children remain in the same1CPU/2GiB cgroup and the same
    fixed phase clock/read/output lease. A failed child is NEVER retried here.
    """
    from contextlib import ExitStack
    import fcntl
    import io
    from tools.okx_overnight import f_finish_f3v_protocol as p
    from tools.okx_overnight import f_finish_f3n_artifact as artifact,n03_bundle as bundle
    from tools.okx_overnight.f_finish_owned_child_v2 import sample
    from collectors.okx.numeric_archive import atomic_json
    reg=p.registration(json.loads(pinned(REG,registration_pin)),now=time.time())
    for name,pin in reg['source_sha256'].items():pinned(Path('/tmp/source')/name,pin,allow_empty=True)
    guard=Guard(reg,registration_pin)
    def stop(*_):raise TimeoutError('F3_OWN_SUPERVISOR_FINITE_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(p.worker_stop(reg)-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_FSIZE,(64*MIB,64*MIB))
    atomic_json(OUT/'kernel.json',dict(guard.kernel,registration_sha256=registration_pin))
    # Metadata-only admission wait. Never build/decode market data until the
    # independent controller joins this real kernel report to exact-ID inspect.
    guard.bootstrap=True
    while not Path('/control/profile.json').is_file():
        guard(True)
        registration_window(reg,now=time.time())
        time.sleep(1)
    profile=json.loads(Path('/control/profile.json').read_text())
    require(profile.get('passed') is True and profile.get('registration_sha256')==registration_pin
        and profile.get('source_zip_sha256')==reg['source_zip_sha256']
        and type(profile.get('container_id')) is str and len(profile['container_id'])==64
        and guard.kernel['container_hostname']==profile['container_id'][:12],
        'F3_ACTUAL_EXACT_CONTROLLER_PROFILE_ACK')
    guard.bootstrap=False;guard(True)
    with ExitStack() as locks:
        for path in ('/heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
            # Linux flock(LOCK_EX) supports this read-only local descriptor;
            # lease bytes never need a writable mount.
            handle=locks.enter_context(Path(path).open('r'))
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        before=json.loads(pinned(ROOT/'_primus_metadata/release_manifest.json',reg['manifest_sha256']))
        raw=pinned('/reader-input.zip',reg['reader_input_zip_sha256'])
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            names=archive.namelist()
            require(len(names)==len(set(names)) and set(names)==set(reg['reader_sha256'])|set(bundle.ASSETS)
                and sum(v.file_size for v in archive.infolist())<=4*MIB,
                'F3_ONLY_FROZEN_READER_AND_COMMITTED_BUILD_ASSETS')
            files={name:archive.read(name) for name in names}
        require(all(hashlib.sha256(files[name]).hexdigest()==pin for name,pin in reg['reader_sha256'].items()),
            'F3_BUILD_READER_EQUALS_FROZEN_NATIVE_SOURCE')
        built=artifact.build(files,previous=before,version=reg['artifact_version'],
            expected_input_sha256=reg['reader_build_zip_sha256'],wheelhouse=Path('/wheelhouse'),
            work=OUT/'build',guard=guard,charge=guard.charge)
        atomic_json(OUT/'private-wheel.json',dict(built,registration_sha256=registration_pin))
        guard(True);command=native_argv(registration_pin,built['wheel'],built['audit']['sha256'])
        highwater={};identities={};process=None
        with (OUT/'native-process.log').open('xb') as log:
            try:
                process=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=log,
                    stderr=subprocess.STDOUT,start_new_session=True)
                while process.poll() is None:
                    guard.child_reads=max(guard.child_reads,sample(process,highwater,identities))
                    guard(True)
                    require((OUT/'native-process.log').stat().st_size<4*MIB,'F3_OWN_NATIVE_LOG_BOUND')
                    time.sleep(1)
                require(process.returncode==0,'F3_NATIVE_CHILD_FAILED_NO_AUTOMATIC_RETRY')
            finally:
                if process is not None and process.poll() is None:
                    process.terminate();process.wait(timeout=10)
        value=json.loads((OUT/'native-result.json').read_text())
        require(value.get('status')=='F3_ACTUAL_NATIVE_RESULT_REQUIRES_HOST_SETTLEMENT'
            and value.get('registration_sha256')==registration_pin
            and value.get('source_zip_sha256')==reg['source_zip_sha256']
            and value.get('tests_passed')==p.EXPECTED_TESTS
            and value.get('reader',{}).get('wheel_sha256')==built['audit']['sha256']
            and value.get('consumer_released') is False,'F3_SAME_FRESH_NATIVE_RESULT_AND_FIXED_WHEEL')
        guard.child_reads=max(guard.child_reads,value['measured']['process_rchar'])
        guard.reserve_decode(value['payload_plan']['decode_reserved_bytes'])
        # The native child's extra pilot decode charges must not vanish when
        # it exits. Full reservation stays charged even on a warm cache.
        guard.charge(value['payload_plan']['pilot_group_decode_debit_bytes'])
        guard(True)
        atomic_json(OUT/'result.json',dict(status='F3_PRIVATE_NATIVE_PIPELINE_PASS_REQUIRES_ACTUAL_HOST_TERMINAL',
            registration_sha256=registration_pin,source_zip_sha256=reg['source_zip_sha256'],
            native_result_sha256=hashlib.sha256((OUT/'native-result.json').read_bytes()).hexdigest(),
            reader=built['audit'],measured=guard.measurement,finished_epoch=time.time(),
            consumer_released=False,actual_two_user_gate=False,raw_deleted=0,network_requests=0))
    signal.alarm(0)


def failure_guard(entry,registration_pin,callback,*args):
    """Retain the ORIGINAL Python fault; never retry, replace or mask it.

    A controller may classify a technical fault only after actual terminal,
    exact source/CID and this registration binding are independently checked.
    Schema/data/hash/OOM faults are not converted into harness success.
    """
    require(entry in {'supervisor','native'},'F3_FAILURE_EXACT_ENTRY')
    try:return callback(registration_pin,*args)
    except BaseException as exc:
        value=dict(status='F3_PRIVATE_ORIGINAL_FAILURE_NOT_RETRY_AUTHORITY',entry=entry,
            registration_sha256=registration_pin,error_type=type(exc).__name__,reason=str(exc)[:1000],
            observed_epoch=time.time(),consumer_released=False)
        raw=(json.dumps(value,sort_keys=True)+'\n').encode()
        try:
            require(OUT.is_dir() and OUT.resolve()==OUT and len(raw)<=4096,'F3_FAILURE_PRIVATE_BOUNDED_OUTPUT')
            with (OUT/(entry+'-failure.json')).open('xb') as stream:
                stream.write(raw);stream.flush();os.fsync(stream.fileno())
        except (OSError,ValueError):pass  # Diagnostics never replace the original fault.
        raise


def native_safe(registration_pin,wheel,wheel_pin):
    return failure_guard('native',registration_pin,native,wheel,wheel_pin)


def inside_safe(registration_pin):
    return failure_guard('supervisor',registration_pin,inside)
