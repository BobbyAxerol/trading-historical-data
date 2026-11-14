"""One approved offline R1: matching codecs, then the SAME bounded A1 sample.

No capture, release, full acceptance, retries, native fallback or commissioning.
Both starts share one immutable activation and ordinary Bobby build slot.
"""
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import tarfile
import threading
import time
import unittest

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import authority as a, a1_meter as meter, night_n2 as n
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_queries import QueryInterrupts
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_readiness import fit_estimate
from tools.okx_overnight.n204_offline_profile import kernel_facts, validate
from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, IDENTITY, POLICY, LEASES

MIB, GIB = 1024**2, 1024**3
STARTED, DEADLINE = 1794626746, 1794629446
RUN = (n.RUNTIME/'state/okx_historical/phase_n2_recovery/20261114-R1-v1').resolve()
INVENTORY = n.RUN/'a1/a1/input-inventory.json'
OLD_MEASUREMENT = n.RUN/'a1/a1/measurement.json'
OLD_FAILURE = n.RUN/'c-successor-v3/n02-a1-failure.json'
MANIFEST = n.RUNTIME/'storage/_primus_metadata/release_manifest.json'
PROPOSAL = 'OKX_N2_RECOVERY_MEASUREMENT_PROPOSAL_20261114.md'
MANIFEST_PIN = 'dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
OLD_MEASUREMENT_PIN = '6dcac1d74e86d4a6625b0178aa9d31eddf6be332addecfb2b20567e81b75e9e6'
OLD_FAILURE_PIN = 'f589ef3c3275b9159fdf6b37775998a66636b7cb0bf817759745c0f13e2ad147'
TESTS = ['tests.test_okx_'+name for name in (
    'overnight_a1_exact', 'overnight_a1_pipeline', 'overnight_a1_meter',
    'overnight_a1_queries', 'overnight_n02_readiness', 'nonbook_input',
    'n204_offline_profile', 'n2_r1')]
# Non-refundable conservative preparation/controller/hash receipt allowance.
# Larger actual controller CPU/read is charged instead at finalization.
PREP_CPU, PREP_READ, PREP_OUT = 120, 64*MIB, 8*MIB


def fence(*, now, cpu, reads, output, temporary, context=None):
    ctx = context or sys.modules[__name__]
    require(all(type(x) in (int, float) and math.isfinite(x) and x >= 0
                for x in (now, cpu, reads, output, temporary)), 'R1_FINITE_ACCOUNTING')
    require(ctx.STARTED <= now < ctx.DEADLINE-60, 'R1_FIXED_CLOCK_FINALIZATION_RESERVE')
    require(cpu < 1140 and reads <= 16*GIB and output < GIB-8*MIB
            and temporary <= 2*GIB, 'R1_CUMULATIVE_LIMIT_FINALIZATION_RESERVE')


def resource_sample(cgroup):
    """Missing optional peak telemetry is explicit, never fabricated or fatal.

    Older kernels expose memory.current/max/events without memory.peak. The
    enforced memory.max remains mandatory in inside(); current and RSS are
    observations, NOT substitutes for an unavailable historical cgroup peak.
    """
    root = Path(cgroup); peak = root/'memory.peak'
    return dict(memory_current_bytes=int((root/'memory.current').read_text()),
        memory_peak_bytes=int(peak.read_text()) if peak.exists() else None,
        memory_peak_status='MEASURED' if peak.exists() else 'UNAVAILABLE_KERNEL_NO_MEMORY_PEAK',
        process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def source(*, context=None):
    ctx = context or sys.modules[__name__]
    names = sorted(closure(n.REPO, [getattr(ctx,'SOURCE_ROOT','tools/okx_overnight/n2_r1.py'),
        *[x.replace('.', '/')+'.py' for x in ctx.TESTS]]))
    raw = subprocess.check_output(['git', 'archive', '--format=tar', 'HEAD', '--', *names])
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        for item in archive:
            if item.isdir(): continue
            require(item.isfile() and item.name in names and item.size <= MIB, 'R1_COMMITTED_CODE_ONLY')
            files[item.name] = archive.extractfile(item).read()
    require(set(files) == set(names) and all(sha(n.REPO/k) == hashlib.sha256(v).hexdigest()
            for k, v in files.items()), 'R1_COMMITTED_CLOSURE_MATCHES_CHECKOUT')
    return pack(files)


def bootstrap(pin, mode, *, context=None):
    ctx = context or sys.modules[__name__]
    entrypoint = getattr(ctx,'ENTRYPOINT','tools.okx_overnight.n2_r1')
    require(entrypoint in ('tools.okx_overnight.n2_r1','tools.okx_overnight.n2_r2'), 'R1_NAMED_SOURCE_ENTRYPOINT')
    require(mode in ('fixture', 'measurement') and len(pin) == 64
            and all(c in '0123456789abcdef' for c in pin), 'R1_EXACT_BOOTSTRAP')
    return ['-I', '-B', '-c',
        "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        f"from {entrypoint} import inside;"+f"inside({mode!r})"]


def common_host(*, admission=False, context=None):
    ctx = context or sys.modules[__name__]
    require(time.time() < ctx.DEADLINE-60 and sha(MANIFEST) == MANIFEST_PIN
            and sha('/etc/primus-hmd-volume/policy.json') == POLICY
            and sha(IDENTITY) == '66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT,
            'R1_FIXED_AUTHORITY_POLICY_VOLUME_BOOT')
    health = monitor_health(n.RUNTIME/'state/monitoring/discord_monitor.json', time.time())
    require(health['healthy'], 'R1_MONITOR_FRESH_HEALTHY')
    mount = json.loads(subprocess.check_output(['sudo', '-n', '/usr/bin/python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=15))
    require(mount['status'] == 'ACTIVE_BINDINGS_VERIFIED', 'R1_ACTIVE_BINDINGS')
    return dict(health=health, mount=mount, host=a.host_admission(
        bulk=n.RUNTIME/'state/okx_historical', local=n.RUNTIME/'logs', headroom=admission))


def inside(mode, *, context=None):
    """Runs only from committed, hash-checked ZIP in the pinned offline image."""
    from collectors.okx.nonbook_input import measurement_key
    ctx = context or sys.modules[__name__]
    STARTED, DEADLINE, TESTS = ctx.STARTED, ctx.DEADLINE, ctx.TESTS
    os.umask(0o027)
    out = Path('/out'); reg = json.loads(Path('/registration.json').read_bytes())
    activation = json.loads(Path('/activation.json').read_bytes())
    require(reg['mode'] == mode and activation['started_epoch'] == STARTED
            and activation['deadline_epoch'] == DEADLINE and activation['owner_reply'] ==
            getattr(ctx,'OWNER_REPLY','Duyệt N2-R1 trong đúng các giới hạn trên'), 'R1_EXACT_APPROVED_ACTIVATION')
    for name, pin in reg['source_sha256'].items():
        require(sha(Path('/tmp/source')/name) == pin, 'R1_FROZEN_MEMBER')
    cg = meter.own_cgroup(); cpus, memory = (1, 2*GIB) if mode == 'fixture' else (2, 4*GIB)
    require(all((cg/k).read_text().strip() == v for k, v in {
        'cpu.max':f'{cpus*100000} 100000', 'memory.max':str(memory),
        'memory.swap.max':'0', 'pids.max':'128'}.items()), 'R1_ACTUAL_KERNEL_RESOURCE_LIMITS')
    kernel = kernel_facts()
    require(kernel['interfaces'] == ['lo'] and kernel['netns'] != reg['host_netns']
            and kernel['root_readonly'] and kernel['no_new_privileges'] == '1', 'R1_KERNEL_ISOLATION')
    end = threading.Event(); interrupts = QueryInterrupts(); logical = 0; latest = {}; last = 0
    def cpu():
        return int(dict(x.split() for x in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def guard(force=False):
        nonlocal latest, last
        interrupts.check()
        if not force and time.monotonic()-last < 2: return
        alloc = meter.allocation(out)
        latest = dict(cpu_seconds=cpu(), read_bytes=max(logical, meter.process_io()['rchar']),
            **alloc, **resource_sample(cg))
        fence(now=time.time(), cpu=reg['cpu_debit']+latest['cpu_seconds'],
            reads=reg['read_debit']+latest['read_bytes'],
            output=reg['output_debit']+latest['output_bytes'], temporary=latest['temp_bytes']+64*MIB,
            context=context)
        require(cpu() < reg['worker_cpu_cap']-60, 'R1_STAGE_CPU_RESERVE')
        require(sha('/manifest.json') == MANIFEST_PIN and sha('/identity.json') == activation['identity_sha256']
            and sha('/policy.json') == POLICY and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT,
            'R1_WORKER_PIN_DRIFT')
        require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'], 'R1_WORKER_MONITOR')
        a.host_admission(bulk=out, local='/local-check', headroom=False)
        atomic_json(out/'progress.json', dict(status='R1_RUNNING', mode=mode, measured=latest,
            updated_epoch=time.time(), deadline_epoch=DEADLINE))
        last = time.monotonic()
    def stop(*_):
        interrupts.stop('R1_WATCHDOG_OR_SIGNAL'); raise TimeoutError(interrupts.reason)
    signal.signal(signal.SIGUSR1, stop); signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGALRM, stop); signal.signal(signal.SIGXCPU, stop)
    signal.alarm(max(1, int(DEADLINE-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_CPU, (int(reg['worker_cpu_cap']-60), int(reg['worker_cpu_cap'])))
    def watch():
        while not end.wait(5):
            try: guard(True)
            except Exception:
                interrupts.stop('R1_WATCHDOG_FENCE'); os.kill(os.getpid(), signal.SIGUSR1); return
    # Guard writes are serialized: no atomic .tmp races with the main thread.
    mutex = threading.RLock(); raw_guard = guard
    def guard(force=False):
        with mutex: return raw_guard(force)
    threading.Thread(target=watch, daemon=True).start()
    passed = False; report = {}; started = time.monotonic()
    try:
        guard(True)
        if mode == 'fixture':
            suite = unittest.defaultTestLoader.loadTestsFromNames(TESTS); count = suite.countTestCases()
            result = unittest.TextTestRunner(verbosity=1).run(suite)
            require(result.wasSuccessful() and not result.skipped and result.testsRun == count
                    and result.testsRun >= 45, 'R1_MATCHING_REAL_CODECS_ZERO_SKIPS')
            report = dict(status='R1_MATCHING_FIXTURES_PASS_NOT_CANARY', tests_run=result.testsRun, skipped=0)
        else:
            require(sha('/inventory.json') == activation['input_inventory_sha256'], 'R1_SAME_INPUT_INVENTORY')
            bound = json.loads(Path('/inventory.json').read_bytes())
            require(bound['measurement_parts'] == 16 and 0 < bound['measurement_rows'] <= 65536
                    and len(bound['measurement']) == 8, 'R1_SAME16_SELECTORS_EIGHT_GROUPS')
            measurements = {}; (out/'pilot').mkdir()
            for ordinal, (group, item) in enumerate(sorted(bound['measurement'].items())):
                guard(True); before = meter.allocation(out); begun = time.monotonic()
                cpu_before = meter.process_measurement()['process_tree_cpu_seconds']
                sample = build([item['artifact']], out/'pilot'/f'group-{ordinal}', prefix='measurement',
                    guard=guard, interrupts=interrupts,
                    measurement_parts={measurement_key(item['artifact']['report_sha256'], p) for p in item['parts']},
                    read_cap=int(16*GIB-reg['read_debit']-logical-64*MIB),
                    temp_cap=2*GIB-64*MIB-before['temp_bytes'],
                    payload_cap=GIB-reg['output_debit']-before['output_bytes']-8*MIB,
                    index_cap=4*MIB, max_rows=65536, max_parts=65536)
                logical += sample['read_charged_bytes']; after = meter.allocation(out)
                measurements[group] = dict(scope='FULL_PIPELINE_MEASUREMENT_ONLY_NOT_ACCEPTANCE',
                    rows=sample['source_rows'], parts=sample['source_parts'],
                    cpu_seconds=meter.process_measurement()['process_tree_cpu_seconds']-cpu_before,
                    wall_seconds=time.monotonic()-begun, read_bytes=sample['read_charged_bytes'],
                    source_part_read_bytes=sample['source_part_read_bytes'],
                    temp_bytes=max(1, after['temp_bytes']-before['temp_bytes']),
                    output_bytes=max(1, after['output_bytes']-before['output_bytes']),
                    process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
                atomic_json(out/'groups.json', measurements); guard(True)
            require(sum(v['rows'] for v in measurements.values()) == bound['measurement_rows']
                    and sum(v['parts'] for v in measurements.values()) == 16, 'R1_SAMPLE_COUNTS_UNCHANGED')
            proof_reads = sum(g['raw_bytes']+g['private_ledger_bytes']+g['parquet_bytes'] for g in bound['groups'].values())
            old = activation['old_a1_debits']
            fit = fit_estimate(bound['groups'], measurements,
                already_cpu=old['cpu_seconds']+reg['cpu_debit']+cpu(),
                already_reads=old['read_bytes']+reg['read_debit']+logical+proof_reads,
                already_output=old['output_bytes']+reg['output_debit']+meter.allocation(out)['output_bytes'])
            fit['estimated_totals']['temp_bytes'] += old['temp_bytes']+meter.allocation(out)['temp_bytes']+512*MIB
            if fit['estimated_totals']['temp_bytes'] > 64*GIB and 'temp_bytes' not in fit['blocking_resources']:
                fit['blocking_resources'].append('temp_bytes')
            if fit['blocking_resources']: fit['status'] = 'STOP_A1_ESTIMATE_EXCEEDS_CAP'
            report = dict(status='R1_EIGHT_GROUP_MEASUREMENT_COMPLETE_NOT_ACCEPTANCE',
                groups=measurements, fit=fit, selection_parts=16, selection_rows=bound['measurement_rows'],
                old_measurement_sha256=OLD_MEASUREMENT_PIN, old_a1_debits=old)
        guard(True)
        for name, pin in reg['source_sha256'].items():
            require(sha(Path('/tmp/source')/name) == pin, 'R1_FROZEN_MEMBER_AFTER')
        passed = True
    except Exception as exc:
        report = dict(status='R1_STOP_RETAINED_NO_RETRY', error_type=type(exc).__name__, reason=str(exc)[:240])
    finally:
        end.set(); signal.alarm(0)
        import importlib.metadata
        if context is not None: report['status'] = report['status'].replace('R1_','R2_',1)
        final = dict(report, passed=passed, mode=mode, packet=getattr(ctx,'PACKET_ID','N2-R1'), kernel=kernel,
            accounting=dict(cpu_seconds=cpu(), read_bytes=max(logical, meter.process_io()['rchar']),
                **meter.allocation(out), **resource_sample(cg)),
            wall_seconds=time.monotonic()-started, codecs={k:importlib.metadata.version(k) for k in ('pyarrow','duckdb')},
            source_zip_sha256=reg['source_zip_sha256'], network_requests=0,
            consumer_released=False, source_accepted=False, live_canary_qualified=False, raw_deleted=0)
        a.exclusive_json(out/'result.json', final)
        print(json.dumps(dict(status=final['status'], passed=passed, mode=mode)), flush=True)
    raise SystemExit(0 if passed else 1)


def control(*, context=None):
    """Bobby ordinary-slot controller; no retry after any start is registered."""
    from tools.okx_overnight.n02_tests import normal_slot, inspect
    ctx = context or sys.modules[__name__]
    RUN, STARTED, DEADLINE = ctx.RUN, ctx.STARTED, ctx.DEADLINE
    packet = getattr(ctx,'PACKET_ID','N2-R1')
    def frozen_source(): return source(context=context)
    def host_check(**kwargs): return common_host(context=context,**kwargs)
    def command_bootstrap(pin,mode): return bootstrap(pin,mode,context=context)
    require(os.getuid() == 1000 and Path.cwd().resolve() == n.REPO
            and os.environ.get(getattr(ctx,'APPROVAL_ENV','PRIMUS_HMD_N2_R1_APPROVED')) == 'approved',
            'R1_BOBBY_APPROVAL_PROJECT')
    slot = normal_slot(); facts = host_check(admission=True)
    scope = meter.own_cgroup().name
    require(scope.startswith('primus-build-') and scope.endswith('.scope'), 'R1_OWN_BUILD_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',scope,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    require(not RUN.exists(), 'R1_ONE_NEW_ACTIVATION_NO_RETRY')
    require(sha(OLD_MEASUREMENT) == OLD_MEASUREMENT_PIN and sha(OLD_FAILURE) == OLD_FAILURE_PIN,
            'R1_OLD_EVIDENCE_UNCHANGED')
    old_manifest = n.RUN/'n203-v3/work/shadow/_primus_metadata/release_manifest.json'
    require(sha(old_manifest) == 'c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89',
            'R1_ACCEPTED_PREDECESSOR_MANIFEST')
    projection = a.manifest_projection(json.loads(old_manifest.read_bytes()), json.loads(MANIFEST.read_bytes()))
    frozen, pins = frozen_source(); pin = hashlib.sha256(frozen).hexdigest()
    RUN.mkdir(parents=True, mode=0o750)
    old_failure = json.loads(OLD_FAILURE.read_bytes())
    prior = old_failure['charged_resources']
    old_debits = dict(cpu_seconds=prior['cpu_seconds_charged'],read_bytes=prior['read_bytes_charged'],
        output_bytes=prior['output_bytes'],temp_bytes=prior['temp_bytes'])
    predecessor = None
    if context is not None:
        predecessor = ctx.predecessor()
        for key in old_debits: old_debits[key] += predecessor['debits'][key]
    activation = dict(status='OWNER_APPROVED_'+packet.replace('-','_')+'_OFFLINE_ONLY',
        owner_reply=getattr(ctx,'OWNER_REPLY','Duyệt N2-R1 trong đúng các giới hạn trên'),
        proposal_sha256=sha(n.REPO/getattr(ctx,'PROPOSAL',PROPOSAL)),
        proposal_commit=getattr(ctx,'PROPOSAL_COMMIT','b72b19f'),
        started_epoch=STARTED, registered_epoch=time.time(), deadline_epoch=DEADLINE,
        caps=dict(cpu_seconds=1200, read_bytes=16*GIB, temp_bytes=2*GIB, output_bytes=GIB, max_starts=2),
        input_inventory_sha256=sha(INVENTORY), old_measurement_sha256=OLD_MEASUREMENT_PIN,
        old_failure_sha256=OLD_FAILURE_PIN, old_a1_debits=old_debits, retained_predecessor=predecessor,
        manifest_sha256=MANIFEST_PIN, manifest_read_projection=projection, identity_sha256=sha(IDENTITY),
        source_commit=subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(),
        source_zip_sha256=pin, source_sha256=pins, admission=facts,
        prep_debit=dict(cpu_seconds=PREP_CPU, read_bytes=PREP_READ, output_bytes=PREP_OUT),
        old_receipts_mutated=False, prior_budgets_reset=False)
    a.exclusive_json(RUN/'activation.json', activation); a.exclusive_bytes(RUN/'source.zip', frozen)
    cpu_debit, read_debit = PREP_CPU, PREP_READ
    started = time.monotonic(); children = []; failure = None; accounted = set()
    try:
        with ExitStack() as stack:
            locks = [n.RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES]
            for path in locks:
                handle = stack.enter_context(path.open('r+')); fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
            for mode in ('fixture', 'measurement'):
                normal_slot(); host_check(admission=True)
                require(frozen_source()[1] == pins, 'R1_SOURCE_STILL_TESTED_COMMITTED')
                alloc = meter.allocation(RUN)
                fence(now=time.time(), cpu=cpu_debit, reads=read_debit, output=alloc['output_bytes']+PREP_OUT,
                      temporary=alloc['temp_bytes']+64*MIB,context=context)
                destination = RUN/mode; destination.mkdir(); (destination/'_tmp').mkdir()
                cpus, memory = (1, 2*GIB) if mode == 'fixture' else (2, 4*GIB)
                require(int(Path('/sys/fs/cgroup/primus.slice/primus-build.slice/memory.current').read_text())
                        +memory+256*MIB <= 8*GIB, 'R1_SHARED_ENVELOPE_HEADROOM')
                reg = dict(mode=mode, source_zip_sha256=pin, source_sha256=pins,
                    host_netns=os.readlink('/proc/self/ns/net'), cpu_debit=cpu_debit, read_debit=read_debit,
                    output_debit=alloc['output_bytes']+PREP_OUT,
                    worker_cpu_cap=min(300 if mode == 'fixture' else 1000, 1200-cpu_debit))
                regpath = RUN/f'{mode}-registration.json'; a.exclusive_json(regpath, reg)
                mounts = [(RUN/'source.zip','/source.zip',False),(regpath,'/registration.json',False),
                    (RUN/'activation.json','/activation.json',False),(destination,'/out',True),
                    (destination/'_tmp','/worker-tmp',True),(MANIFEST,'/manifest.json',False),
                    (IDENTITY,'/identity.json',False),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
                    (n.RUNTIME/'state/monitoring','/monitor',False),(n.RUNTIME/'logs','/local-check',False)]
                if mode == 'measurement': mounts += [(OUTPUT,'/t1',False),(INVENTORY,'/inventory.json',False)]
                command = ['sudo','-n','docker','run','-d','--pull','never','--name',f'primus-hmd-okx-{packet.lower()}-{mode}',
                    '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
                    '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus',str(cpus),
                    '--memory',str(memory),'--memory-swap',str(memory),'--pids-limit','128','--user','1000:1000',
                    '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=1',
                    '-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1',
                    '-e','OPENBLAS_NUM_THREADS=1']
                for src, dst, writable in mounts:
                    command += ['--mount', f'type=bind,src={src.resolve()},dst={dst}'+('' if writable else ',readonly')]
                command += ['--entrypoint','python',IMAGE,*command_bootstrap(pin,mode)]
                a.exclusive_json(RUN/f'{mode}-start.json', dict(command=command, mounts=[
                    dict(source=str(src.resolve()),destination=dst,writable=rw) for src,dst,rw in mounts],
                    started_epoch=time.time(), no_retry=True))
                stage_started = time.monotonic()
                cid = subprocess.check_output(command, text=True, timeout=30).strip(); children.append(cid)
                a.exclusive_json(RUN/f'{mode}-launch.json', dict(container_id=cid))
                try:
                    while True:
                        actual = inspect(cid)
                        if not actual['State']['Running']: break
                        host_check(); alloc = meter.allocation(RUN)
                        progress = destination/'progress.json'
                        if progress.exists():
                            measured = json.loads(progress.read_bytes())['measured']
                            fence(now=time.time(), cpu=cpu_debit+measured['cpu_seconds'],
                                reads=read_debit+measured['read_bytes'], output=alloc['output_bytes']+PREP_OUT,
                                temporary=alloc['temp_bytes']+64*MIB,context=context)
                        else: require(time.monotonic()-stage_started < 60, 'R1_BOOTSTRAP_PROGRESS_REQUIRED')
                        time.sleep(5)
                except BaseException:
                    subprocess.run(['sudo','-n','docker','stop','--time','10',cid], check=False, timeout=20)
                    raise
                a.exclusive_json(RUN/f'{mode}-actual-terminal.json', actual)
                log = subprocess.check_output(['sudo','-n','docker','logs',cid], stderr=subprocess.STDOUT, timeout=15)
                require(len(log) <= MIB, 'R1_BOUNDED_LOG'); a.exclusive_bytes(RUN/f'{mode}-container.log', log)
                state, host, config = actual['State'], actual['HostConfig'], actual['Config']
                result_path = destination/'result.json'
                if result_path.exists():
                    result = json.loads(result_path.read_bytes())
                    cpu_debit += math.ceil(result['accounting']['cpu_seconds'])+2
                    read_debit += result['accounting']['read_bytes']+MIB
                    accounted.add(mode)
                else:
                    # Never refund an unaccounted start or mistake a missing
                    # result for zero IO. Consume its remaining packet ceiling.
                    cpu_debit += reg['worker_cpu_cap']; read_debit = 16*GIB
                    require(False, 'R1_MISSING_ACCOUNTING_CONSERVATIVE_CAP_CHARGED')
                require(state['Status']=='exited' and state['ExitCode']==0 and not state['Error'] and
                    not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
                    and actual['RestartCount']==0, 'R1_ACTUAL_CLEAN_TERMINAL')
                if mode == 'fixture':
                    qualification = validate(actual,result['kernel'],container_id=cid,
                        command=command_bootstrap(pin,mode),host_netns=reg['host_netns'])
                else:
                    qualification = validate(actual,result['kernel'],container_id=cid,
                        command=command_bootstrap(pin,mode),host_netns=reg['host_netns'],resource_profile=(2,4*GIB))
                    qualification['actual_resource_profile']='2CPU_4GiB_VERIFIED_SEPARATELY'
                observed = {x['Destination']:(x['Source'],x['RW']) for x in actual['Mounts'] if x['Type']=='bind'}
                expected = {dst:(str(src.resolve()),rw) for src,dst,rw in mounts}
                require(observed == expected and result['passed'] is True and result['source_zip_sha256']==pin,
                        'R1_EXACT_MOUNTS_MATCHING_RESULT')
                require(frozen_source()[1] == pins, 'R1_SAME_SOURCE_AFTER_WORKER')
                a.exclusive_json(RUN/f'{mode}-qualification.json', dict(qualification,
                    result_sha256=sha(destination/'result.json'),container_id=cid,
                    cpu_seconds_charged=cpu_debit,read_bytes_charged=read_debit))
                print(json.dumps(dict(mode=mode,status=result['status'],cpu_seconds_charged=cpu_debit,
                    read_bytes_charged=read_debit)), flush=True)
    except Exception as exc:
        failure = dict(error_type=type(exc).__name__,reason=str(exc)[:240])
    finally:
        # Include resources of a failed stage even when an outer guard raised
        # before its ordinary terminal/result branch. Never retry that start.
        for mode in ('fixture','measurement'):
            if (RUN/f'{mode}-start.json').exists() and mode not in accounted:
                path = RUN/mode/'result.json'
                if path.exists():
                    debit = json.loads(path.read_bytes())['accounting']
                    cpu_debit += math.ceil(debit['cpu_seconds'])+2
                    read_debit += debit['read_bytes']+MIB
                else:
                    cpu_debit = max(cpu_debit,1200); read_debit = max(read_debit,16*GIB)
        own = meter.process_measurement(); alloc = meter.allocation(RUN)
        # PREP covers bounded source preparation; add the controller's actual
        # tree costs conservatively as well rather than refunding this allowance.
        charged_cpu = cpu_debit+own['process_tree_cpu_seconds']
        charged_read = read_debit+own['process_io']['rchar']
        label=packet.split('-')[-1]
        completion = dict(status=label+('_COMPLETE_MEASUREMENT_ONLY' if failure is None else '_STOP_NO_RETRY'),
            packet=packet, failure=failure, container_ids=children, cpu_seconds_charged=charged_cpu,
            read_bytes_charged=charged_read, **alloc, output_allowance_bytes=PREP_OUT,
            elapsed_since_activation_seconds=time.time()-STARTED, source_zip_sha256=pin,
            within_new_caps=charged_cpu<=1200 and charged_read<=16*GIB and
                alloc['output_bytes']+PREP_OUT<=GIB and alloc['temp_bytes']+64*MIB<=2*GIB and time.time()<=DEADLINE,
            prior_budgets_reset=False, network_requests=0, consumer_released=False,
            source_accepted=False, live_canary_qualified=False, raw_deleted=0)
        a.exclusive_json(RUN/'completion.json', completion); print(json.dumps(completion), flush=True)
    return 0 if failure is None else 1


if __name__ == '__main__':
    raise SystemExit(control())
