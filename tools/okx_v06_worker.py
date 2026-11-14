"""Finite approved V06 IO worker; no publication, timer or shared heavy lease.

The immutable launcher supplies authority/source/plan pins.  This worker only
mutates its private output generation, reuses the durable native page journal,
and accounts startup diagnostics and capture under the same finite envelope.
"""
from __future__ import annotations

from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import time
import zipfile

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import require
from tools.okx_overnight.a1_meter import own_cgroup, process_io

GIB, MIB = 1024**3, 1024**2
ROOT = Path('/output')
APPROVED_CAPS = dict(cpus=0.5, memory_bytes=GIB, wall_seconds=72*3600,
    cpu_seconds=50000, attempts=150000, response_bytes=16*GIB,
    read_bytes=512*GIB, output_bytes=64*GIB, temp_bytes=8*GIB)
METADATA_RESERVE = 16*MIB


def control_path(root, attempt, *, settled_recovery=False):
    """Legacy two starts, or the separate explicitly approved third start."""
    require(type(settled_recovery) is bool and isinstance(attempt, str)
        and (attempt in {'1', '2'} or attempt == '3' and settled_recovery),
        'V06_ONLY_APPROVED_CAPTURE_STARTS')
    return Path(root) if attempt == '1' else Path(root)/('attempt-'+attempt)


def validate_registration(reg, *, now, attempt=1):
    """Pure immutable grant validation, not runtime admission or authority."""
    require(reg.get('caps') == APPROVED_CAPS, 'V06_EXACT_APPROVED_ENVELOPE')
    require(type(reg.get('started_epoch')) in (int, float)
        and type(reg.get('deadline_epoch')) in (int, float)
        and reg['deadline_epoch'] == reg['started_epoch']+APPROVED_CAPS['wall_seconds']
        and reg['started_epoch'] <= now < reg['deadline_epoch']-60,
        'V06_PREP_INCLUSIVE_FINITE_CLOCK')
    require(type(reg.get('prep_cpu_debit')) in (int, float)
        and 600 <= reg['prep_cpu_debit'] < APPROVED_CAPS['cpu_seconds']-60
        and type(reg.get('prep_read_debit')) is int
        and 256*MIB <= reg['prep_read_debit'] < APPROVED_CAPS['read_bytes'],
        'V06_PREPARATION_COSTS_NEVER_RESET')
    for key in ('source_zip_sha256', 'plan_sha256', 'authority_sha256',
                'manifest_sha256', 'policy_sha256', 'identity_sha256'):
        value = reg.get(key)
        require(isinstance(value, str) and len(value) == 64
            and all(c in '0123456789abcdef' for c in value), 'V06_EXACT_INPUT_PINS')
    require(isinstance(reg.get('pins'), dict) and reg['pins'], 'V06_FROZEN_SOURCE_MEMBERS')
    require(type(reg.get('output_device')) is int and isinstance(reg.get('boot_id'), str)
        and reg['boot_id'], 'V06_EXPLICIT_BOOT_AND_OUTPUT_DEVICE')
    require(type(attempt) is int and attempt in {1, 2, 3}
        and type(reg.get('capture_start_number', 1)) is int
        and reg.get('capture_start_number', 1) == attempt, 'V06_REGISTRATION_START_BINDING')
    prior_cpu = reg.get('prior_attempt_cpu_debit', 0)
    prior_read = reg.get('prior_attempt_read_debit', 0)
    require(type(prior_cpu) in (int, float) and 0 <= prior_cpu < float('inf')
        and type(prior_read) is int and prior_read >= 0
        and reg['prep_cpu_debit']+prior_cpu < APPROVED_CAPS['cpu_seconds']-60
        and reg['prep_read_debit']+prior_read < APPROVED_CAPS['read_bytes']-8*MIB,
        'V06_PRIOR_ATTEMPT_COSTS_REMAIN_DEBITED')
    if attempt == 1:
        require(prior_cpu == prior_read == 0, 'V06_INITIAL_START_HAS_NO_RETRY_IDENTITY')
    else:
        previous = reg.get('retry_of_source_zip_sha256')
        require(isinstance(previous, str) and len(previous) == 64
            and all(c in '0123456789abcdef' for c in previous)
            and 'prior_attempt_cpu_debit' in reg and 'prior_attempt_read_debit' in reg,
            'V06_CORRECTIVE_START_REQUIRES_PRIOR_SOURCE_AND_COSTS')
    if attempt == 3:
        from tools.okx_v06_recovery_contract import validate_grant
        validate_grant(reg)


def finite_costs(reg, *, now, kernel_cpu, process_cpu, actual_rchar,
                 read_decode, retained_output):
    """O(1) conservative fences; no full-directory walk on each page."""
    require(all(type(v) in (int, float) and 0 <= v < float('inf') for v in
        (now, kernel_cpu, process_cpu, actual_rchar, read_decode, retained_output)),
        'V06_FINITE_NONNEGATIVE_COSTS')
    cpu = reg['prep_cpu_debit']+reg.get('prior_attempt_cpu_debit', 0)+max(kernel_cpu, process_cpu)
    reads = reg['prep_read_debit']+reg.get('prior_attempt_read_debit', 0)+actual_rchar+read_decode
    output = retained_output+METADATA_RESERVE
    require(now < reg['deadline_epoch']-60, 'V06_WALL_FINALIZATION_RESERVE')
    require(cpu < APPROVED_CAPS['cpu_seconds']-60, 'V06_CUMULATIVE_CPU_CAP')
    require(reads < APPROVED_CAPS['read_bytes']-8*MIB, 'V06_CUMULATIVE_READ_DECODE_CAP')
    require(output < APPROVED_CAPS['output_bytes']-32*MIB, 'V06_CUMULATIVE_ALL_OUTPUT_CAP')
    return dict(cpu_seconds_charged=cpu, read_and_decoded_bytes=reads,
        all_output_bytes_upper_bound=output, metadata_reserve_bytes=METADATA_RESERVE,
        temp_bytes_upper_bound=128*MIB, consumer_released=False)


def kernel_profile(group, *, status=None, mounts=None):
    """Actual in-container kernel facts; missing memory.peak stays unknown."""
    expected = {'cpu.max': '50000 100000', 'memory.max': str(GIB),
        'memory.swap.max': '0', 'pids.max': '128'}
    actual = {key: (group/key).read_text().strip() for key in expected}
    require(actual == expected, 'V06_ACTUAL_KERNEL_RESOURCE_CAPS')
    status = Path('/proc/self/status').read_text() if status is None else status
    values = dict(line.split(':', 1) for line in status.splitlines() if ':' in line)
    require(int(values['CapEff'].strip(), 16) == 0
        and values['NoNewPrivs'].strip() == '1', 'V06_ACTUAL_KERNEL_SECURITY')
    mounts = Path('/proc/self/mounts').read_text() if mounts is None else mounts
    roots = [line.split() for line in mounts.splitlines() if len(line.split()) >= 4
        and line.split()[1] == '/']
    require(len(roots) == 1 and 'ro' in roots[0][3].split(','), 'V06_ACTUAL_READ_ONLY_ROOT')
    require(os.getuid() == os.geteuid() == 1000, 'V06_ACTUAL_BOBBY_UID')
    return dict(status='ACTUAL_KERNEL_PROFILE_PASS', cgroup=actual, effective_capabilities=0,
        no_new_privileges=True, read_only_root=True, uid=1000)


def startup_diagnostic(root):
    """One tiny native/Arrow roundtrip, not a heavy legacy suite or A1 audit."""
    from dataclasses import asdict
    from decimal import Decimal
    from collectors.okx.venue_bars import Instrument, MINUTE
    from collectors.okx.venue_journal import encoded
    from collectors.okx.venue_native_rest import MinuteRequest, NativeMinuteJournal
    before = time.process_time()
    stamp = 1688140800000
    req = MinuteRequest('minute', asdict(Instrument('BTC-USDT-SWAP', 'SWAP', 'BTC', 'USDT')),
        stamp, stamp+MINUTE)
    fixture = [str(stamp), '30066.4', '30069', '30022.1', '30028.8',
        '22959', '229.59', '6897061.685', '1']
    with NativeMinuteJournal(root, guard=lambda: None) as journal:
        binding = journal.window(req)
        value = journal.ingest(binding, encoded(dict(code='0', data=[fixture])),
            observed_ms=stamp+2*MINUTE)
        require(value['written'] == 1 and value['revisions'] == 0
            and value['status'] == 'REQUEST_BOUNDARY_REACHED'
            and journal.audit(binding)['rows'] == 1, 'V06_STARTUP_NATIVE_ROUNDTRIP')
        normalized = req.normalize(fixture, observed_ms=stamp+2*MINUTE, source_sha256='a'*64)
        require(normalized['volume'] == Decimal('229.59')
            and normalized['volume_native'] == Decimal('22959')
            and normalized['quote_volume'] == Decimal('6897061.685'), 'V06_STARTUP_EXACT_NATIVE_UNITS')
    elapsed = time.process_time()-before
    require(elapsed <= 2, 'V06_STARTUP_DIAGNOSTIC_CPU_CAP')
    return dict(status='ONE_PAGE_STARTUP_DIAGNOSTIC_PASS', rows=1, cpu_seconds=elapsed,
        exact_native_base_quote=True, exact_parquet_readback=True,
        full_legacy_suite_run=False, acceptance_pass=False)


def validate_host_admission(value, *, registration_sha256, source_zip_sha256, hostname):
    """Bind the launcher's real Docker profile proof before any public IO."""
    require(isinstance(value, dict) and value.get('profile_pass') is True
        and value.get('registration_sha256') == registration_sha256
        and value.get('source_zip_sha256') == source_zip_sha256,
        'V06_ACTUAL_HOST_PROFILE_ADMISSION_REQUIRED')
    cid = value.get('container_id')
    require(isinstance(cid, str) and len(cid) == 64
        and all(c in '0123456789abcdef' for c in cid) and hostname == cid[:12],
        'V06_HOST_ADMISSION_ACTUAL_CONTAINER_BINDING')


def run():
    from collectors.okx.venue_full_capture import FullCaptureTransport, run_capture
    os.umask(0o027)
    attempt_text = os.environ.get('PRIMUS_HMD_V06_ATTEMPT', '1')
    recovery = os.environ.get('PRIMUS_HMD_V06_SETTLED_RECOVERY') == 'approved'
    require(not recovery or attempt_text == '3', 'V06_R_SEPARATE_THIRD_START_ONLY')
    control = control_path(ROOT, attempt_text, settled_recovery=recovery)
    attempt = int(attempt_text)
    require(control.is_dir() and not control.is_symlink(), 'V06_EXISTING_CONTROL_DIRECTORY_REQUIRED')
    reg = json.loads((control/'registration.json').read_bytes())
    registration_pin = sha(control/'registration.json')
    validate_registration(reg, now=time.time(), attempt=attempt)
    if recovery:
        from tools.okx_v06_recovery_contract import carry_costs
        previous = ROOT/'attempt-2'
        require(sha(previous/'registration.json') == reg['predecessor_registration_sha256']
            and sha(previous/'result.json') == reg['predecessor_result_sha256']
            and sha(ROOT/'transport/budget.json') == reg['retained_transport_budget_sha256'],
            'V06_R_IMMUTABLE_PREDECESSOR_AND_SETTLED_BUDGET')
        expected = carry_costs(json.loads((previous/'registration.json').read_bytes()),
            json.loads((previous/'result.json').read_bytes()), now=time.time())
        require(all(reg.get(k) == v for k, v in expected.items()),
            'V06_R_ALL_PREVIOUS_COSTS_AND_GRANT_EXACT')
    require(sha('/source.zip') == reg['source_zip_sha256']
        and sha(ROOT/'plan.json') == reg['plan_sha256'], 'V06_FROZEN_SOURCE_AND_PLAN')
    with zipfile.ZipFile('/source.zip') as archive:
        for name, pin in reg['pins'].items():
            require(hashlib.sha256(archive.read(name)).hexdigest() == pin, 'V06_FROZEN_SOURCE_MEMBER')
    plan = json.loads((ROOT/'plan.json').read_bytes())
    require(plan['authority_sha256'] == reg['authority_sha256'], 'V06_PLAN_AUTHORITY_BINDING')
    group = own_cgroup()
    kernel = kernel_profile(group)
    atomic_json(control/'kernel.json', kernel)
    last_check = -float('inf')
    last_progress = -float('inf')
    transport = None
    latest = {}
    progress = {}
    failure = None
    capture = None
    diagnostic = None
    start_token = str(time.time_ns())

    def measurement():
        usage = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        accounting = transport.resources() if transport is not None else dict(output_bytes=0, decoded_bytes=0)
        retained = accounting['output_bytes']
        # A fixed number of SQLite files, not a walk through all captured pages.
        for kind in ('minute', 'metrics'):
            for suffix in ('', '-wal', '-shm', '-journal'):
                path = ROOT/'capture'/kind/('journal.sqlite'+suffix)
                if path.exists():
                    stat = path.stat()
                    retained += max(stat.st_size, stat.st_blocks*512)
        return finite_costs(reg, now=time.time(), kernel_cpu=int(usage['usage_usec'])/1e6,
            process_cpu=time.process_time(), actual_rchar=process_io()['rchar'],
            read_decode=accounting['decoded_bytes'], retained_output=retained)

    def immutable():
        require(sha('/canonical/release_manifest.json') == reg['manifest_sha256']
            and sha(control/'registration.json') == registration_pin
            and sha(ROOT/'plan.json') == reg['plan_sha256']
            and sha('/policy.json') == reg['policy_sha256']
            and sha('/identity.json') == reg['identity_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == reg['boot_id']
            and ROOT.stat().st_dev == reg['output_device'], 'V06_PIN_BOOT_ACTIVE_DEVICE_DRIFT')
        require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'],
            'V06_FRESH_MONITOR_REQUIRED')
        for path, floor in ((ROOT, 305+72), (Path('/local-check'), 105)):
            stat = os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize >= floor*GIB and stat.f_favail >= 100000,
                'V06_DISK_RESERVE_OR_INODE_FLOOR')
        available = int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
        require(available >= 4*GIB, 'V06_HOST_MEMORY_FLOOR')

    def guard():
        nonlocal last_check, latest
        # Cheap hard limits run for every page/read; bounded metadata probes
        # run every ten seconds, never an O(number-of-pages) allocation walk.
        require(time.time() < reg['deadline_epoch']-60, 'V06_WALL_FINALIZATION_RESERVE')
        require(time.process_time()+reg['prep_cpu_debit']+reg.get('prior_attempt_cpu_debit', 0)
            < APPROVED_CAPS['cpu_seconds']-60,
            'V06_FAST_CPU_CAP')
        latest = measurement()
        if time.monotonic()-last_check < 10:
            return
        immutable()
        last_check = time.monotonic()
        atomic_json(control/'heartbeat.json', dict(status='V06_RUNNING_PRIVATE_NOT_RELEASED',
            at_epoch=time.time(), deadline_epoch=reg['deadline_epoch'], resources=latest,
            progress=progress, capture_start_number=attempt, consumer_released=False))

    def emit(value):
        nonlocal progress, last_progress
        progress = value
        if time.monotonic()-last_progress >= 5:
            atomic_json(control/'progress.json', dict(status='V06_CAPTURE_PRIVATE_CANDIDATE',
                at_epoch=time.time(), progress=value, consumer_released=False))
            last_progress = time.monotonic()

    def stop(*_):
        raise TimeoutError('V06_FINITE_SIGNAL_STOP_RETAIN_CHECKPOINT_AND_COSTS')

    for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGXCPU):
        signal.signal(sig, stop)
    signal.alarm(max(1, int(reg['deadline_epoch']-time.time())-30))
    available_cpu = int(APPROVED_CAPS['cpu_seconds']-reg['prep_cpu_debit']
        -reg.get('prior_attempt_cpu_debit', 0))
    resource.setrlimit(resource.RLIMIT_CPU, (available_cpu-30, available_cpu-5))
    try:
        with ExitStack() as stack:
            lease = stack.enter_context((ROOT/'capture-writer.lock').open('a+'))
            fcntl.flock(lease, fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard()
            exclusive_file(control/('worker-start-'+start_token+'.json'), json.dumps(dict(epoch=time.time(), pid=os.getpid(),
                source_zip_sha256=reg['source_zip_sha256'], authority_sha256=reg['authority_sha256'],
                private_io_exception=True, no_heavy_shared_lease=True), sort_keys=True).encode())
            diagnostic = startup_diagnostic(control/('startup-diagnostic-'+start_token))
            atomic_json(control/'startup-diagnostic.json', diagnostic)
            guard()
            admission_deadline = min(time.monotonic()+60,
                time.monotonic()+max(0, reg['deadline_epoch']-time.time()-60))
            while not (control/'host-admitted.json').exists():
                guard()
                require(time.monotonic() < admission_deadline, 'V06_HOST_ADMISSION_TIMEOUT_NO_GET')
                time.sleep(0.25)
            validate_host_admission(json.loads((control/'host-admitted.json').read_bytes()),
                registration_sha256=sha(control/'registration.json'),
                source_zip_sha256=reg['source_zip_sha256'],
                hostname=Path('/etc/hostname').read_text().strip())
            transport = FullCaptureTransport(ROOT/'transport', guard,
                authority_sha256=reg['authority_sha256'])
            capture_plan = {key: plan[key] for key in ('minute', 'metrics', 'authority_sha256')}
            capture = run_capture(ROOT/'capture', capture_plan, transport=transport, guard=guard,
                progress=emit, recover_settled_sources=recovery)
            latest = measurement()
            immutable()
    except BaseException as exc:
        failure = dict(type=type(exc).__name__, code=str(exc)[:240])
    finally:
        signal.alarm(0)
        try:
            latest = measurement()
        except BaseException as exc:
            failure = failure or dict(type=type(exc).__name__, code=str(exc)[:240])
        # Preserve actual final observations separately, including after a
        # hard fence stopped work. Guard enforcement above is never weakened.
        final_cpu_stat = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        final_process = dict(kernel_cpu_seconds=int(final_cpu_stat['usage_usec'])/1e6,
            process_cpu_seconds=time.process_time(), process_io=process_io(),
            prep_cpu_debit=reg['prep_cpu_debit'], prep_read_debit=reg['prep_read_debit'],
            prior_attempt_cpu_debit=reg.get('prior_attempt_cpu_debit', 0),
            prior_attempt_read_debit=reg.get('prior_attempt_read_debit', 0),
            transport_resources=transport.resources() if transport is not None else None)
        current = int((group/'memory.current').read_text())
        peak = group/'memory.peak'
        result = dict(status='V06_STOPPED_RETAIN_ALL_NOT_RELEASED' if failure else
            'V06_FINITE_CAPTURE_FINISHED_NOT_ACCEPTED', failure=failure, at_epoch=time.time(),
            deadline_epoch=reg['deadline_epoch'], source_zip_sha256=reg['source_zip_sha256'],
            capture_start_number=attempt,
            plan_sha256=reg['plan_sha256'], authority_sha256=reg['authority_sha256'],
            startup_diagnostic=diagnostic, capture=capture, resources=latest,
            final_observed_resources=final_process,
            budget=transport.state if transport is not None else None,
            cgroup_memory_current_bytes=current,
            cgroup_memory_peak_bytes=int(peak.read_text()) if peak.exists() else None,
            cgroup_memory_peak_status='KERNEL_MEASURED' if peak.exists() else 'UNAVAILABLE_NOT_INVENTED',
            consumer_released=False, full_history_verified=False, raw_deleted=0,
            permanent_updater=False, canonical_writes=0)
        atomic_json(control/'result.json', result)
        print(json.dumps(dict(status=result['status'], failure=failure, resources=latest,
            budget=result['budget'], consumer_released=False)), flush=True)
        if transport is not None:
            transport.close()
    if failure:
        raise SystemExit(1)


if __name__ == '__main__':
    run()
