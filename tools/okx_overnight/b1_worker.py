"""One frozen B1 capture. Separate authority; old N01 and later N gates intact."""
from contextlib import ExitStack
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import threading
import time
import zipfile

from collectors.okx.history_ingest import encoded, exclusive_file
from collectors.okx.nonbook_batch import encode_zip
from collectors.okx.nonbook_r2 import RecoveryMonitor
from collectors.okx.nonbook_t1 import inventory, INVENTORY, require
from collectors.okx.nonbook_transport import ArchiveDownloads, CEILINGS, public_archive_opener
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import b1_authority as b, n01_batch
from tools.okx_overnight.a1_meter import allocation, own_cgroup, process_io


def completion_result(summary, **facts):
    """Compose a private receipt without duplicating transport-owned fields.

    This does not attest a process exit or grant acceptance/recovery authority.
    Keep transport costs and safety flags unchanged; a new field collision is
    an explicit failure rather than a silent overwrite.
    """
    require(not set(summary).intersection(facts), 'B1_COMPLETION_FIELD_COLLISION')
    require(summary['raw_deleted'] == 0 and summary['consumer_released'] is False
        and summary['prior_budgets_reset'] is False, 'B1_COMPLETION_PRIVATE_TRANSPORT')
    require(summary['captured_files'] == len(facts['files']) == 248,
        'B1_EXACT248_REQUIRED')
    return dict(summary, **facts)


def main(*, authority=b, generation='n01-b1', pilot_factory=None):
    b = authority
    os.umask(0o027)
    root, run = Path('/output'), Path('/n')
    reg = json.loads((run/(generation+'-registration.json')).read_bytes())
    amended = reg['amendment']; deadline = amended['deadline_epoch']
    stopped = threading.Event(); watchdog_error = []; cgroup = None
    completed = 183; logical_reads = 0; last = -float('inf'); last_walk = -float('inf')
    output_bytes = b.OUTPUT_DEBIT; monitor = None; prefix = None; started = time.monotonic(); pilot = None
    original = json.loads((root/'registration.json').read_bytes())
    resource.setrlimit(resource.RLIMIT_CPU, (60000-amended['prior_cpu_seconds_charged']-30,
                                          60000-amended['prior_cpu_seconds_charged']))
    resource.setrlimit(resource.RLIMIT_FSIZE, (4*b.GIB, 4*b.GIB))

    def cpu():
        usage = resource.getrusage(resource.RUSAGE_SELF); child = resource.getrusage(resource.RUSAGE_CHILDREN)
        kernel = int(dict(line.split() for line in (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6 if cgroup else 0
        return amended['prior_cpu_seconds_charged']+max(kernel,
            usage.ru_utime+usage.ru_stime+child.ru_utime+child.ru_stime)

    def reads():
        return amended['prior_read_bytes_charged']+max(logical_reads, process_io()['rchar'])

    def size():
        # Disjoint roots; count all successful/failed payloads, temp and controls.
        facts = [allocation(path) for path in (root, run, Path('/tmp'))]
        return max(b.OUTPUT_DEBIT, sum(max(f['logical_bytes'], f['allocated_bytes']) for f in facts))+2*1024**2

    def metrics(fresh=False):
        nonlocal output_bytes,last_walk
        if fresh:output_bytes=size();last_walk=time.monotonic()
        return dict(cpu=cpu(), reads=reads(), output=output_bytes, rchar=process_io()['rchar'],
            wall=time.monotonic(), now=time.time(), peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)

    def hard_guard(force=False):
        nonlocal last, last_walk, output_bytes
        # Row-path arithmetic only. Kernel/IO samples are coalesced and the
        # independent watchdog enforces the same caps during long hashes/SQL.
        require(time.time() < deadline-60 and
            time.process_time()+amended['prior_cpu_seconds_charged'] < 59940,
            'B1_FAST_WALL_CPU_RESERVE')
        if not force and time.monotonic()-last < 2:
            return
        b.fence(now=time.time(), amended=amended, cpu=cpu(), reads=reads(), output=output_bytes)
        if pilot is not None: pilot.check()
        require(sha('/canonical/release_manifest.json') == b.MANIFEST
            and sha('/identity.json') == b.IDENTITY_SHA and sha('/policy.json') == reg['policy_sha256']
            and root.stat().st_dev == run.stat().st_dev == reg['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == b.BOOT,
            'B1_AUTHORITY_BIND_CLOCK_DRIFT')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024 >= 4*b.GIB,
            'B1_HOST_MEMORY_FLOOR')
        for path, floor in ((root, 305), (Path('/local-check'), 105)):
            st = os.statvfs(path)
            require(st.f_bavail*st.f_frsize >= floor*b.GIB and st.f_favail >= 100000,
                'B1_DISK_INODE_FLOOR')
        if time.monotonic()-last_walk >= 30:
            output_bytes = size(); last_walk = time.monotonic()
            b.fence(now=time.time(), amended=amended, cpu=cpu(), reads=reads(), output=output_bytes)
        atomic_json(run/(generation+'-progress.json'), dict(status='RUNNING_'+generation.upper()+'_PRIVATE_NOT_ACCEPTED',
            completed_files=completed, total_cpu_seconds_charged=cpu(), read_bytes_charged=reads(),
            read_basis='PRIOR_PLUS_MAX_LOGICAL_AND_PROCESS_TREE_RCHAR', all_output_bytes=output_bytes,
            deadline_epoch=deadline, at_epoch=time.time(), consumer_released=False, raw_deleted=0))
        last = time.monotonic()

    def signal_stop(sig, *_):
        raise TimeoutError(watchdog_error[0] if watchdog_error else 'B1_SIGNAL_FINALIZATION:'+str(sig))

    for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGINT, signal.SIGXCPU, signal.SIGUSR1):
        signal.signal(sig, signal_stop)
    signal.alarm(max(1, int(deadline-time.time()-60)))

    def watchdog():
        while not stopped.wait(2):
            try:
                b.fence(now=time.time(), amended=amended, cpu=cpu(), reads=reads(), output=output_bytes)
                if pilot is not None: pilot.check()
            except Exception as exc:
                watchdog_error.append(str(exc)[:200]); os.kill(os.getpid(), signal.SIGUSR1); return

    def event(value):
        atomic_json(run/(generation+'-monitor.json'), value)
        print(json.dumps(value, sort_keys=True), flush=True)

    monitor = RecoveryMonitor(Path('/monitor/discord_monitor.json'), hard_guard, event)
    guard = monitor.check

    def emit(value):
        nonlocal completed, last_walk
        completed = value['completed_files']; last_walk = -float('inf')
        guard(True); print(json.dumps(value, sort_keys=True), flush=True)

    def remaining_output():
        nonlocal output_bytes, last_walk
        output_bytes = size(); last_walk = time.monotonic(); guard(True)
        return 48*b.GIB-output_bytes

    def encoder(path, *args, **kwargs):
        nonlocal logical_reads
        with zipfile.ZipFile(path) as archive:
            logical_reads += sum(i.file_size for i in archive.infolist())+2*path.stat().st_size
        guard(True)
        result = encode_zip(path, *args, **kwargs)
        logical_reads += result['private_ledger_bytes']+sum(p['bytes'] for p in result['parts'])
        guard(True)
        return result

    try:
        cgroup = own_cgroup()
        require(all((cgroup/k).read_text().strip() == v for k,v in {
            'cpu.max':'200000 100000', 'memory.max':str(2*b.GIB), 'memory.swap.max':'0', 'pids.max':'128'}.items()),
            'B1_KERNEL_CAPS')
        b.validate_amendment(original['deadline_epoch'], amended, packet_sha256=b.ORIGINAL,
            inventory_sha256=INVENTORY, now=time.time())
        require(sha(run/(generation+'-source.zip')) == reg['source_zip_sha256']
            and sha(run/(generation+'-amendment.json')) == reg['amendment_sha256']
            and json.loads((run/(generation+'-amendment.json')).read_bytes()) == amended
            and sha(run/(generation+'-old-terminal.json')) == reg['old_terminal_sha256'], 'B1_FROZEN_CONTROL')
        for name, pin in reg['source_sha256'].items():
            p = Path('/tmp/source')/name
            require(not Path(name).is_absolute() and '..' not in Path(name).parts
                and p.resolve() == p and sha(p) == pin, 'B1_EXTRACTED_SOURCE_PIN')
        with ExitStack() as stack:
            for i in range(5):
                handle = stack.enter_context(open('/lease'+str(i), 'r+'))
                fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(True)
            terminal = b.review_terminal(root, run, json.loads((run/(generation+'-old-terminal.json')).read_bytes()), image=reg['image'])
            require(terminal == reg['terminal_review'], 'B1_TERMINAL_REVIEW_DRIFT')
            exclusive_file(run/(generation+'-started.json'), encoded(dict(at_epoch=time.time(), pid=os.getpid())))
            threading.Thread(target=watchdog, daemon=True).start()
            plan, tasks, urls, _ = inventory('/s1', original['catalog_sha256'])
            require(tasks == original['tasks'], 'B1_ORIGINAL248_TASKS')
            prefix = n01_batch.review183(root, plan, qualification_sha256=b.T1_PINS['recovery-r2-qualification.json'],
                guard=guard, remaining_read_cap=min(64*b.GIB, amended['total_read_bytes']-amended['prior_read_bytes_charged']))
            logical_reads = max(logical_reads, prefix['read_charged_bytes'])
            atomic_json(run/(generation+'-prefix-review.json'), prefix)
            print(json.dumps(dict(status='B1_ALL183_HASHES_VERIFIED_REUSED',
                files=183, prefix_read_bytes=prefix['read_charged_bytes'])), flush=True)
            with ArchiveDownloads(root/'download', tasks, packet_sha256=b.ORIGINAL, inventory_sha256=INVENTORY,
                limits=dict(CEILINGS, interval_seconds=1.01), deadline_epoch=original['deadline_epoch'],
                clock_domain=original['clock_domain'], guard=guard, deadline_amendment=amended) as ledger:
                options = {}
                if pilot_factory is not None:
                    pilot = pilot_factory(metrics=metrics, plan=plan, amended=amended, run=run)
                    options = dict(generation=generation, ledger_commit_mode='archive_eof',
                        before_pilot=pilot.begin, pilot_gate=pilot.finish)
                refs = n01_batch.continue183(root, plan, prefix, ledger, urls, opener=public_archive_opener(),
                    guard=guard, observed_ms=int(time.time()*1000), remaining_output_bytes=remaining_output,
                    emit=emit, encoder=encoder, **options)
                guard(True)
                require(len(refs) == ledger.summary()['captured_files'] == 248, 'B1_EXACT248_REQUIRED')
                result = completion_result(ledger.summary(),
                    status=generation.upper()+'_ALL248_PRIVATE_REQUIRES_ACTUAL_CLEAN_EXIT', files=refs,
                    total_cpu_seconds_charged=cpu(), read_bytes_charged=reads(),
                    all_output_bytes=size(), wall_seconds_this_attempt=time.monotonic()-started,
                    checkpoint_sha256=sha(root/(generation+'-checkpoint.json')),
                    registration_sha256=sha(run/(generation+'-registration.json')),
                    prefix_review_sha256=sha(run/(generation+'-prefix-review.json')),
                    a1_executed=False, later_n_deadline_extended=False, manifest_unchanged=True)
                exclusive_file(run/(generation+'-result.json'), encoded(result))
                print(json.dumps(dict(status=result['status'], completed_files=248)), flush=True)
    except Exception as exc:
        stopped.set(); signal.alarm(0)
        checkpoint = root/(generation+'-checkpoint.json')
        if checkpoint.exists(): completed = len(json.loads(checkpoint.read_bytes())['files'])
        failure = dict(status=generation.upper()+'_STOPPED_RETAINED_NO_IMPLICIT_RETRY', completed_files=completed,
            error_type=type(exc).__name__, reason=str(exc)[:240] if type(exc).__name__ in
            {'QualificationError', 'TimeoutError', 'BlockingIOError', 'ArchiveError'} else 'B1_CAPTURE_FAILURE',
            total_cpu_seconds_charged=cpu(), read_bytes_charged=reads(), all_output_bytes=output_bytes,
            wall_seconds_this_attempt=time.monotonic()-started,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            raw_deleted=0, consumer_released=False, no_automatic_retry=True)
        exclusive_file(run/(generation+'-failure.json'), encoded(failure))
        print(json.dumps(failure, sort_keys=True), flush=True)
        raise SystemExit(1)
    finally:
        stopped.set(); signal.alarm(0)


if __name__ == '__main__': main()
