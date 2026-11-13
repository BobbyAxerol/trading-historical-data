"""ONE frozen native REST core5 capture, private candidates only."""
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest, NativeMinuteJournal
from collectors.okx.venue_v03r_packet import (BOOT, CAPS, CORE5, END_MS, GIB, HARD_DEADLINE,
    IDENTITY_SHA, MANIFEST, MIB, NativeTransport, OLD_CPU, OLD_OUTPUT, OLD_READ, START_MS, coverage)
from tools.okx_overnight.a1_meter import allocation, own_cgroup, process_io

ROOT = Path('/output')


def capture(journal, transport, instruments, emit):
    """Injectable capture loop. Recover durable pending BEFORE opening another GET."""
    require(tuple(item.inst_id for item in instruments) == CORE5, 'V03R_ORDERED_EXACT_CORE5')
    results = []
    for instrument in instruments:
        request = MinuteRequest('minute', asdict(instrument), START_MS, END_MS)
        binding = journal.window(request)
        while True:
            journal.guard()
            if journal.pending_path(binding).exists():
                committed = journal.recover(binding)
            else:
                params = journal.next_params(binding)
                if params is None:
                    break
                raw, observed = transport.json(request.path, params)
                committed = journal.ingest(binding, raw, observed_ms=observed)
            require(committed['revisions'] == 0, 'V03R_CONFLICTING_NATIVE_REVISION_STOP')
            emit(dict(symbol=instrument.inst_id, binding=binding, cursor=committed['cursor'],
                pages=committed['pages'], source_status=committed['status'], budget=transport.state))
        result = coverage(journal, binding)
        results.append(result)
        emit(dict(symbol=instrument.inst_id, coverage=result, completed_symbols=len(results), budget=transport.state))
    return results


def run():
    os.umask(0o027)
    reg = json.loads((ROOT/'registration.json').read_bytes())
    require(reg['caps'] == CAPS and reg['prep_cpu_debit'] >= 120
        and reg['prep_read_debit'] >= 64*MIB and reg['old_output_debit'] >= OLD_OUTPUT,
        'V03R_APPROVED_CAPS_AND_DEBITS')
    deadline = min(reg['deadline_epoch'], HARD_DEADLINE)
    cgroup = own_cgroup()
    last = 0
    transport = None
    failure = None
    results = []
    decoded = 0
    heartbeat = {}

    def cpu():
        kernel = int(dict(line.split() for line in (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        return OLD_CPU+reg['prep_cpu_debit']+max(kernel, time.process_time())

    def guard():
        nonlocal last
        require(time.time() < deadline-20, 'V03R_WALL_FINALIZATION_RESERVE')
        require(time.process_time() < CAPS['cpu_seconds']-OLD_CPU-reg['prep_cpu_debit']-15,
                'V03R_FAST_CPU_CAP')
        if time.monotonic()-last < 1:
            return
        last = time.monotonic()
        usage = allocation(ROOT)
        reads = OLD_READ+reg['prep_read_debit']+process_io()['rchar']+decoded
        output = reg['old_output_debit']+max(usage['logical_bytes'], usage['allocated_bytes'])
        require(cpu() < CAPS['cpu_seconds']-15 and reads < CAPS['read_bytes']-4*MIB
            and output < CAPS['output_bytes']-32*MIB, 'V03R_CUMULATIVE_CPU_READ_OUTPUT')
        require(sha('/identity.json') == IDENTITY_SHA and sha('/policy.json') == reg['policy_sha256']
            and sha('/canonical/release_manifest.json') == MANIFEST
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == BOOT
            and ROOT.stat().st_dev == reg['output_device'], 'V03R_PINS_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'], 'V03R_MONITOR')
        for path, floor in ((ROOT, 305), (Path('/local-check'), 105)):
            stat = os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize >= floor*GIB and stat.f_favail >= 100000, 'V03R_DISK_INODES')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024 >= 4*GIB,
                'V03R_HOST_RAM_FLOOR')
        atomic_json(ROOT/'heartbeat.json', dict(status='V03R_RUNNING_PRIVATE_NO_RELEASE', at_epoch=time.time(),
            cpu_seconds_charged=cpu(), read_and_decoded_bytes=reads, all_output_bytes=output,
            deadline_epoch=deadline, **heartbeat))

    def emit(value):
        nonlocal heartbeat
        heartbeat = value
        atomic_json(ROOT/'progress.json', dict(value, at_epoch=time.time(), consumer_released=False))

    def alarm(*_):
        raise RuntimeError('V03R_DEADLINE_STOP_RETAIN_ALL')

    signal.signal(signal.SIGALRM, alarm)
    signal.signal(signal.SIGTERM, alarm)
    signal.alarm(max(1, int(deadline-time.time())-5))
    runtime_cpu = max(1, int(CAPS['cpu_seconds']-OLD_CPU-reg['prep_cpu_debit']))
    resource.setrlimit(resource.RLIMIT_CPU, (runtime_cpu-5, runtime_cpu))
    try:
        expected = {'cpu.max': '200000 100000', 'memory.max': str(2*GIB), 'memory.swap.max': '0', 'pids.max': '128'}
        require(all((cgroup/k).read_text().strip() == v for k, v in expected.items()), 'V03R_KERNEL_CAPS')
        from collectors.okx.venue_bars import Instrument
        instruments = [Instrument(**item) for item in reg['instruments']]
        with ExitStack() as stack:
            for i in range(5):
                handle = stack.enter_context(open('/lease'+str(i), 'r+'))
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            guard()
            exclusive_file(ROOT/'started.json', encoded(dict(at_epoch=time.time(), pid=os.getpid())))
            transport = stack.enter_context(NativeTransport(ROOT/'transport', guard))
            journal = stack.enter_context(NativeMinuteJournal(ROOT/'journal', guard=guard))
            journal.db.execute('PRAGMA max_page_count=131072')  # <=512MiB, inside total output cap.

            class MeteredTransport:
                @property
                def state(self):
                    return transport.state

                def json(self, path, params):
                    nonlocal decoded
                    raw, observed = transport.json(path, params)
                    decoded += len(raw)
                    return raw, observed

            results = capture(journal, MeteredTransport(), instruments, emit)
            atomic_json(ROOT/'coverage.json', dict(status='FINITE_PRIVATE_SLOT_COVERAGE_NOT_ACCEPTANCE',
                instruments=results, requested_window_complete=all(r['requested_window_complete'] for r in results),
                manifest_unchanged=True, consumer_released=False, full_history_verified=False))
    except BaseException as exc:
        failure = dict(type=type(exc).__name__, message=str(exc)[:240])
    finally:
        signal.alarm(0)
        usage = allocation(ROOT)
        atomic_json(ROOT/'result.json', dict(status='V03R_STOPPED_RETAIN_ALL' if failure else 'V03R_FINITE_PRIVATE_CAPTURE_FINISHED',
            failure=failure, at_epoch=time.time(), deadline_epoch=deadline, instruments=results,
            cpu_seconds_charged=cpu(), read_and_decoded_bytes=OLD_READ+reg['prep_read_debit']+process_io()['rchar']+decoded,
            all_output_bytes=reg['old_output_debit']+max(usage['logical_bytes'], usage['allocated_bytes']),
            budget=transport.state if transport else None, consumer_released=False,
            full_history_verified=False, raw_deleted=0, permanent_updater=False))
    if failure:
        raise SystemExit(1)


if __name__ == '__main__':
    run()
