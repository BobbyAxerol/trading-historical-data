"""One finite no-network N202 test/audit/query worker; no publication."""
from contextlib import ExitStack
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import threading
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import night_n2 as n, a1_meter as meter
from tools.okx_overnight.authority import exclusive_json, host_admission
from tools.okx_overnight.night_n2_observe import ACTIVATION_SHA
from tools.okx_overnight.night_n2_venue import audit, benchmark


def memory_observation(group, sampled_peak=0):
    """Older kernels lack memory.peak; report absence, never invent a peak."""
    current = int((group/'memory.current').read_text())
    exact = group/'memory.peak'
    return dict(cgroup_memory_current_bytes=current,
        cgroup_memory_peak_bytes=int(exact.read_text()) if exact.exists() else None,
        cgroup_memory_peak_status='KERNEL_MEASURED' if exact.exists() else 'UNAVAILABLE_NOT_INVENTED',
        sampled_cgroup_memory_highwater_bytes=max(sampled_peak, current))


def main():
    os.umask(0o027)
    out = Path('/out'); reg = json.loads((out/'registration.json').read_bytes())
    activation = json.loads(Path('/activation.json').read_bytes())
    n.require(sha('/activation.json') == ACTIVATION_SHA and reg['activation_sha256'] == ACTIVATION_SHA,
              'N202_EXACT_OWNER_APPROVAL')
    n.validate_activation(activation, now=time.time())
    n.require(reg['stage'] == 'N202' and reg['caps'] == n.CAPS['N202']
              and sha('/source.zip') == reg['source_zip_sha256'], 'N202_FROZEN_REGISTRATION')
    group = meter.own_cgroup(); caps = n.CAPS['N202']; logical = 0; latest = {}; last = -float('inf')
    sampled_memory = 0
    expected = {'cpu.max': '200000 100000', 'memory.max': str(2*n.GIB),
                'memory.swap.max': '0', 'pids.max': '128'}
    n.require(all((group/k).read_text().strip() == v for k, v in expected.items()), 'N202_ACTUAL_KERNEL_LIMITS')
    interfaces = {s.split(':')[0].strip() for s in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    n.require(interfaces == {'lo'} and os.readlink('/proc/self/ns/net') != reg['host_netns'], 'N202_ACTUAL_OFFLINE')
    for name, pin in reg['source_sha256'].items():
        n.require(sha(Path('/tmp/source')/name) == pin, 'N202_EXACT_SOURCE_MEMBER')
    stop = threading.Event()
    def immutable():
        n.require(sha('/storage/_primus_metadata/release_manifest.json') == n.MANIFEST
            and sha('/identity.json') == activation['inputs']['identity']['sha256']
            and sha('/policy.json') == activation['inputs']['policy']['sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT
            and out.stat().st_dev == reg['output_device'], 'N202_FRESH_INPUT_BOOT_VOLUME_PINS')
        host_admission(bulk=out, local='/local-check', headroom=False)
        n.require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'],
                  'N202_MONITOR_UNHEALTHY_STOP')
    def guard():
        nonlocal last, latest, sampled_memory
        n.require(time.time() < reg['deadline_epoch']-60, 'N202_ORIGINAL_CLOCK_FINALIZATION_RESERVE')
        if time.monotonic()-last < 1: return
        own = meter.process_measurement(); stats = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        cpu = reg['cpu_debit']+max(own['process_tree_cpu_seconds'], int(stats['usage_usec'])/1e6)
        reads = reg['read_debit']+max(logical, own['process_io']['rchar']); allocation = meter.allocation(out)
        allocation['output_bytes'] += reg['retained_output_debit']
        allocation['temp_bytes'] += reg['retained_temp_debit']
        n.require(cpu < caps['cpu_seconds']-60 and reads < caps['read_bytes']-8*n.MIB
            and allocation['temp_bytes'] <= caps['temp_bytes']
            and allocation['output_bytes'] < caps['output_bytes']-8*n.MIB, 'N202_CUMULATIVE_CAPS')
        immutable(); last = time.monotonic()
        memory = memory_observation(group, sampled_memory)
        sampled_memory = memory['sampled_cgroup_memory_highwater_bytes']
        latest = dict(cpu_seconds_charged=cpu, read_bytes_charged=reads, **allocation,
            process_peak_rss_kib=own['process_peak_rss_kib'], **memory)
        atomic_json(out/'progress.json', dict(status='N202_RUNNING_PRIVATE', epoch=time.time(), **latest))
    def charge(count):
        nonlocal logical
        n.require(type(count) is int and count >= 0, 'N202_EXACT_READ_CHARGE'); logical += count; guard()
    def abort(*_): raise TimeoutError('N202_WATCHDOG_OR_FINITE_FINALIZATION_RESERVE')
    for sig in (signal.SIGALRM, signal.SIGXCPU, signal.SIGUSR1, signal.SIGTERM): signal.signal(sig, abort)
    signal.alarm(max(1, int(reg['deadline_epoch']-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_CPU, (int(caps['cpu_seconds']-reg['cpu_debit']-60),
                                          int(caps['cpu_seconds']-reg['cpu_debit']-5)))
    def watchdog():
        while not stop.wait(10):
            try: immutable()
            except Exception:
                os.kill(os.getpid(), signal.SIGUSR1); return
    try:
        guard(); threading.Thread(target=watchdog, daemon=True).start()
        from tools.okx_overnight.packet_c_worker import run_tests
        result = run_tests(reg['tests'])
        exclusive_json(out/'tests-result.json', result)
        n.require(result['passed'] and result['skipped'] == 0 and result['tests_run'] >= 100,
                  'N202_MATCHING_REGRESSION_REQUIRED')
        with ExitStack() as stack:
            for path in ['/locks/maintenance__single_heavy.lock', *[f'/lease-{i}.lock' for i in range(4)]]:
                handle = stack.enter_context(open(path, 'r+')); fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard()
            report = audit(Path('/r2'), out, activation, guard=guard, charge=charge)
            report['benchmark'] = benchmark(out, guard=guard, charge=charge)
            report['benchmark_status'] = report['benchmark']['status']
            guard(); report['charged_resources'] = latest
            report['registration_sha256'] = sha(out/'registration.json')
            exclusive_json(out/'result.json', report)
            print(json.dumps(dict(status=report['status'], totals=report['totals'],
                resources=latest, consumer_released=False)), flush=True)
    except BaseException as exc:
        atomic_json(out/'failure.json', dict(status='N202_STOPPED_RETAIN_ALL_NOT_ACCEPTED',
            epoch=time.time(), error_type=type(exc).__name__, reason=str(exc)[:240],
            resources=latest, process_measurement=meter.process_measurement(),
            consumer_released=False, network_requests=0, raw_deleted=0))
        raise
    finally: stop.set(); signal.alarm(0)
