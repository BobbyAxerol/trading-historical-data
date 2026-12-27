"""Offline N2 closeout/core5 adapter; reuses the unchanged full A1 pipeline."""
from contextlib import ExitStack
import fcntl
import json
import math
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import night_n2 as n, night_n2_c as c, a1_meter as meter


def memory_observation(group):
    peak = group/'memory.peak'
    return dict(cgroup_memory_current_bytes=int((group/'memory.current').read_text()),
        cgroup_memory_peak_bytes=int(peak.read_text()) if peak.exists() else None,
        cgroup_memory_peak_status='KERNEL_MEASURED' if peak.exists() else 'UNAVAILABLE_NOT_INVENTED')


def main(stage):
    os.umask(0o027)
    if stage == 'a1':
        from tools.okx_overnight.n02_worker import main as a1
        return a1(context=c)
    reg = c.bounded(Path('/n')/(stage+'-registration.json'))
    n.require(reg['packet'] == 'N2_C_SUCCESSOR' and reg['stage'] == stage
              and sha('/n/source.zip') == reg['source_zip_sha256'], 'N2_C_WORKER_FROZEN_IDENTITY')
    if stage == 'tests':
        signal.alarm(300); resource.setrlimit(resource.RLIMIT_CPU, (230, 240))
        from tools.okx_overnight.packet_c_worker import run_tests
        result = run_tests(reg['tests'])
        print('N2_C_TEST_RESULT '+json.dumps(result), flush=True)
        raise SystemExit(0 if result['passed'] else 1)
    caps = c.CAPS[stage.upper()]; out = Path('/n' if stage == 'f0' else '/v04')
    logical = 0; last = -float('inf'); latest = {}; group = meter.own_cgroup()
    def guard():
        nonlocal last, latest
        n.require(time.time() < reg['deadline_epoch']-60 and
                  time.process_time()+reg['cpu_debit'] < caps['cpu']-60,
                  'N2_C_FORWARD_FINALIZATION_RESERVE')
        if time.monotonic()-last < 1: return
        own = meter.process_measurement()
        stat = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        cpu = reg['cpu_debit']+max(own['process_tree_cpu_seconds'], int(stat['usage_usec'])/1e6)
        reads = reg['read_debit']+max(logical, own['process_io']['rchar'])
        allocation = meter.allocation(out)
        n.require(cpu < caps['cpu']-60 and reads < caps['read']-8*n.MIB
            and allocation['temp_bytes'] <= caps['temp']
            and allocation['output_bytes'] < caps['output']-8*n.MIB, 'N2_C_ALL_COSTS_FINITE')
        n.require(sha('/storage/_primus_metadata/release_manifest.json') == n.MANIFEST
            and sha('/identity.json') == reg['identity_sha256'] and sha('/policy.json') == reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT
            and out.stat().st_dev == reg['output_device'], 'N2_C_FRESH_PINS_BOOT_VOLUME')
        c.old.host_admission(bulk=out, local='/local-check', headroom=False)
        n.require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'],
                  'N2_C_MONITOR_UNHEALTHY_STOP')
        last = time.monotonic()
        latest = dict(cpu_seconds_charged=cpu, read_bytes_charged=reads, **allocation,
            process_peak_rss_kib=own['process_peak_rss_kib'],
            **memory_observation(group))
        atomic_json(out/(stage+'-progress.json'), dict(status='N2_C_RUNNING_PRIVATE', epoch=time.time(), **latest))
    def charge(count):
        nonlocal logical
        n.require(type(count) is int and count >= 0, 'N2_C_READ_CHARGE'); logical += count; guard()
    def stop(*_): raise TimeoutError('N2_C_FINALIZATION_RESERVE')
    for sig in (signal.SIGALRM, signal.SIGXCPU, signal.SIGTERM): signal.signal(sig, stop)
    signal.alarm(max(1, int(reg['deadline_epoch']-time.time()-60)))
    remaining = math.floor(caps['cpu']-reg['cpu_debit'])
    resource.setrlimit(resource.RLIMIT_CPU, (remaining-60, remaining-5))
    try:
        c.validate_activation(c.bounded(Path('/n/activation.json')), now=time.time())
        expected = {'cpu.max': f"{caps['cpus']*100000} 100000", 'memory.max': str(caps['memory']),
                    'memory.swap.max': '0', 'pids.max': '128'}
        n.require(all((group/k).read_text().strip() == v for k, v in expected.items()), 'N2_C_KERNEL_LIMITS')
        interfaces = {s.split(':')[0].strip() for s in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
        n.require(interfaces == {'lo'} and os.readlink('/proc/self/ns/net') != reg['host_netns'], 'N2_C_OFFLINE_NETNS')
        for name, digest in reg['source_sha256'].items():
            n.require(sha(Path('/tmp/source')/name) == digest, 'N2_C_EXACT_SOURCE_MEMBER')
        with ExitStack() as stack:
            for path in ['/locks/maintenance__single_heavy.lock', *[f'/lease-{i}.lock' for i in range(4)]]:
                handle = stack.enter_context(open(path, 'r+')); fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard()
            if stage == 'f0':
                result = c.review_capture(Path('/t1'), Path('/capture'), reg['actual_b2'], guard=guard, charge=charge)
            else:
                from tools.okx_overnight.packet_c_v04 import audit
                result = audit(Path('/venue'), out, guard=guard, charge=charge)
            guard(); result['packet_n2_resources'] = latest
            c.old.exclusive_json(out/(stage+'-result.json'), result)
            print(json.dumps(dict(status=result['status'], resources=latest, consumer_released=False)), flush=True)
    except BaseException as exc:
        atomic_json(out/(stage+'-failure.json'), dict(status='N2_C_STOPPED_RETAIN_ALL', stage=stage,
            error_type=type(exc).__name__, reason=str(exc)[:240], resources=latest,
            network_requests=0, raw_deleted=0, consumer_released=False))
        raise
    finally: signal.alarm(0)
