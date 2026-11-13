"""Finite metadata-only C observer; never acquires a build slot or starts work.

The live C queue owns admission.  This controller merely records when its
actual systemd lifecycle permits a later N2 successor to be considered.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json
from tools.okx_overnight import night_n2 as n
from tools.okx_overnight import packet_c as c
from tools.okx_overnight.authority import exclusive_json, host_admission

UNIT = 'primus-hmd-okx-c-20261113.service'
ACTIVATION_SHA = '06b404476efd189d3f7831f3674c64d533f3bfdabb290c0f0edf946f83b9ccc1'


def read(path, maximum=4*n.MIB):
    path = Path(path)
    n.require(path.resolve() == path and path.is_file() and
              0 < path.stat().st_size <= maximum, 'N2_OBSERVER_BOUNDED_PHYSICAL_METADATA')
    raw = path.read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def observed_state():
    output = subprocess.check_output(['systemctl', 'show', UNIT,
        '-p', 'LoadState', '-p', 'ActiveState', '-p', 'SubState', '-p', 'Result',
        '-p', 'ExecMainCode', '-p', 'ExecMainStatus', '-p', 'CPUUsageNSec',
        '-p', 'MemoryCurrent'], text=True, timeout=15)
    n.require(len(output.encode()) <= 8192, 'N2_OBSERVER_SYSTEMD_RESPONSE_CAP')
    state = dict(line.split('=', 1) for line in output.splitlines())
    n.require(state['LoadState'] == 'loaded', 'N2_OBSERVER_KNOWN_C_UNIT')
    return state


def decide(state, filenames):
    decision = n.c_admission(state, filenames)
    return dict(status='N2_'+decision, c_dispatch=decision,
                c_terminal=decision.startswith('VERIFY_'),
                starts_heavy_work=False, starts_worker=False,
                stops_c=False, approval_repeated=False)


def main():
    os.umask(0o027)
    n.require(os.getuid() == 1000, 'N2_OBSERVER_BOBBY_ONLY')
    activation, pin = read(n.RUN/'activation.json')
    n.require(pin == ACTIVATION_SHA, 'N2_OBSERVER_EXACT_ACTIVATION')
    n.validate_activation(activation, now=time.time())
    reg, reg_pin = read(n.RUN/'observer-registration.json')
    source = Path(reg['source_zip_path'])
    n.require(source.parent == n.RUN and source.name == 'observer-source.zip'
              and hashlib.sha256(source.read_bytes()).hexdigest() == reg['source_zip_sha256']
              and reg['activation_sha256'] == pin and reg['deadline_epoch'] == n.DEADLINE
              and reg['unit'] == 'primus-hmd-okx-n2-observe-20261114.service'
              and reg['caps'] == n.CAPS['COORDINATOR'], 'N2_OBSERVER_FROZEN_REGISTRATION')
    own = Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::/')[1]
    expected = {'cpu.max': '25000 100000', 'memory.max': str(256*n.MIB),
                'memory.swap.max': '0', 'pids.max': '64'}
    n.require(all((own/k).read_text().strip() == v for k, v in expected.items()),
              'N2_OBSERVER_KERNEL_ENVELOPE')
    interfaces = {s.split(':')[0].strip() for s in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    n.require(interfaces == {'lo'} and os.readlink('/proc/self/ns/net') != reg['host_netns'],
              'N2_OBSERVER_ACTUAL_NO_NETWORK')
    exclusive_json(n.RUN/'observer-started.json', dict(epoch=time.time(), registration_sha256=reg_pin,
        source_zip_sha256=reg['source_zip_sha256'], network_requests=0, worker_started=False))
    resource.setrlimit(resource.RLIMIT_CPU, (100, 110))
    signal.alarm(max(1, int(n.DEADLINE-time.time()-5)))
    iterations = 0
    try:
        while time.time() < n.DEADLINE-60:
            n.validate_activation(activation, now=time.time())
            n.require(Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT,
                      'N2_OBSERVER_BOOT_UNCHANGED')
            n.require(read('/etc/primus-hmd-volume/policy.json')[1] ==
                      activation['inputs']['policy']['sha256'] and
                      read('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json')[1] ==
                      activation['inputs']['identity']['sha256'] and
                      n.RUN.stat().st_dev == activation['inputs']['identity']['device'],
                      'N2_OBSERVER_VOLUME_POLICY_IDENTITY_UNCHANGED')
            used = dict(line.split() for line in (own/'cpu.stat').read_text().splitlines())
            cpu = int(used['usage_usec'])/1e6 + reg['prep_cpu_seconds_debit']
            io = {k: int(v) for k, v in (line.split(':', 1)
                  for line in Path('/proc/self/io').read_text().splitlines())}
            n.require(cpu < 110 and io['rchar']+reg['prep_read_bytes_debit'] < 60*n.MIB,
                      'N2_OBSERVER_COORDINATOR_REMAINING_CAPS')
            host = host_admission(bulk=n.RUN, local=n.RUNTIME/'logs', headroom=False)
            health = monitor_health(n.RUNTIME/'state/monitoring/discord_monitor.json', time.time())
            n.require(health['healthy'], 'N2_OBSERVER_MONITOR_UNHEALTHY_STOP_NO_WORKER')
            n.require(read(c.RUN/'activation.json')[1] == activation['inputs']['c_activation']['sha256']
                      and read(n.RUN/'activation.json')[1] == pin,
                      'N2_OBSERVER_AUTHORITY_BYTES_UNCHANGED')
            state = observed_state()
            files = {p.name for p in c.RUN.iterdir()}
            decision = decide(state, files)
            iterations += 1
            progress = dict(decision, at_epoch=time.time(), deadline_epoch=n.DEADLINE,
                c_systemd=state, c_receipts=sorted(files), iterations=iterations,
                cpu_seconds_charged=cpu, process_rchar=io['rchar'], host=host,
                network_requests=0, raw_deleted=0, consumer_released=False)
            atomic_json(n.RUN/'progress.json', progress)
            print(json.dumps({k: progress[k] for k in ('status', 'at_epoch', 'iterations',
                'cpu_seconds_charged', 'c_systemd')}), flush=True)
            if decision['c_terminal']:
                exclusive_json(n.RUN/'c-terminal-to-review.json', progress)
                return
            time.sleep(min(300, max(1, n.DEADLINE-time.time()-60)))
        exclusive_json(n.RUN/'observer-deadline.json', dict(status='N2_FINITE_DEADLINE_NO_ADMISSION',
            epoch=time.time(), worker_started=False, network_requests=0))
    except BaseException as exc:
        exclusive_json(n.RUN/'observer-stop.json', dict(status='N2_OBSERVER_STOPPED_RETAIN_ALL',
            epoch=time.time(), error_type=type(exc).__name__, reason=str(exc)[:240],
            worker_started=False, network_requests=0, raw_deleted=0))
        raise
    finally:
        signal.alarm(0)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--observe-only', action='store_true', required=True)
    parser.parse_args()
    main()
