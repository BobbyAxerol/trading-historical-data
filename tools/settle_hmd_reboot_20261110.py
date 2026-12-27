"""Settle ONLY interrupted derivative attempt7 with conservative, pinned debits.

No collector launch, fetch, grant/registry/manifest change, source extraction,
raw removal or counter reset. Measure one exact incomplete gzip without
extracting it; consume a durable receipt via the unchanged frozen ledger API.
"""
import argparse
import copy
import contextlib
import datetime as dt
import fcntl
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import sys
import time

RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
ART = RUNTIME/'state/volume_migration/20261110/reboot-recovery'
SOURCE = ROOT/'checkpoint-orchestration-20261110/source.zip'
SOURCE_SHA = '8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83'
PLAN_SHA = '7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511'
NAME = 'primus-hmd-okx-derivatives30-volume-20261110-a7'
KEY = 'ETH-USD-optionchain-2026-10-12'
PROBE_CPU = 120
PROBE_WALL = 180
PROBE_EXPANDED_CAP = 16*1024**3


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024**2), b''):
            h.update(block)
    return h.hexdigest()


def encoded(value):
    return json.dumps(value, indent=2, sort_keys=True).encode()


def once(path, value):
    body = encoded(value)
    if path.exists():
        if path.read_bytes() != body:
            raise RuntimeError('Immutable evidence already differs: '+str(path))
        return
    with path.open('xb') as f:
        f.write(body);f.flush();os.fsync(f.fileno())
    os.chown(path, 0, 1000);os.chmod(path, 0o640)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)


def bounds(before, started, finished, completed_expanded, full_pending_expanded,
           observed_expanded, observed_cpu):
    """CPU quota x entire lifetime bounds lost usage, including setup/children.

    The worker reads each started archive once, in order, without retry. Count
    the ENTIRE unfinished gzip as potentially read, then charge another full
    pass for this probe. Charge the full probe CPU/wall ceilings, not estimates.
    """
    def timestamp(value):
        # Docker uses nanoseconds; host Python3.10 accepts at most microseconds.
        value=re.sub(r'(\.\d{6})\d+',r'\1',value.replace('Z','+00:00'))
        return dt.datetime.fromisoformat(value).timestamp()
    duration = timestamp(finished)-timestamp(started)
    if not math.isfinite(duration) or duration <= 0 or duration > 24*3600:
        raise ValueError('Invalid stopped container lifetime')
    for value in [completed_expanded, full_pending_expanded, observed_expanded]:
        if type(value) is not int or value < 0:
            raise ValueError('Invalid expanded-byte receipt')
    if full_pending_expanded <= 0 or full_pending_expanded > PROBE_EXPANDED_CAP:
        raise ValueError('Pending archive outside finite probe bound')
    wall = math.ceil(duration)
    cpu = 2*wall+2  # Two-CPU quota plus conservative period-boundary margin.
    upper = before['expanded_bytes']+completed_expanded+full_pending_expanded
    if upper < observed_expanded or before['cpu_seconds']+cpu < observed_cpu:
        raise ValueError('Conservative bound contradicts durable progress')
    return dict(cpu_seconds=cpu+PROBE_CPU, wall_seconds=wall+PROBE_WALL,
                expanded_bytes=upper+full_pending_expanded,
                lost_attempt_cpu_bound=cpu, lost_attempt_wall_bound=wall,
                lost_attempt_expanded_upper=upper,
                probe_cpu_debit=PROBE_CPU, probe_wall_debit=PROBE_WALL,
                probe_expanded_debit=full_pending_expanded)


class HashedInput(io.RawIOBase):
    def __init__(self, stream):
        self.stream, self.hash, self.bytes = stream, hashlib.sha256(), 0
    def readable(self):return True
    def read(self, size=-1):
        data = self.stream.read(size)
        self.hash.update(data);self.bytes += len(data)
        return data


def gzip_size(path, expected_sha, expected_bytes, limit=PROBE_EXPANDED_CAP):
    """Bounded-memory full gzip EOF/CRC, no tar extraction or decoded output."""
    count = 0
    with Path(path).open('rb') as raw:
        wrapped = HashedInput(raw)
        with gzip.GzipFile(fileobj=wrapped, mode='rb') as decoded:
            while True:
                block = decoded.read(1024**2)
                if not block:break
                count += len(block)
                if count > limit:raise RuntimeError('Probe expanded cap; preserve all inputs')
        if wrapped.bytes != expected_bytes or wrapped.hash.hexdigest() != expected_sha:
            raise RuntimeError('Probe raw identity mismatch')
    return count


def docker_state():
    info = json.loads(subprocess.check_output(['/usr/bin/docker', 'inspect', NAME],
                                            text=True, timeout=10))[0]
    h, state = info['HostConfig'], info['State']
    launch = json.loads((ROOT/'volume-launch-attempt-7.json').read_text())
    if (launch['container'] != NAME or launch['source_sha256'] != SOURCE_SHA
            or info['Image'] != 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
            or state['Running'] or state['ExitCode'] != 255 or state['OOMKilled']
            or h['NanoCpus'] != 2_000_000_000 or h['Memory'] != 4*1024**3
            or h['NetworkMode'] != 'none' or not h['ReadonlyRootfs']):
        raise RuntimeError('Not the exact stopped reboot-interrupted attempt7')
    return dict(container=NAME, id=info['Id'], image=info['Image'], state=state,
                nano_cpus=h['NanoCpus'], memory=h['Memory'], launch=launch)


def frozen_ledger():
    if sha(SOURCE) != SOURCE_SHA:raise RuntimeError('Frozen worker changed')
    sys.path.insert(0, str(SOURCE))
    from collectors.okx.derivative_batch import output_ledger
    if not sys.modules['collectors.okx.derivative_batch'].__file__.startswith(str(SOURCE)+'/'):
        raise RuntimeError('Must use unchanged frozen ledger implementation')
    ledger = output_ledger(ROOT, active_attempt=7)
    if ledger.binding != PLAN_SHA:raise RuntimeError('Original packet binding changed')
    return ledger


def measure(retry_two=False):
    ledger = frozen_ledger();before = copy.deepcopy(ledger.state)
    if before['status'] != 'RUNNING' or before['attempts'] != 7 or len(before['completed']) != 15:
        raise RuntimeError('Only current stale attempt7 with15commits is in scope')
    info = docker_state();launch = info['launch']
    if launch['prior_completed'] != 14 or launch['prior_cpu_seconds'] != before['cpu_seconds']:
        raise RuntimeError('Attempt start accounting mismatch')
    packet = json.loads((ROOT/'packet.json').read_text())
    item = next(x for x in packet['inputs'] if x['product']+'-'+x['day'] == KEY)
    pending = ROOT/'days'/KEY
    if (KEY in before['completed'] or (pending/'result.json').exists()
            or (pending/'qualified.json').exists()):
        raise RuntimeError('Unexpected pending/committed status')
    # Log confirms only one new commit and then this pending archive started.
    log = subprocess.check_output(['/usr/bin/docker', 'logs', NAME], text=True, timeout=10,
                                  stderr=subprocess.STDOUT)
    events = []
    for line in log.splitlines():
        if line.startswith('{'):
            try:events.append(json.loads(line))
            except json.JSONDecodeError:pass
    starts = [x['key'] for x in events if x.get('event') == 'DAY_START']
    commits = [x['key'] for x in events if x.get('event') == 'DAY_PASS_COMMITTED']
    if starts != ['ETH-USD-futureschain-2026-10-12', KEY] or commits != starts[:1]:
        raise RuntimeError('Cannot bound archive reads from exact attempt log')
    receipt = ROOT/'days'/commits[0]/'result.json'
    spec = before['completed'][commits[0]]
    if sha(receipt) != spec['receipt_sha256']:raise RuntimeError('Committed receipt changed')
    completed = json.loads(receipt.read_text())['expanded_bytes']
    observed = json.loads((ROOT/'progress.json').read_text())
    source = Path(item['raw_path'])
    if source.is_symlink() or not source.resolve().is_relative_to((RUNTIME/'state/okx_historical').resolve()):
        raise RuntimeError('Raw path escaped approved namespace')
    if source.stat().st_size != item['raw_bytes']:raise RuntimeError('Raw size changed')
    intent = dict(at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),
                  action='ONE_EXACT_OFFLINE_GZIP_BOUND_PROBE', key=KEY,
                  raw_sha256=item['raw_sha256'], cpu_cap=PROBE_CPU, wall_cap=PROBE_WALL,
                  expanded_cap=PROBE_EXPANDED_CAP, no_extraction=True,
                  ledger_before_sha256=sha(ROOT/'ledger.json'))
    prior_failure=None
    if retry_two:
        prior_failure=json.loads((ART/'probe-failure-1.json').read_text())
        if (prior_failure.get('status')!='FAILED_PROBE1_FULL_BOUNDS_DEBIT_REQUIRED'
                or prior_failure.get('source_sha256')!=sha(ART/'probe-source-v1.py')
                or prior_failure.get('intent_sha256')!=sha(ART/'probe-intent.json')
                or [prior_failure.get(k) for k in ('cpu_debit','wall_debit','expanded_debit')]
                   !=[PROBE_CPU,PROBE_WALL,PROBE_EXPANDED_CAP]):
            raise RuntimeError('Prior failed probe must be preserved and fully debited')
    once(ART/('probe-intent-2.json' if retry_two else 'probe-intent.json'), intent)
    # Go's Docker CLI has already exited; cap only the Python gzip probe.
    resource.setrlimit(resource.RLIMIT_AS,(384*1024**2,384*1024**2))
    started = time.monotonic();cpu = time.process_time()
    full = gzip_size(source, item['raw_sha256'], item['raw_bytes'])
    debit = bounds(before, info['state']['StartedAt'], info['state']['FinishedAt'],
                   completed, full, observed['expanded_bytes'], observed['cumulative_cpu_seconds'])
    if prior_failure:
        debit['cpu_seconds']+=PROBE_CPU;debit['wall_seconds']+=PROBE_WALL
        debit['expanded_bytes']+=PROBE_EXPANDED_CAP
        debit['prior_failed_probe_debit']=dict(cpu_seconds=PROBE_CPU,wall_seconds=PROBE_WALL,
                                             expanded_bytes=PROBE_EXPANDED_CAP)
    if (before['cpu_seconds']+debit['cpu_seconds'] >= ledger.packet['limits']['cpu_seconds']
            or before['wall_seconds']+debit['wall_seconds'] >= ledger.packet['limits']['wall_seconds']
            or debit['expanded_bytes'] >= ledger.packet['limits']['expanded_bytes']):
        raise RuntimeError('Proven conservative debits consume original grant; no extension')
    proof = dict(status='MEASURED_REBOOT7_SETTLEMENT_READY', at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),
                 ledger_before=before, ledger_before_sha256=sha(ROOT/'ledger.json'),
                 container=info, completed_receipt_sha256=sha(receipt),
                 pending_raw_sha256=item['raw_sha256'], full_pending_expanded=full,
                 observed_progress=observed, debit=debit,
                 actual_probe_cpu_seconds=time.process_time()-cpu,
                 actual_probe_wall_seconds=time.monotonic()-started,
                 frozen_source_sha256=SOURCE_SHA, probe_source_sha256=sha(Path(__file__)),
                 logs_sha256=hashlib.sha256(log.encode()).hexdigest(),
                 original_packet_sha256=PLAN_SHA, limits=ledger.packet['limits'],
                 deadline_epoch=ledger.packet['deadline_epoch'], no_budget_reset=True,
                 prior_failed_probe_sha256=sha(ART/'probe-failure-1.json') if prior_failure else None)
    once(ART/'attempt7.log.json', dict(log=log))
    once(ART/'measurement.json', proof)
    print(json.dumps(dict(status=proof['status'], full_pending_expanded=full, debit=debit,
                         probe_cpu_seconds=proof['actual_probe_cpu_seconds'],
                         probe_wall_seconds=proof['actual_probe_wall_seconds']), sort_keys=True), flush=True)


def settle():
    proof = json.loads((ART/'measurement.json').read_text())
    if (proof['status'] != 'MEASURED_REBOOT7_SETTLEMENT_READY'
            or proof['probe_source_sha256'] != sha(Path(__file__))
            or proof['frozen_source_sha256'] != SOURCE_SHA):
        raise RuntimeError('Unreviewed measurement/source')
    ledger = frozen_ledger();before = proof['ledger_before'];debit = proof['debit']
    expected = copy.deepcopy(before)
    expected.update(status='STOPPED', cpu_seconds=before['cpu_seconds']+debit['cpu_seconds'],
                    wall_seconds=before['wall_seconds']+debit['wall_seconds'], expanded_bytes=debit['expanded_bytes'])
    if (ROOT/'ledger.json').read_bytes() == encoded(expected):
        print('Settlement already applied; no additional debit', flush=True);return
    if sha(ROOT/'ledger.json') != proof['ledger_before_sha256'] or ledger.state != before:
        raise RuntimeError('Ledger changed since measurement; do not overwrite')
    current = docker_state()
    if current != proof['container']:raise RuntimeError('Container identity/state changed')
    if time.time() >= proof['deadline_epoch']:raise RuntimeError('Original recovery deadline expired')
    for name in ['measurement.json','probe-intent.json']:
        path=ART/name
        if path.is_symlink() or path.stat().st_uid != 0 or path.stat().st_mode & 0o022:
            raise RuntimeError('Unprotected recovery evidence')
    once(ART/'settlement-prepared.json', dict(measurement_sha256=sha(ART/'measurement.json'),
         before_sha256=proof['ledger_before_sha256'], after_sha256=hashlib.sha256(encoded(expected)).hexdigest(),
         result=expected, success=False, preserves_all15_checkpoints=True))
    original_stat=(ROOT/'ledger.json').stat()
    ledger.finish(cpu_seconds=debit['cpu_seconds'], wall_seconds=debit['wall_seconds'],
                  expanded_bytes=debit['expanded_bytes'], success=False)
    os.chown(ROOT/'ledger.json', original_stat.st_uid, original_stat.st_gid)
    os.chmod(ROOT/'ledger.json', original_stat.st_mode & 0o777)
    if (ROOT/'ledger.json').read_bytes() != encoded(expected):
        raise RuntimeError('Unexpected settlement output; no resume')
    once(ART/'settlement-accepted.json', dict(status='UNCLEAN_ATTEMPT7_CONSERVATIVELY_SETTLED',
         measurement_sha256=sha(ART/'measurement.json'), ledger_sha256=sha(ROOT/'ledger.json'),
         cpu_seconds=expected['cpu_seconds'], wall_seconds=expected['wall_seconds'],
         expanded_bytes=expected['expanded_bytes'], completed=15, attempt=7,
         counter_reset=False, success=False, old_attempt_result_preserved=True))
    print(json.dumps(dict(status='SETTLED_STOPPED_NOT_SUCCESS', completed=15,
                         cpu_seconds=expected['cpu_seconds'], wall_seconds=expected['wall_seconds'],
                         expanded_bytes=expected['expanded_bytes']), sort_keys=True), flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['measure','measure-retry-2','settle']);args=parser.parse_args()
    if os.getuid() != 0:raise SystemExit('Exact administrative HMD reboot recovery only')
    os.umask(0o027);os.sched_setaffinity(0,{min(os.sched_getaffinity(0))});os.nice(10)
    # Never inherit an address-space cap into Go's Docker CLI. AS applies only
    # to this Python process after Docker reads in measure (bounded gzip reads).
    resource.setrlimit(resource.RLIMIT_CPU,(PROBE_CPU,PROBE_CPU))
    def expired(*_):raise RuntimeError('Finite recovery wall ceiling reached')
    signal.signal(signal.SIGALRM,expired);signal.alarm(PROBE_WALL)
    ART.mkdir(mode=0o750,exist_ok=True);os.chown(ART,0,1000)
    with (ART/'operation.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with contextlib.ExitStack() as stack:
            packet=json.loads((ROOT/'packet.json').read_text())
            binding=hashlib.sha256(json.dumps(packet,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
            if binding!=PLAN_SHA:raise RuntimeError('Original lock packet changed')
            paths=[RUNTIME/'state/volume_migration/20261110/checkpoint-first/resume-controller.lock']
            paths += [Path(p) for p in packet['locks']]
            for path in paths:
                handle=stack.enter_context(path.open('r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            if args.action.startswith('measure'):measure(args.action=='measure-retry-2')
            else:settle()


if __name__=='__main__':main()
