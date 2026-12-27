"""Owner-approved host-controller recovery; never alter the frozen worker.

Resume only a proven scheduled clean lease. Reuse the original controller
and its grants/locks/launch argv; wrap ONLY read-only Docker inspect/logs
timeouts, never retry a launch, data write, worker error or release.
"""
import argparse
import datetime as dt
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

BASE = Path('/etc/primus-hmd-volume/resume.py')
BASE_SHA = '66ffe4a98c1b6b1b89431896e9dfdddbc81a71ba0a66f81f458c3fb21db1a3ae'
SOURCE_SHA = '8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
ROOT = Path('/srv/primus/historical-market-data/state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1')
DEADLINE = dt.datetime(2026, 11, 12, 12, tzinfo=dt.timezone.utc).timestamp()
LEASE_ERROR = 'CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD'


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024**2), b''):
            h.update(block)
    return h.hexdigest()


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def docker_read(*args, guard, deadline=DEADLINE, read=subprocess.check_output,
                now=time.time, sleep=time.sleep, emit=print):
    require(len(args) == 2 and args[0] in {'inspect', 'logs'}
            and re.fullmatch(r'primus-hmd-okx-derivatives30-volume-20261110-a[1-9][0-9]*', args[1]),
            'only exact HMD Docker inspect/logs may use bounded retry')
    for attempt in range(3):
        guard()
        left = deadline - now()
        require(left > 0, 'original deadline reached; never extend transport wait')
        try:
            result = read(['/usr/bin/docker', *args], text=True, timeout=min(30, left))
            require(len(result) <= 64*1024**2, 'bounded control/log response exceeded')
            return result
        except subprocess.TimeoutExpired:
            emit(json.dumps(dict(event='DOCKER_READ_TIMEOUT', operation=args[0],
                                 try_number=attempt+1, maximum_tries=3)), flush=True)
            if attempt == 2:
                raise RuntimeError('three read-only Docker timeouts; retain worker/evidence, no restart') from None
            left = deadline - now()
            require(left > 0, 'original deadline reached during transport wait')
            sleep(min(2**attempt, left))


def clean_lease_proof(ledger, receipt, launch, info, expected_argv):
    attempt = ledger.get('attempts')
    name = f'primus-hmd-okx-derivatives30-volume-20261110-a{attempt}'
    state = info.get('State', {})
    completed = ledger.get('completed', {})
    require(ledger.get('status') == 'STOPPED' and isinstance(completed, dict)
            and 0 < len(completed) < 60 and type(attempt) is int,
            'only settled STOPPED incomplete checkpoint may resume')
    require(receipt.get('attempt') == attempt and receipt.get('success') is False
            and receipt.get('error') == LEASE_ERROR
            and receipt.get('expanded_bytes') == ledger.get('expanded_bytes'),
            'matching scheduled clean lease receipt required; no unclean settlement')
    require(launch.get('container') == name and launch.get('source_sha256') == SOURCE_SHA
            and launch.get('argv') == expected_argv, 'original launch/source argv changed')
    require(info.get('Name') == '/'+name and info.get('Image') == IMAGE
            and state.get('Status') == 'exited' and state.get('Running') is False
            and state.get('OOMKilled') is False and state.get('ExitCode') == 1
            and not state.get('Error') and not state.get('Dead')
            and not state.get('Paused') and not state.get('Restarting'),
            'clean lease bootstrap exit1 required; refuse live/OOM/crash/other worker')
    command = ['-I', '-B', '/output/checkpoint-orchestration-20261110/bootstrap.py', 'run']
    config = info.get('Config', {})
    require(config.get('User') == '1000:1000' and config.get('Entrypoint') == ['python']
            and config.get('Cmd') == command and info.get('Args') == command,
            'worker identity/entrypoint changed')
    host = info.get('HostConfig', {})
    expected = dict(NanoCpus=2_000_000_000, Memory=4*1024**3, MemorySwap=4*1024**3,
                    PidsLimit=128, NetworkMode='none', ReadonlyRootfs=True,
                    CapDrop=['ALL'], SecurityOpt=['no-new-privileges'],
                    RestartPolicy=dict(Name='no', MaximumRetryCount=0),
                    Tmpfs={'/tmp': 'rw,exec,nosuid,size=768m'})
    require(all(host.get(k) == v for k, v in expected.items()), 'worker resource/security drift')
    mounts = set()
    for index, item in enumerate(expected_argv):
        if item == '--mount':
            fields = expected_argv[index+1].split(',')
            values = dict(field.split('=', 1) for field in fields if '=' in field)
            mounts.add((values['type'], values['src'], values['dst'], 'readonly' not in fields))
    actual = {(m.get('Type'), m.get('Source'), m.get('Destination'), m.get('RW'))
              for m in info.get('Mounts', [])}
    require(actual == mounts and len(actual) == len(info.get('Mounts', [])), 'worker mount drift')
    return dict(status='CLEAN_LEASE_RECOVERY_PROOF_PASS', attempt=attempt,
                completed=len(completed), exit_code=1, oom=False,
                cpu_seconds=ledger['cpu_seconds'], wall_seconds=ledger['wall_seconds'],
                expanded_bytes=ledger['expanded_bytes'], source_sha256=SOURCE_SHA)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check', action='store_true')
    modes.add_argument('--run-approved', action='store_true')
    parser.add_argument('config'); parser.add_argument('config_sha256')
    args = parser.parse_args()
    require(os.getuid() == 0 and os.environ.get('PRIMUS_HMD_CONTROLLER_RECOVERY_20261111_APPROVED') == 'approved',
            'exact root controller recovery approval required')
    require(sha(args.config) == args.config_sha256, 'root recovery config changed')
    cfg = json.loads(Path(args.config).read_text())
    require(sha(BASE) == BASE_SHA and sha(__file__) == cfg['wrapper_sha256'], 'reviewed host source changed')
    for path, expected in cfg['pins'].items():
        require(sha(path) == expected, 'pinned recovery input changed: '+path)
    require(time.time() < DEADLINE, 'original batch deadline passed')
    # Import the unchanged controller through its ORIGINAL frozen ZIP path.
    # Keep __file__ pointing at BASE so existing source-test/grant pins remain
    # exact; only its Docker read transport is wrapped in this host process.
    original_args = sys.argv
    sys.argv = [str(BASE), 'run']
    try:
        spec = importlib.util.spec_from_file_location('frozen_hmd_controller', BASE)
        base = importlib.util.module_from_spec(spec); spec.loader.exec_module(base)
    finally:
        sys.argv = original_args
    base.active()
    base.docker = lambda *a: docker_read(*a, guard=base.active)
    ledger = base.output_ledger(ROOT)
    require(sha(ROOT/'ledger.json') == cfg['checkpoint_sha256']
            and sha(ROOT/'attempt-result.json') == cfg['receipt_sha256'], 'initial settled checkpoint changed')
    require(ledger.binding == '7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511'
            and ledger.packet['deadline_epoch'] == DEADLINE
            and ledger.packet['limits']['cpu_seconds'] == 96000
            and ledger.packet['limits']['wall_seconds'] == 108000
            and ledger.packet['limits']['expanded_bytes'] == 512*1024**3
            and ledger.packet['limits']['output_bytes'] == 32*1024**3, 'original effective budgets changed')
    require(not (ROOT/'checkpoint-pause.request.json').exists(), 'owner pause marker; do not resume')
    attempt = ledger.state['attempts']; name, argv = base.command(False, attempt)
    launch = json.loads((ROOT/f'volume-launch-attempt-{attempt}.json').read_text())
    proof = clean_lease_proof(ledger.state, json.loads((ROOT/'attempt-result.json').read_text()),
                              launch, base.inspect(name), argv)
    print(json.dumps(proof, sort_keys=True), flush=True)
    if args.check:
        return
    activation = Path(cfg['activation'])
    require(activation.parent == Path('/srv/primus/historical-market-data/state/volume_migration/20261110/controller-recovery-20261111'),
            'fixed private recovery output only')
    os.umask(0o027)
    with activation.open('x') as stream:
        json.dump(dict(proof, config_sha256=args.config_sha256,
                       at_utc=dt.datetime.now(dt.timezone.utc).isoformat()), stream, sort_keys=True)
        stream.flush(); os.fsync(stream.fileno())
    # Original serialization, clean-only leases, accounting, argv, guards and
    # stop semantics are reused without changing one byte in the worker.
    base.run()


if __name__ == '__main__':
    main()
