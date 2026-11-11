"""One owner-approved recovery of the clean attempt28 checkpoint (50/60).

Never modify a worker, old control, R queue, grant, ledger, or maintenance job.
The only new optimizer-config field is its activation checkpoint hash. Existing
frozen source/guards/leases/accounting run unchanged; no generic crash recovery.
"""
import argparse
from contextlib import ExitStack
import copy
import datetime as dt
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
ART = RUNTIME/'state/volume_migration/20261110/checkpoint50-recovery-20261111'
CONTROL = Path('/etc/primus-hmd-volume/optimizer-20261111-r1.py')
OLD_CONFIG = Path('/etc/primus-hmd-volume/optimizer-20261111-r1.json')
NEW_CONFIG = Path('/etc/primus-hmd-volume/optimizer-checkpoint50-20261111.json')
DROPIN = Path('/etc/systemd/system/primus-hmd-derivatives30-volume-20261110.service.d/20261111-zz-checkpoint50.conf')
QUEUE = RUNTIME/'state/okx_historical/phase_h10_r_pending/20261111-r-optimization-v3/config.json'
QUEUE_SHA = '8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051'
OLD_CONFIG_SHA = 'c01037c707ef3712e5bc140e4c4eff848dc5b47d1516dfa86acafb5d4be22b9f'
LEDGER_SHA = '0d3aea2da56d9e459900ecb12374bac4564f7cb56bbbb3f0b4505f886f93fc1f'
RECEIPT_SHA = '3a700dc21e9ed5b191674d67e634877e85b1ddcdd80ed94b8478d11fea5e65ef'
SOURCE_SHA = '15379ada8f0f316ee1831d2ae5c49b509ecc9f1e52b337b95eb7f5688f194fcf'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
UNIT = 'primus-hmd-derivatives30-volume-20261110.service'
R_UNIT = 'primus-hmd-okx-native-r-20261111.service'
FOLDER = ROOT/'derivative-optimization-20261111-v2'
DEADLINE = dt.datetime(2026, 11, 12, 12, tzinfo=dt.timezone.utc).timestamp()


def require(value, message):
    if not value:
        raise RuntimeError(message)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def run(*args):
    return subprocess.check_output(list(args), text=True, timeout=30)


def validate_checkpoint(ledger, receipt, now):
    require(now < DEADLINE, 'original deadline expired')
    require(ledger.get('status') == 'STOPPED' and ledger.get('attempts') == 28
            and isinstance(ledger.get('completed'), dict) and len(ledger['completed']) == 50,
            'exact settled attempt28/50 checkpoint required')
    require(receipt == dict(attempt=28, success=False,
                           error='CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD',
                           expanded_bytes=ledger['expanded_bytes']), 'clean scheduled lease receipt required')
    require(ledger.get('packet_sha256') == '7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511'
            and ledger.get('cpu_seconds') == 56740.324164
            and ledger.get('wall_seconds') == 49874.421222493984
            and ledger.get('expanded_bytes') == 174777448448,
            'exact cumulative accounting must stay unchanged')


def resume_config(old, checkpoint_sha):
    require(checkpoint_sha == LEDGER_SHA, 'unreviewed checkpoint pin')
    new = copy.deepcopy(old)
    new['resume_ledger_sha256'] = checkpoint_sha
    require({k: v for k, v in new.items() if k != 'resume_ledger_sha256'} ==
            {k: v for k, v in old.items() if k != 'resume_ledger_sha256'},
            'only activation checkpoint pin may change')
    return new


def require_queue():
    require(sha(QUEUE) == QUEUE_SHA, 'R queue drift; no repin authority')
    q = read(QUEUE)
    for p, expected in q['pins'].items():
        require(sha(p) == expected, 'existing R pin drift: '+p)
    require(not (RUNTIME/'state/okx_historical/phase_h10_derivative_release/activation.json').exists(),
            'R already activated; no repeated publisher')
    return len(q['pins'])


def verify_worker(info, launch, *, attempt=28, running=False):
    name = f'primus-hmd-okx-derivatives30-volume-20261110-a{attempt}'
    state, host, cfg = info['State'], info['HostConfig'], info['Config']
    require(info['Name'] == '/'+name and info['Image'] == IMAGE
            and launch['container'] == name and launch['source_sha256'] == SOURCE_SHA,
            'exact original worker/source required')
    require(state['Running'] is running and state['Status'] == ('running' if running else 'exited')
            and not state['OOMKilled'] and not state['Error'] and not state['Dead']
            and not state['Paused'] and not state['Restarting']
            and (running or state['ExitCode'] == 1), 'unclean/live/OOM worker refused')
    require(cfg['User'] == '1000:1000' and cfg['Entrypoint'] == ['python']
            and info['Args'] == ['-I', '-B', '/output/derivative-optimization-20261111-v2/bootstrap.py', 'run'],
            'worker command changed')
    expected = dict(NanoCpus=2_000_000_000, Memory=4*1024**3, MemorySwap=4*1024**3,
                    PidsLimit=128, NetworkMode='none', ReadonlyRootfs=True,
                    CapDrop=['ALL'], SecurityOpt=['no-new-privileges'],
                    RestartPolicy=dict(Name='no', MaximumRetryCount=0),
                    Tmpfs={'/tmp': 'rw,exec,nosuid,size=768m'})
    require(all(host.get(k) == v for k, v in expected.items()), 'worker resource/security drift')
    mounts = set()
    argv = launch['argv']
    for i, token in enumerate(argv):
        if token == '--mount':
            fields = argv[i+1].split(',')
            values = dict(f.split('=', 1) for f in fields if '=' in f)
            mounts.add((values['type'], values['src'], values['dst'], 'readonly' not in fields))
    actual = {(m['Type'], m['Source'], m['Destination'], m['RW']) for m in info['Mounts']}
    require(actual == mounts and len(actual) == len(info['Mounts']), 'worker mount drift')


def verify_day_metadata(ledger):
    inputs = {p['product']+'-'+p['day']: p for p in read(ROOT/'packet.json')['inputs']}
    total = 0
    for key, pins in ledger['completed'].items():
        directory = ROOT/'days'/key
        require(key in inputs and directory.parent == ROOT/'days', 'invalid completed day key')
        require(sha(directory/'result.json') == pins['receipt_sha256']
                and sha(directory/'qualified.json') == pins['qualification_sha256'], 'checkpoint receipt drift')
        result, qualified = read(directory/'result.json'), read(directory/'qualified.json')
        part = result['variants']['i64-zstd6']
        require(qualified['part'] == {k: part[k] for k in ('path', 'bytes', 'sha256')}
                and qualified['raw'] == inputs[key]
                and qualified['logical_readback'] == 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
                and qualified['gzip_eof_crc'] == 'PASS', 'unqualified completed checkpoint')
        path = directory/part['path']
        require(not path.is_symlink() and path.is_file() and path.stat().st_size == part['bytes'],
                'completed payload missing/size drift')
        total += part['bytes']
    return total


def preflight():
    require(sha(OLD_CONFIG) == OLD_CONFIG_SHA, 'old optimizer control changed')
    cfg = read(OLD_CONFIG)
    require(sha(CONTROL) == cfg['controller_sha256'], 'controller source changed')
    for p, expected in cfg['pins'].items():
        require(sha(p) == expected, 'old control input drift: '+p)
    require(sha(ROOT/'ledger.json') == LEDGER_SHA and sha(ROOT/'attempt-result.json') == RECEIPT_SHA,
            'exact stopped checkpoint changed')
    ledger, receipt = read(ROOT/'ledger.json'), read(ROOT/'attempt-result.json')
    validate_checkpoint(ledger, receipt, time.time())
    require(not (ROOT/'checkpoint-pause.request.json').exists(), 'operator pause marker present')
    for unit in (UNIT, R_UNIT):
        status = run('systemctl', 'show', unit, '-p', 'ActiveState', '--value').strip()
        require(status == 'failed', 'expected stopped failed unit: '+unit)
    launch = read(ROOT/'volume-launch-attempt-28.json')
    info = json.loads(run('/usr/bin/docker', 'inspect', launch['container']))[0]
    verify_worker(info, launch)
    spec = importlib.util.spec_from_file_location('existing_checkpoint50_optimizer', CONTROL)
    optimizer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(optimizer)
    optimizer.validate_grant()
    base = optimizer.load_base()
    base.active()
    effective = base.output_ledger(ROOT)
    require(effective.packet['deadline_epoch'] == DEADLINE
            and effective.packet['limits']['cpu_seconds'] == 96000
            and effective.packet['limits']['wall_seconds'] == 108000
            and effective.packet['limits']['expanded_bytes'] == 512*1024**3
            and effective.packet['limits']['output_bytes'] == 32*1024**3, 'effective budgets drift')
    return dict(status='CHECKPOINT50_RECOVERY_PREFLIGHT_PASS', completed=50, attempt=28,
                checkpoint_sha256=LEDGER_SHA, receipt_sha256=RECEIPT_SHA,
                completed_payload_stat_bytes=verify_day_metadata(ledger),
                full_payload_rehash='DEFERRED_TO_UNCHANGED_RESOURCE_BOUNDED_WORKER',
                R_pins_verified=require_queue(), R_queue_sha256=QUEUE_SHA,
                controller_sha256=sha(CONTROL), helper_sha256=sha(__file__),
                old_config_sha256=OLD_CONFIG_SHA, source_sha256=SOURCE_SHA,
                cpu_seconds=ledger['cpu_seconds'], wall_seconds=ledger['wall_seconds'],
                expanded_bytes=ledger['expanded_bytes'], deadline_utc='2026-11-12T12:00:00Z')


def once(path, data):
    require(not path.exists() and not path.is_symlink(), 'one-use artifact exists: '+str(path))
    with path.open('xb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.chown(path, 0, 1000)
    os.chmod(path, 0o640)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2)+'\n').encode()


def activate():
    proof = preflight()
    # Nonblocking probe only: never steal, unlink, kill, or hold maintenance locks.
    with ExitStack() as stack:
        for p in read(ROOT/'packet.json')['locks']:
            f = stack.enter_context(Path(p).open('r+'))
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    require(not ART.exists() and not NEW_CONFIG.exists() and not DROPIN.exists(), 'recovery already registered')
    ART.mkdir(mode=0o750)
    os.chown(ART, 0, 1000)
    for n in ('ledger.json', 'attempt-result.json', 'progress.json', 'volume-launch-attempt-28.json'):
        once(ART/('prior-'+n), (ROOT/n).read_bytes())
    for unit, name in ((UNIT, 'controller'), (R_UNIT, 'R-waiter')):
        once(ART/(name+'-before.log'), run('journalctl', '-u', unit, '-n', '35', '--no-pager').encode())
    new = resume_config(read(OLD_CONFIG), LEDGER_SHA)
    once(NEW_CONFIG, encoded(new))
    proof.update(new_config_sha256=sha(NEW_CONFIG),
                 only_config_change='resume_ledger_sha256',
                 original_config_preserved=True, R_queue_changed=False,
                 maintenance_signals=0, raw_deleted=0, budgets_reset=False,
                 at_utc=dt.datetime.now(dt.timezone.utc).isoformat())
    once(ART/'preflight.json', encoded(proof))
    text = ('[Service]\nExecStart=\nExecStart=/usr/bin/python3 -I -B '
            +str(CONTROL)+' run --config '+str(NEW_CONFIG)+' --config-sha256 '+sha(NEW_CONFIG)+'\n')
    once(DROPIN, text.encode())
    run('systemctl', 'daemon-reload')
    require(sha(ROOT/'ledger.json') == LEDGER_SHA, 'checkpoint moved before activation')
    require_queue()
    run('systemctl', 'start', UNIT)
    once(ART/'controller-started.json', encoded(dict(status='CONTROLLER_START_REQUESTED',
        new_config_sha256=sha(NEW_CONFIG), dropin_sha256=sha(DROPIN), at_utc=dt.datetime.now(dt.timezone.utc).isoformat())))
    print(json.dumps(proof), flush=True)


def attach():
    require((ART/'controller-started.json').exists(), 'exact recovery not activated')
    require(sha(NEW_CONFIG) == read(ART/'preflight.json')['new_config_sha256'], 'new config drift')
    require(time.time() < DEADLINE, 'original deadline expired')
    require(run('systemctl', 'is-active', UNIT).strip() == 'active', 'controller not active')
    ledger = read(ROOT/'ledger.json')
    require(ledger['status'] == 'RUNNING' and ledger['attempts'] == 29
            and len(ledger['completed']) >= 50, 'actual attempt29 worker must have begun')
    launch = read(ROOT/'volume-launch-attempt-29.json')
    info = json.loads(run('/usr/bin/docker', 'inspect', launch['container']))[0]
    verify_worker(info, launch, attempt=29, running=True)
    require_queue()
    require(run('systemctl', 'show', R_UNIT, '-p', 'ActiveState', '--value').strip() == 'failed', 'R waiter state changed')
    require(not (ART/'R-reattached.json').exists(), 'one-use R reattachment consumed')
    run('systemctl', 'start', R_UNIT)
    require(run('systemctl', 'is-active', R_UNIT).strip() == 'active', 'R waiter failed to attach')
    once(ART/'R-reattached.json', encoded(dict(status='SAME_UNCHANGED_R_WAITER_REATTACHED',
        queue_sha256=QUEUE_SHA, controller_active=True, attempt=29,
        at_utc=dt.datetime.now(dt.timezone.utc).isoformat(), R_invoked=False)))
    print('SAME_UNCHANGED_R_WAITER_REATTACHED', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('check', 'activate-approved', 'attach-R-approved'))
    args = p.parse_args()
    require(os.geteuid() == 0, 'scoped root HMD controls required')
    os.umask(0o027)
    if args.action == 'check':
        print(json.dumps(preflight()), flush=True)
        return
    require(os.environ.get('PRIMUS_HMD_CHECKPOINT50_RECOVERY_20261111_APPROVED') == 'approved',
            'exact owner checkpoint50 recovery approval required')
    if args.action == 'activate-approved':
        activate()
    else:
        attach()


if __name__ == '__main__':
    main()
