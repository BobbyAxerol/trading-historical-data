"""Owner-approved ONE offline final-test unit; never a general build bypass."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
import time
import unittest

REPO = Path('/srv/primus/src/historical-market-data')
OUTPUT = Path('/srv/primus/historical-market-data/state/okx_historical/phase_h06_nonbook/20261112-T1-v1')
PYTHON = '/home/bobby/pool_alpha/.venv/bin/python'
UNIT = 'primus-hmd-okx-t1-r2-final-test-20261112-v2'
STEM = 'final-test-exception-v2'
APPROVAL = 'PRIMUS_HMD_T1_R2_FINAL_TEST_REPLACEMENT_20261112_APPROVED'
WALL_SECONDS = 119
DEADLINE = 1794481200
MAX_OUTPUT = 8 * 1024**2
PRIOR_PINS = {
    'final-test-exception-v1.json': 'd36c0edcb77f799b17af5023575d18e5561dd4412c0908a0a64e6c7dc0a55398',
    'final-test-exception-v1-output.log': '0d5ed48e81cd3ce3f37d425c1c3cad7e417e18ae1dbf6f86ee2f5bf67b582c97',
    'final-test-exception-v1-result.json': '92c97853f07c05460ca7a6c2ffcd5a081bd03c282f5f2a5a36c1569b38f99691'}
TESTS = tuple('tests.' + name for name in (
    'test_okx_nonbook_t1', 'test_okx_nonbook_transport', 'test_okx_nonbook_archive',
    'test_okx_nonbook_archive_plan', 'test_okx_history_ingest', 'test_okx_core_history',
    'test_okx_nonbook_recovery', 'test_okx_nonbook_resume', 'test_okx_nonbook_status',
    'test_okx_nonbook_deadline', 'test_okx_nonbook_r2', 'test_okx_core30'))


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def require_authority(env, now):
    if env.get(APPROVAL) != 'approved' or now >= DEADLINE - 180:
        raise RuntimeError('ONE_TEST_APPROVAL_OR_DEADLINE')


def exclusive_json(path, value):
    raw = json.dumps(value, sort_keys=True)
    if len(raw.encode()) > 64 * 1024:
        raise RuntimeError('ONE_TEST_METADATA_LIMIT')
    with path.open('x') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def prior_evidence(root):
    charged = 0
    for name, expected in PRIOR_PINS.items():
        path = root / name
        if path.is_symlink() or path.stat().st_size > 64 * 1024:
            raise RuntimeError('PRIOR_TEST_RECEIPT_PATH_OR_SIZE')
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != expected:
            raise RuntimeError('PRIOR_TEST_RECEIPT_PIN')
        charged += len(raw)
    return dict(receipt_sha256=dict(PRIOR_PINS), prior_output_bytes=charged,
                prior_wall_seconds=0.173, prior_cpu_seconds=0.168)


def verify_limits(directory, *, worker):
    expected = {'cpu.max': '100000 100000' if worker else '300000 100000',
                'memory.max': str((1 if worker else 8) * 1024**3)}
    if worker:
        expected.update({'memory.swap.max': '0', 'pids.max': '128'})
    for name, value in expected.items():
        if (directory / name).read_text().strip() != value:
            raise RuntimeError('TEST_CGROUP_LIMIT_' + name)


def unit_command(parent_netns):
    properties = ('Slice=primus-build.slice', 'CPUQuota=100%', 'MemoryHigh=768M',
                  'MemoryMax=1G', 'MemorySwapMax=0', 'TasksMax=128', 'RuntimeMaxSec=119',
                  'TimeoutStopSec=5', 'KillMode=control-group', 'Restart=no',
                  'PrivateNetwork=yes', 'PrivateTmp=yes', 'NoNewPrivileges=yes',
                  'ProtectSystem=strict', 'ProtectHome=read-only',
                  'ReadOnlyPaths=' + str(REPO) + ' /home/bobby/pool_alpha')
    return ['sudo', '-n', 'systemd-run', '--unit=' + UNIT, '--wait', '--pipe', '--collect',
            '--uid=1000', '--gid=1000', '--working-directory=' + str(REPO),
            *['--property=' + item for item in properties],
            '--setenv=PYTHONDONTWRITEBYTECODE=1', '--setenv=OMP_NUM_THREADS=1',
            '--setenv=OPENBLAS_NUM_THREADS=1', PYTHON, '-I', '-B',
            str(REPO / 'tools/nonbook_t1_final_test.py'), '--inside',
            '--parent-netns', parent_netns]


def verify_network(parent_netns, netns, interfaces):
    if not (parent_netns.startswith('net:[') and parent_netns.endswith(']')
            and netns.startswith('net:[') and netns.endswith(']')
            and netns != parent_netns and set(interfaces) == {'lo'}):
        raise RuntimeError('TEST_NETWORK_ISOLATION')


def inside(parent_netns):
    if os.getuid() != 1000 or Path.cwd().resolve() != REPO or time.time() >= DEADLINE - 60:
        raise RuntimeError('TEST_IDENTITY_OR_DEADLINE')
    relative = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
    cg = Path('/sys/fs/cgroup') / relative.lstrip('/')
    if cg.name != UNIT + '.service' or cg.parent.name != 'primus-build.slice':
        raise RuntimeError('TEST_CGROUP_PLACEMENT')
    verify_limits(cg, worker=True)
    verify_limits(cg.parent, worker=False)
    netns = os.readlink('/proc/self/ns/net')
    # Query this process's network view, not a potentially inherited sysfs mount.
    interfaces = {line.split(':', 1)[0].strip() for line in
                  Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    print(json.dumps(dict(status='ONE_TEST_NETWORK_OBSERVATION',
        parent_network_namespace=parent_netns, network_namespace=netns,
        interfaces=sorted(interfaces))), flush=True)
    verify_network(parent_netns, netns, interfaces)
    print(json.dumps(dict(status='ONE_TEST_ISOLATION_VERIFIED', cgroup=str(cg),
                          network_namespace=netns, interfaces=['lo'], cpu=1,
                          memory_bytes=1024**3, swap_bytes=0, pids=128)), flush=True)
    sys.path.insert(0, str(REPO))
    suite = unittest.defaultTestLoader.loadTestsFromNames(TESTS)
    if suite.countTestCases() != 135:
        raise RuntimeError('TEST_COUNT_DRIFT')
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    if not result.wasSuccessful() or result.skipped or result.testsRun != 135:
        raise SystemExit(1)
    print('ONE_TEST_RESULT_135_PASS_ZERO_SKIPS', flush=True)


def bounded_capture(command, output_path, seconds, *, output_cap=MAX_OUTPUT):
    captured = io.BytesIO()
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        with output_path.open('xb') as output, selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            end = time.monotonic() + seconds
            while selector.get_map():
                if time.monotonic() >= end:
                    raise TimeoutError('ONE_TEST_WALL_LIMIT')
                for key, _ in selector.select(min(1, max(0, end - time.monotonic()))):
                    block = os.read(key.fileobj.fileno(), 65536)
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    if captured.tell() + len(block) > output_cap:
                        raise RuntimeError('ONE_TEST_OUTPUT_LIMIT')
                    captured.write(block)
                    output.write(block)
            output.flush()
            os.fsync(output.fileno())
        return subprocess.CompletedProcess(command, process.wait(timeout=5),
                                           captured.getvalue().decode(errors='replace'), '')
    except BaseException:
        # Only this uniquely named, owner-approved transient test unit is stopped.
        subprocess.run(['sudo', '-n', 'systemctl', 'stop', UNIT + '.service'],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        raise
    finally:
        process.stdout.close()


def run_exception(source_sha, test_sha):
    require_authority(os.environ, time.time())
    if os.getuid() != 1000 or Path.cwd().resolve() != REPO:
        raise RuntimeError('EXACT_BOBBY_CHECKOUT_REQUIRED')
    verify_limits(Path('/sys/fs/cgroup/primus.slice/primus-build.slice'), worker=False)
    if any((OUTPUT / name).exists() or (OUTPUT / name).is_symlink() for name in (
            'recovery-r2-registration.json', 'recovery-r2-source.zip',
            'recovery-r2-deadline-amendment.json', 'numeric-recovery-v2')):
        raise RuntimeError('R2_ALREADY_CONSUMED')
    pins = dict(source_sha)
    pins.update(test_sha)
    if any(digest(REPO / path) != value for path, value in pins.items()):
        raise RuntimeError('ONE_TEST_SOURCE_DRIFT')
    prior = prior_evidence(OUTPUT)
    # Reserve both new receipts as well as every byte of retained v1 evidence.
    output_cap = MAX_OUTPUT - prior['prior_output_bytes'] - 2 * 64 * 1024
    command = unit_command(os.readlink('/proc/self/ns/net'))
    # Exclusive authority is durable BEFORE the unit can start. No second run.
    exclusive_json(OUTPUT / (STEM + '.json'), dict(
        status='OWNER_APPROVED_ONE_REPLACEMENT_FINAL_TEST', command=command, source_sha256=source_sha,
        test_sha256=test_sha, deadline_epoch=DEADLINE, registered_epoch=time.time(),
        wall_seconds=WALL_SECONDS, cpu=1, memory_bytes=1024**3,
        aggregate_output_cap_bytes=MAX_OUTPUT, output_cap_bytes=output_cap, prior=prior))
    result_path = OUTPUT / (STEM + '-result.json')
    output_path = OUTPUT / (STEM + '-output.log')
    try:
        tested = bounded_capture(command, output_path, WALL_SECONDS + 15, output_cap=output_cap)
        tested.check_returncode()
        if 'ONE_TEST_RESULT_135_PASS_ZERO_SKIPS' not in tested.stdout:
            raise RuntimeError('ONE_TEST_RESULT_MISSING')
        if any(digest(REPO / path) != value for path, value in pins.items()):
            raise RuntimeError('ONE_TEST_SOURCE_DRIFT')
        exclusive_json(result_path, dict(status='PASS_135_ZERO_SKIPS', returncode=0,
            output_sha256=digest(output_path),
            source_sha256=source_sha, test_sha256=test_sha, finished_epoch=time.time()))
        return tested
    except BaseException as error:
        exclusive_json(result_path, dict(status='FAILED_RETAINED_NO_SECOND_EXCEPTION',
                       error_type=type(error).__name__, finished_epoch=time.time()))
        raise


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inside', action='store_true', required=True)
    parser.add_argument('--parent-netns', required=True)
    options = parser.parse_args()
    inside(options.parent_netns)
