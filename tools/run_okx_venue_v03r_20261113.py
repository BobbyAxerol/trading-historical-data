"""One-use V03-R queue, AFTER actual B2/N02 settlement. No retry/publication."""
import argparse
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

from collectors.okx.client import decode_envelope
from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import crypto_registry_scope, require
from collectors.okx.venue_v03r_packet import (APPROVAL, BOOT, CAPS, CORE5, GIB, IDENTITY_SHA,
    LATEST_ADMISSION, MANIFEST, MIB, OLD_OUTPUT, OLD_RESULT_SHA, PREP_CPU, PREP_READ,
    PROBE_RESULT_SHA, REGISTRY_SHA)
from tools.okx_overnight.a1_meter import allocation, process_io
from tools.okx_overnight.n02_bundle import closure, pack
from tools.run_okx_nonbook_t1_20261112 import REPO, RUNTIME, IMAGE, IDENTITY, LEASES, POLICY

BASE = RUNTIME/'state/okx_historical/phase_venue_compat'
ROOT = BASE/'20261113-v03r-v1'
OLD = BASE/'20261113-v03-v1'
PROBE = BASE/'20261113-source-proof-v1'
N = RUNTIME/'state/okx_historical/phase_n_overnight/20261113-N-v1'
UNIT = 'primus-hmd-okx-venue-v03r-20261113'
NAME = UNIT+'-v1'
B2_CID = 'e529783773448a0fcdf739851d2951430ba7faac4c0d07dacb6a99bd577d290a'
B2_REG = 'b14532239261c4fe518f0444be5b6e4494cf2c9f6f3ae414e743d345a81695e9'
WAITER = 'primus-hmd-okx-n02-b2-waiter-20261113.service'
TESTS = ['tests.'+p.stem for p in sorted((REPO/'tests').glob('test_okx_venue*.py'))] + [
    'tests.test_storage_manifest', 'tests.test_binance_usdm_quarterly']
NAMESPACE_AMENDMENT = False
PRIOR_PREP_CPU = 0
PRIOR_PREP_READ = 0
PRIOR_QUEUE = BASE/'20261113-v03r-v1'
PRIOR_QUEUE_SOURCE = 'd712db432a9af942df34896ebd0ad3971a604e3765c44a0cf663ba66a2a5a38f'
PRIOR_STOP = 'fba6d5a9b2708bf86351ed5282fbaa675e0bc4b29ed2f4ab26248b117ff30df0'


def configure_namespace_amendment():
    """Separate unactivated source amendment; never overwrite/restart old queue."""
    global ROOT, UNIT, NAME, APPROVAL, PREP_CPU, PRIOR_PREP_CPU, PRIOR_PREP_READ, NAMESPACE_AMENDMENT
    require(not NAMESPACE_AMENDMENT, 'V03R_NAMESPACE_PROFILE_SELECT_ONCE')
    ROOT = BASE/'20261113-v03r1-v1'
    UNIT = 'primus-hmd-okx-venue-v03r1-20261113'
    NAME = UNIT+'-v1'
    APPROVAL = 'PRIMUS_HMD_OKX_V03R1_20261113_APPROVED'
    PREP_CPU, PRIOR_PREP_CPU, PRIOR_PREP_READ = 60, 120, 128*MIB
    NAMESPACE_AMENDMENT = True


def namespace_amendment_inputs():
    require(sha(PRIOR_QUEUE/'source.zip') == PRIOR_QUEUE_SOURCE
        and sha(PRIOR_QUEUE/'namespace-preflight-stop.json') == PRIOR_STOP, 'V03R_NAMESPACE_PRIOR_PINS')
    stop = json.loads((PRIOR_QUEUE/'namespace-preflight-stop.json').read_bytes())
    require(stop['status'] == 'V03R_METADATA_QUEUE_STOPPED_BEFORE_TEST_OR_CAPTURE'
        and stop['worker_activations'] == stop['new_get'] == 0
        and not any((PRIOR_QUEUE/name).exists() for name in
            ('registration.json', 'container.json', 'transport', 'started.json', 'test-host.json', 'test-image.json')),
        'V03R_NAMESPACE_NO_PRIOR_ACTIVATION_OR_STARTED_TEST')
    actual = subprocess.check_output(['sudo', '-n', 'systemctl', 'show',
        'primus-hmd-okx-venue-v03r-20261113.service', '-p', 'ActiveState', '--value'], text=True, timeout=20).strip()
    require(actual == 'inactive', 'V03R_NAMESPACE_OLD_QUEUE_MUST_REMAIN_STOPPED')
    return dict(prior_queue_source_sha256=PRIOR_QUEUE_SOURCE, prior_stop_sha256=PRIOR_STOP,
        prior_prep_cpu_debit=PRIOR_PREP_CPU, prior_prep_read_debit=PRIOR_PREP_READ,
        same_first_capture_unused=True)


def docker_inspect(name):
    return json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', name], text=True, timeout=20))[0]


def terminal_state(actual):
    require(actual['Image'] == IMAGE and actual['RestartCount'] == 0
        and not actual['State']['OOMKilled'] and not actual['State']['Dead']
        and actual['HostConfig']['RestartPolicy']['Name'] == 'no', 'V03R_PREDECESSOR_UNCLEAN')
    if actual['State']['Running']:
        return False
    require(actual['State']['Status'] == 'exited' and not actual['State']['Error'], 'V03R_PREDECESSOR_EXIT_REQUIRED')
    return True


def priority_settled():
    """Never race the finite N02 waiter or actual writer, even on deadline."""
    require(sha(N/'n01-b2-registration.json') == B2_REG, 'V03R_B2_REGISTRATION_DRIFT')
    b2 = docker_inspect(B2_CID)
    require(b2['Id'] == B2_CID, 'V03R_EXACT_B2_ID')
    if not terminal_state(b2):
        return None
    require((N/'n01-b2-result.json').exists() or (N/'n01-b2-failure.json').exists(), 'V03R_B2_TERMINAL_RECEIPT')
    state = subprocess.check_output(['sudo', '-n', 'systemctl', 'show', WAITER,
        '-p', 'ActiveState', '--value'], text=True, timeout=20).strip()
    if state in {'active', 'activating', 'deactivating', 'reloading'}:
        return None
    require(state in {'inactive', 'failed'} and (N/'n02-b2-autowaiter-result.json').is_file(),
            'V03R_WAITER_TERMINAL_RECEIPT')
    controller_lock = N/'n02-controller.lock'
    if controller_lock.exists():
        with controller_lock.open('r+') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return None
    # A coordinator can fail after launching A1: inspect every recorded actual
    # N02 container as well, never use waiter state as a writer-exit substitute.
    refs = {}
    for p in sorted([*N.glob('n02-*-container.json'), *N.glob('n02-a?-launch.json')]):
        value = json.loads(p.read_bytes())
        cid = value.get('container_id')
        require(isinstance(cid, str) and len(cid) == 64, 'V03R_N02_CONTAINER_ID_REQUIRED')
        actual = docker_inspect(cid)
        require(actual['Id'] == cid, 'V03R_N02_ACTUAL_ID')
        if not terminal_state(actual):
            return None
        refs[p.name] = dict(container_id=cid, exit_code=actual['State']['ExitCode'], receipt_sha256=sha(p))
    if (N/'n02-a1-registration.json').exists():
        require(refs, 'V03R_N02_REGISTERED_BUT_ACTUAL_WRITER_UNKNOWN')
    return dict(status='PRIORITY_SETTLED_NOT_DATA_ACCEPTANCE', b2_exit_code=b2['State']['ExitCode'],
        waiter_result_sha256=sha(N/'n02-b2-autowaiter-result.json'), n02_containers=refs)


def preflight():
    require(os.getuid() == 1000 and Path.cwd().resolve() == REPO, 'V03R_EXACT_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip()
        == 'feat/option-ingestion', 'V03R_EXACT_BRANCH')
    mount = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=20))
    require(mount['status'] == 'ACTIVE_BINDINGS_VERIFIED', 'V03R_MOUNT_GUARD')
    require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json') == MANIFEST
        and sha('/etc/primus-hmd-volume/policy.json') == POLICY and sha(IDENTITY) == IDENTITY_SHA
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == BOOT, 'V03R_PIN_DRIFT')
    require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json', time.time())['healthy'], 'V03R_MONITOR')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024 >= 8*GIB, 'V03R_ADMISSION_RAM')
    for path, floor in ((BASE, 305+12), (RUNTIME/'logs', 105)):
        st = os.statvfs(path)
        require(st.f_bavail*st.f_frsize >= floor*GIB and st.f_favail >= 100000, 'V03R_ADMISSION_DISK_INODES')
    require(sha(OLD/'result.json') == OLD_RESULT_SHA and sha(PROBE/'result.json') == PROBE_RESULT_SHA
        and sha(PROBE/'response-02.json') == REGISTRY_SHA, 'V03R_SOURCE_INPUT_PINS')
    old = json.loads((OLD/'transport/budget.json').read_bytes())
    require((old['attempts'], old['response_bytes'], old['reserved_bytes'], old['pending'])
        == (16, 3036747, 0, None), 'V03R_OLD_SPENT_LEDGER_UNCERTAIN')
    # Commit checks are source-member based, not HEAD based.
    pins = json.loads((N/'n02-b2-autowaiter-registration.json').read_bytes())['source_sha256']
    require(all(sha(REPO/name) == pin for name, pin in pins.items()), 'V03R_N02_SOURCE_DRIFT')
    return dict(manifest_sha256=MANIFEST, policy_sha256=POLICY, identity_sha256=IDENTITY_SHA, boot_id=BOOT)


def command(source_sha, mode):
    require(mode == '--observe-approved', 'V03R_ONLY_FROZEN_QUEUE_MODE')
    script = ("import hashlib,sys,runpy;from pathlib import Path;p=Path("+repr(str(ROOT/'source.zip'))+");"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={source_sha!r};sys.path.insert(0,str(p));"
        f"sys.argv={['v03r', mode]+(['--namespace-amendment-approved'] if NAMESPACE_AMENDMENT else [])!r};"
        "runpy.run_module('tools.run_okx_venue_v03r_20261113',run_name='__main__')")
    return ['/home/bobby/pool_alpha/.venv/bin/python', '-I', '-B', '-c', script]


def frozen_sources(tests):
    """Explicit namespace roots: closure's legacy allowlist excludes primus.

    Do not change the shared closure implementation pinned by the N02 worker.
    Missing public namespaces must fail preparation, never use an ambient wheel.
    """
    sources = closure(REPO, ['tools/run_okx_venue_v03r_20261113.py', 'tools/okx_venue_v03r_worker.py',
        'tests/__init__.py', 'primus/__init__.py', 'primus/historical_market_data/__init__.py',
        *[t.replace('.', '/')+'.py' for t in tests]])
    require({'data_loader.py', 'primus/__init__.py', 'primus/historical_market_data/__init__.py'} <= sources.keys(),
            'V03R_FROZEN_PUBLIC_NAMESPACE_REQUIRED')
    return sources


def install():
    require(os.environ.get(APPROVAL) == 'approved' and not ROOT.exists(), 'V03R_ONE_OWNER_APPROVED_REGISTRATION')
    require(time.time() < LATEST_ADMISSION-180, 'V03R_QUEUE_ADMISSION_DEADLINE')
    facts = preflight()
    amendment = namespace_amendment_inputs() if NAMESPACE_AMENDMENT else None
    tests = list(TESTS)
    sources = frozen_sources(tests)
    raw, pins = pack(sources)
    digest = hashlib.sha256(raw).hexdigest()
    os.umask(0o027)
    ROOT.mkdir(parents=True, exist_ok=False)
    exclusive_file(ROOT/'source.zip', raw)
    exclusive_file(ROOT/'queue.json', json.dumps(dict(status='OWNER_APPROVED_ONE_V03R_QUEUE_NOT_CAPTURE',
        source_zip_sha256=digest, source_sha256=pins, tests=tests, facts=facts,
        owner_reply='explicit separate namespace amendment grant' if NAMESPACE_AMENDMENT else 'Duyệt nhé',
        proposal_commit='bb9a2fc', namespace_amendment=amendment,
        proposal_file='OKX_V03R_NAMESPACE_AMENDMENT_20261113.md' if NAMESPACE_AMENDMENT else
            'OKX_VENUE_SOURCE_RECOVERY_20261113.md', no_head_dependency=True,
        at_epoch=time.time(), latest_admission_epoch=LATEST_ADMISSION,
        head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        prior_result_sha256=OLD_RESULT_SHA, consumer_released=False), sort_keys=True).encode())
    argv = ['sudo', '-n', 'systemd-run', '--unit', UNIT, '--uid', 'bobby', '--gid', 'bobby',
        '--working-directory', str(REPO), '--property', 'Slice=primus-build.slice',
        '--property', 'CPUQuota=25%', '--property', 'MemoryMax=512M', '--property', 'MemorySwapMax=0',
        '--property', 'TasksMax=128', '--property', 'Restart=no',
        '--property', 'RuntimeMaxSec='+str(int(LATEST_ADMISSION-time.time())+3000),
        '--setenv', APPROVAL+'=approved', '--setenv', 'PYTHONDONTWRITEBYTECODE=1',
        '--setenv', 'OPENBLAS_NUM_THREADS=1', '--setenv', 'OMP_NUM_THREADS=1', *command(digest, '--observe-approved')]
    done = subprocess.run(argv, text=True, capture_output=True, timeout=30)
    atomic_json(ROOT/'queue-launch.json', dict(returncode=done.returncode, stdout=done.stdout, stderr=done.stderr))
    done.check_returncode()
    print('V03R_QUEUE_INSTALLED_NO_GET_NO_WORKER', flush=True)


def fixture_script(tests):
    return ("import sys,signal,unittest,resource,json,importlib;from pathlib import Path;signal.alarm(110);"
        "resource.setrlimit(resource.RLIMIT_CPU,(40,45));sys.path.insert(0,'SOURCE');"
        "origins={n:importlib.import_module(n).__file__ for n in "
        "('primus','primus.historical_market_data','data_loader')};"
        "assert all(p.startswith('SOURCE/') for p in origins.values()),'V03R_FIXTURE_AMBIENT_READER_FORBIDDEN';"
        "r=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames("+repr(tests)+"));"
        "u=resource.getrusage(resource.RUSAGE_SELF);"
        "print('V03R_FIXTURE_METER '+json.dumps(dict(cpu=u.ru_utime+u.ru_stime,"
        "rchar=int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0]))));"
        "sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)")


def matching_tests(q):
    require(sha(ROOT/'source.zip') == q['source_zip_sha256'], 'V03R_FROZEN_TEST_SOURCE_DRIFT')
    script = fixture_script(q['tests'])
    host = ['/home/bobby/pool_alpha/.venv/bin/python', '-I', '-B', '-c', script.replace('SOURCE', str(ROOT/'source.zip'))]
    image = ['sudo', '-n', 'docker', 'run', '--rm', '--pull', 'never', '--network', 'none', '--read-only',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cgroup-parent', 'primus-build.slice',
        '--cpus', '2', '--memory', '2g', '--memory-swap', '2g', '--pids-limit', '128', '--user', '1000:1000',
        '--tmpfs', '/tmp:rw,nosuid,size=64m', '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1',
        '--mount', f'type=bind,src={ROOT}/source.zip,dst=/source.zip,readonly',
        '--entrypoint', 'python', IMAGE, '-I', '-B', '-c', script.replace('SOURCE', '/source.zip')]
    meters = []
    for name, argv in (('host', host), ('image', image)):
        done = subprocess.run(['/usr/local/bin/primus-build', '--', *argv], text=True, capture_output=True, timeout=140)
        if done.returncode == 75:
            # Admission is safe to wait; NEVER re-run an already started test.
            while done.returncode == 75:
                require(time.time() < LATEST_ADMISSION-240, 'V03R_TEST_SLOT_DEADLINE')
                time.sleep(30)
                done = subprocess.run(['/usr/local/bin/primus-build', '--', *argv], text=True, capture_output=True, timeout=140)
        atomic_json(ROOT/('test-'+name+'.json'), dict(returncode=done.returncode, stdout=done.stdout, stderr=done.stderr))
        done.check_returncode()
        rows = [json.loads(line.split('V03R_FIXTURE_METER ', 1)[1]) for line in done.stdout.splitlines()
                if line.startswith('V03R_FIXTURE_METER ')]
        require(len(rows) == 1, 'V03R_FIXTURE_ACTUAL_METER_REQUIRED')
        meters.append(rows[0])
    return meters


def docker_argv(digest):
    script = ("import hashlib,sys,runpy;from pathlib import Path;p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={digest!r};sys.path.insert(0,str(p));"
        "runpy.run_module('tools.okx_venue_v03r_worker',run_name='__main__')")
    argv = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', NAME, '--restart', 'no',
        '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '2',
        '--memory', '2g', '--memory-swap', '2g', '--pids-limit', '128', '--user', '1000:1000',
        '--tmpfs', '/tmp:rw,nosuid,size=64m', '--log-opt', 'max-size=1m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1',
        '--mount', f'type=bind,src={ROOT},dst=/output',
        '--mount', f'type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly',
        '--mount', f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
        '--mount', f'type=bind,src={RUNTIME}/logs,dst=/local-check,readonly',
        '--mount', f'type=bind,src={IDENTITY},dst=/identity.json,readonly',
        '--mount', 'type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly']
    for i, path in enumerate([RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES]):
        argv += ['--mount', f'type=bind,src={path},dst=/lease{i}']
    return argv+['--entrypoint', 'python', IMAGE, '-B', '-c', script]


def observe():
    require(os.environ.get(APPROVAL) == 'approved' and os.getuid() == 1000, 'V03R_OBSERVER_OWNER')
    q = json.loads((ROOT/'queue.json').read_bytes())
    require(sha(ROOT/'source.zip') == q['source_zip_sha256'], 'V03R_QUEUE_SOURCE_PIN')
    if NAMESPACE_AMENDMENT:
        require(namespace_amendment_inputs() == q['namespace_amendment'], 'V03R_NAMESPACE_AMENDMENT_BINDING')
    stage = 'WAIT_B2_AND_N02_TERMINAL'
    began_cpu = time.process_time()
    try:
        while True:
            require(time.time() < LATEST_ADMISSION-240 and time.process_time()-began_cpu < 45, 'V03R_FINITE_QUEUE_CAP')
            settled = priority_settled()
            atomic_json(ROOT/'queue-progress.json', dict(status=stage, at_epoch=time.time(), no_get=True,
                consumer_released=False, priority=settled))
            if settled is not None:
                break
            time.sleep(45)
        stage = 'MATCHING_HOST_AND_IMAGE_TESTS_NORMAL_SLOT'
        meters = matching_tests(q)
        stage = 'FRESH_PREFLIGHT_AND_LEASES'
        facts = preflight()
        require(sha(ROOT/'source.zip') == q['source_zip_sha256'] and priority_settled() == settled, 'V03R_SETTLED_PIN_DRIFT')
        selected = crypto_registry_scope(decode_envelope((PROBE/'response-02.json').read_bytes()), inst_type='SWAP')['instruments']
        index = {item.inst_id: item for item in selected}
        instruments = [asdict(index[symbol]) for symbol in CORE5]
        usage = allocation(OLD.resolve())
        old_output = max(OLD_OUTPUT, usage['logical_bytes'], usage['allocated_bytes'])
        if NAMESPACE_AMENDMENT:
            prior_usage = allocation(PRIOR_QUEUE.resolve())
            old_output += max(prior_usage['logical_bytes'], prior_usage['allocated_bytes'])
        # Charge actual measured tests plus finite queue/controller/source work;
        # never reset old CPU/read counters. Include retained Docker log reserve.
        own = resource.getrusage(resource.RUSAGE_SELF)
        child = resource.getrusage(resource.RUSAGE_CHILDREN)
        prep_cpu = PRIOR_PREP_CPU+max(PREP_CPU, own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime+sum(m['cpu'] for m in meters)+60)
        prep_read = PRIOR_PREP_READ+max(PREP_READ, process_io()['rchar']+sum(m['rchar'] for m in meters)+64*MIB)
        require(prep_cpu+241 < CAPS['cpu_seconds']-600, 'V03R_MEASURED_PREP_CPU')
        with ExitStack() as stack:
            for path in [RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES]:
                handle = stack.enter_context(open(path, 'r+'))
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            require(time.time() < LATEST_ADMISSION, 'V03R_LATEST_CAPTURE_ADMISSION')
            now = time.time()
            reg = dict(status='OWNER_APPROVED_ONE_V03R_PRIVATE_CAPTURE', **facts, caps=CAPS,
                activation_epoch=now, deadline_epoch=now+2700, output_device=ROOT.stat().st_dev,
                prep_cpu_debit=prep_cpu, prep_read_debit=prep_read, old_output_debit=old_output+8*MIB,
                instruments=instruments, priority=settled, queue_sha256=sha(ROOT/'queue.json'),
                source_zip_sha256=q['source_zip_sha256'], consumer_released=False)
            exclusive_file(ROOT/'registration.json', json.dumps(reg, sort_keys=True).encode())
        # Worker takes all five leases before any forward work. A concurrent
        # admission winning this small handoff window is a hard stop, no retry.
        launched = subprocess.run(docker_argv(q['source_zip_sha256']), text=True, capture_output=True, timeout=30)
        atomic_json(ROOT/'launch.json', dict(returncode=launched.returncode, stdout=launched.stdout, stderr=launched.stderr))
        launched.check_returncode()
        actual = docker_inspect(launched.stdout.strip())
        h = actual['HostConfig']
        require(actual['Image'] == IMAGE and h['NanoCpus'] == 2000000000 and h['Memory'] == h['MemorySwap'] == 2*GIB
            and h['PidsLimit'] == 128 and h['ReadonlyRootfs'] and h['RestartPolicy']['Name'] == 'no'
            and actual['Config']['User'] == '1000:1000', 'V03R_ACTUAL_CONTAINER_CAPS')
        exclusive_file(ROOT/'container.json', json.dumps(dict(container_id=actual['Id'], name=NAME,
            source_zip_sha256=q['source_zip_sha256'], image=IMAGE), sort_keys=True).encode())
        atomic_json(ROOT/'queue-result.json', dict(status='V03R_ONE_WORKER_LAUNCHED_NOT_ACCEPTED',
            container_id=actual['Id'], at_epoch=time.time(), deadline_epoch=reg['deadline_epoch'], consumer_released=False))
    except BaseException as exc:
        atomic_json(ROOT/'queue-failure.json', dict(status='V03R_QUEUE_STOPPED_RETAIN_ALL_NO_RETRY', stage=stage,
            at_epoch=time.time(), error_type=type(exc).__name__, reason=str(exc)[:240], consumer_released=False))
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--install-approved', action='store_true')
    modes.add_argument('--observe-approved', action='store_true')
    parser.add_argument('--namespace-amendment-approved', action='store_true')
    args = parser.parse_args()
    if args.namespace_amendment_approved:
        configure_namespace_amendment()
    if args.install_approved:
        install()
    else:
        observe()


if __name__ == '__main__':
    main()
