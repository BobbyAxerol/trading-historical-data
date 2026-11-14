"""Finite V06 private IO admission; no heavy slot bypass or publication.

--check performs bounded read-only metadata validation. --run-approved freezes
committed code/inputs, starts exactly one capped existing-image capture and
admits public GET only after actual host+kernel profile evidence agrees.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import unittest
import io

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import require
from tools import okx_v06_contract as c
from tools.okx_overnight.n02_bundle import closure, pack

TESTS = ['tests.test_okx_venue_full_history_plan', 'tests.test_okx_venue_full_capture',
    'tests.test_okx_v06_worker', 'tests.test_okx_v06_contract']
TINY_TESTS = ['tests.test_okx_venue_full_history_plan',
    'tests.test_okx_venue_full_capture.FullCaptureTests',
    'tests.test_okx_v06_worker', 'tests.test_okx_v06_contract']


def inspect(name):
    return json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', name],
        text=True, timeout=20))[0]


def host():
    require(os.getuid() == 1000 and Path.cwd().resolve() == c.REPO,
        'V06_BOBBY_EXACT_CHECKOUT')
    require(subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip()
        == 'feat/option-ingestion', 'V06_BRANCH')
    require(time.time() < c.DEADLINE-120 and sha(c.POLICY) == c.POLICY_SHA
        and sha(c.IDENTITY) == c.IDENTITY_SHA
        and sha(c.RUNTIME/'storage/_primus_metadata/release_manifest.json') == c.MANIFEST,
        'V06_AUTHORITY_POLICY_IDENTITY_DEADLINE')
    health = monitor_health(c.RUNTIME/'state/monitoring/discord_monitor.json', time.time())
    require(health['healthy'], 'V06_FRESH_HEALTH_REQUIRED')
    facts = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=20))
    require(facts['status'] == 'ACTIVE_BINDINGS_VERIFIED', 'V06_EXACT_ACTIVE_VOLUME')
    for path, floor in ((c.RUNTIME/'storage', 377), (c.RUNTIME/'logs', 105)):
        stat = os.statvfs(path)
        require(stat.f_bavail*stat.f_frsize >= floor*c.GIB and stat.f_favail >= 100000,
            'V06_DISK_INODE_RESERVE')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
        >= 4*c.GIB, 'V06_HOST_MEMORY_FLOOR')
    parent = dict(line.split('=', 1) for line in subprocess.check_output([
        'sudo', '-n', 'systemctl', 'show', 'primus-build.slice',
        '-p', 'CPUQuotaPerSecUSec', '-p', 'MemoryMax'], text=True, timeout=20).splitlines())
    require(parent['CPUQuotaPerSecUSec'] == '3s' and int(parent['MemoryMax']) == 8*c.GIB,
        'V06_SHARED_PARENT_NOT_MULTIPLIED')
    return dict(monitor=health, volume=facts, aggregate_parent=parent,
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip())


def sources(extra=()):
    roots = ['tools/run_okx_venue_v06_20261114.py', 'tools/okx_v06_worker.py',
        'tools/okx_v06_contract.py', 'tests/__init__.py',
        *[name.replace('.', '/')+'.py' for name in TESTS], *extra]
    members = closure(c.REPO, roots)
    for name, body in members.items():
        committed = subprocess.check_output(['git', 'show', 'HEAD:'+name], cwd=c.REPO, timeout=15)
        require(committed == body, 'V06_SOURCE_NOT_COMMITTED:'+name)
    return pack(members)


def bootstrap(pin):
    require(len(pin) == 64 and all(v in '0123456789abcdef' for v in pin), 'V06_SOURCE_SHA')
    code = ("import hashlib,zipfile,sys,os;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_v06_worker import run;run()")
    return ['-I', '-B', '-c', code]


def mounts(control=None):
    control = c.RUN if control is None else control
    return [(control/'source.zip', '/source.zip', False),
        (c.RUN, '/output', True),
        (c.RUNTIME/'storage/_primus_metadata', '/canonical', False),
        (c.POLICY, '/policy.json', False), (c.IDENTITY, '/identity.json', False),
        (c.RUNTIME/'state/monitoring', '/monitor', False),
        (c.RUNTIME/'logs', '/local-check', False)]


def command(pin, *, control=None, name=None, attempt=1, settled_recovery=False):
    require(type(settled_recovery) is bool and
        (attempt in (1, 2) and not settled_recovery or attempt == 3 and settled_recovery),
        'V06_EXPLICIT_APPROVED_START_ONLY')
    argv = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', name or c.NAME,
        '--restart', 'no', '--read-only', '--network', 'bridge',
        '--cgroup-parent', 'primus-build.slice', '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges', '--cpus', '0.5', '--memory', '1g',
        '--memory-swap', '1g', '--pids-limit', '128', '--user', '1000:1000',
        '--tmpfs', '/tmp:rw,nosuid,size=128m', '--log-opt', 'max-size=1m',
        '--log-opt', 'max-file=1', '-e', 'PYTHONDONTWRITEBYTECODE=1',
        '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1']
    if attempt in (2, 3):
        argv += ['-e', 'PRIMUS_HMD_V06_ATTEMPT='+str(attempt)]
    if settled_recovery:
        argv += ['-e', 'PRIMUS_HMD_V06_SETTLED_RECOVERY=approved']
    for source, target, writable in mounts(control):
        argv += ['--mount', f'type=bind,src={source.resolve()},dst={target}'
            + ('' if writable else ',readonly')]
    return argv+['--entrypoint', 'python', c.IMAGE, *bootstrap(pin)]


def verify_profile(actual, pin, *, control=None, attempt=1, settled_recovery=False):
    require(attempt in (1, 2) and not settled_recovery or attempt == 3 and settled_recovery is True,
        'V06_PROFILE_EXPLICIT_APPROVED_START_ONLY')
    h, state, config = actual['HostConfig'], actual['State'], actual['Config']
    require(actual['Image'] == c.IMAGE and config['User'] == '1000:1000'
        and config['Entrypoint'] == ['python'] and config['Cmd'] == bootstrap(pin)
        and h['NanoCpus'] == 500000000 and h['Memory'] == h['MemorySwap'] == c.GIB
        and h['PidsLimit'] == 128 and h['CgroupParent'] == 'primus-build.slice'
        and h['ReadonlyRootfs'] and h['NetworkMode'] == 'bridge'
        and h['RestartPolicy']['Name'] == 'no' and h['CapDrop'] == ['ALL']
        and 'no-new-privileges' in h['SecurityOpt'] and actual['RestartCount'] == 0
        and not state['OOMKilled'] and not state['Error'], 'V06_ACTUAL_DOCKER_PROFILE')
    attempt_env = [v for v in config['Env'] if v.startswith('PRIMUS_HMD_V06_ATTEMPT=')]
    require(attempt_env == (['PRIMUS_HMD_V06_ATTEMPT='+str(attempt)] if attempt in (2, 3) else [])
        and [v for v in config['Env'] if v.startswith('PRIMUS_HMD_V06_SETTLED_RECOVERY=')]
            == (['PRIMUS_HMD_V06_SETTLED_RECOVERY=approved'] if settled_recovery else []),
        'V06_EXACT_CAPTURE_ATTEMPT')
    expected = {target: (str(source.resolve()), writable) for source, target, writable in mounts(control)}
    observed = {v['Destination']: (v['Source'], v['RW']) for v in actual['Mounts'] if v['Type'] == 'bind'}
    require(expected == observed, 'V06_ACTUAL_EXACT_BIND_MOUNTS')
    return dict(profile_pass=True, image=actual['Image'], container_id=actual['Id'],
        source_zip_sha256=pin, cpu_limit=0.5, memory_bytes=c.GIB, no_swap=True,
        parent='primus-build.slice', restart_count=actual['RestartCount'], mounts=observed)


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check', action='store_true')
    group.add_argument('--run-approved', action='store_true')
    args = parser.parse_args()
    facts = host()
    end_ms = int(time.time()*1000)//60000*60000
    auth, plan = c.inputs(end_ms=end_ms, boot_id=facts['boot_id'])
    if args.check:
        print(json.dumps(dict(status='V06_READ_ONLY_PREFLIGHT_NOT_STARTED', caps=c.CAPS,
            instruments=plan['instruments'], minute_tasks=len(plan['minute']['tasks']),
            metric_tasks=len(plan['metrics']['tasks']), deadline_epoch=c.DEADLINE,
            accepted_minutes_not_refetched=273600, publication=False), sort_keys=True))
        return
    require(os.environ.get(c.APPROVAL) == 'approved' and not c.RUN.exists(),
        'V06_EXPLICIT_APPROVAL_ONE_NEW_GENERATION')
    original = subprocess.check_output(['git', 'show', c.PROPOSAL_COMMIT+':'+c.PROPOSAL], timeout=20)
    require(hashlib.sha256(original).hexdigest() == c.PROPOSAL_SHA, 'V06_ORIGINAL_APPROVED_PACKET')
    body, pins = sources()
    pin = hashlib.sha256(body).hexdigest()
    # Only tiny stdlib fixtures here. The heavier legacy/codec suites continue
    # to require ordinary primus-build admission; they are not run or claimed.
    output = io.StringIO()
    before = time.process_time()
    tested = unittest.TextTestRunner(stream=output, verbosity=1).run(
        unittest.defaultTestLoader.loadTestsFromNames(TINY_TESTS))
    test_cpu = time.process_time()-before
    require(tested.wasSuccessful() and not tested.skipped and test_cpu < 10,
        'V06_FOCUSED_STDLIB_FIXTURES_MUST_PASS')
    require(sources()[1] == pins, 'V06_SOURCE_UNCHANGED_DURING_FIXTURES')
    tests = dict(status='FOCUSED_STDLIB_PASS_NOT_FULL_CODEC_SUITE',
        tests_run=tested.testsRun, skipped=len(tested.skipped), cpu_seconds=test_cpu,
        selection=TINY_TESTS, output=output.getvalue(), source_sha256=pins)
    os.umask(0o027)
    c.RUN.mkdir(parents=True, mode=0o750, exist_ok=False)
    def save(name, value):
        exclusive_file(c.RUN/name, json.dumps(value, sort_keys=True).encode())
    exclusive_file(c.RUN/'source.zip', body)
    save('authority.json', auth)
    save('plan.json', plan)
    save('registration.json', dict(caps=c.CAPS, started_epoch=c.STARTED,
        deadline_epoch=c.DEADLINE, boot_id=facts['boot_id'], manifest_sha256=c.MANIFEST,
        policy_sha256=c.POLICY_SHA, identity_sha256=c.IDENTITY_SHA,
        output_device=c.RUN.stat().st_dev, source_zip_sha256=pin, pins=pins,
        source_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        plan_sha256=sha(c.RUN/'plan.json'), authority_sha256=c.digest(auth),
        prep_cpu_debit=600, prep_read_debit=256*c.MIB,
        prep_output_reserve=16*c.MIB, prior_attempt_cpu_debit=0, prior_attempt_read_debit=0,
        prior_attempt_output_debit=0, capture_start_number=1, max_capture_starts=2,
        tests=tests,
        host_admission=facts, private_io_parallel_exception=True,
        permanent_updater=False, consumer_released=False))
    argv = command(pin)
    save('capture-start-1.json', dict(command=argv, at_epoch=time.time(),
        counts_toward_max_starts=2, no_automatic_retry=True))
    cid = subprocess.check_output(argv, text=True, timeout=30).strip()
    save('container.json', dict(container_id=cid))
    began = time.monotonic()
    while time.monotonic()-began < 50:
        actual = inspect(cid)
        profile = verify_profile(actual, pin)
        if (c.RUN/'kernel.json').exists() and (c.RUN/'startup-diagnostic.json').exists():
            kernel = json.loads((c.RUN/'kernel.json').read_bytes())
            diagnostic = json.loads((c.RUN/'startup-diagnostic.json').read_bytes())
            require(diagnostic['status'] == 'ONE_PAGE_STARTUP_DIAGNOSTIC_PASS'
                and diagnostic['exact_parquet_readback'] is True
                and kernel['status'] == 'ACTUAL_KERNEL_PROFILE_PASS',
                'V06_ACTUAL_STARTUP_DIAGNOSTIC_PASS')
            save('host-profile.json', dict(profile, kernel=kernel, startup_diagnostic=diagnostic))
            save('host-admitted.json', dict(profile_pass=True, container_id=cid,
                registration_sha256=sha(c.RUN/'registration.json'), source_zip_sha256=pin))
            print(json.dumps(dict(status='V06_CAPTURE_ADMITTED_PRIVATE_BACKGROUND',
                container_id=cid, output=str(c.RUN), deadline_epoch=c.DEADLINE,
                accepted_minutes_not_refetched=273600, consumer_released=False)), flush=True)
            return
        require(actual['State']['Running'], 'V06_STARTUP_STOPPED_RETAIN_ALL_EVIDENCE')
        time.sleep(1)
    raise TimeoutError('V06_HOST_ADMISSION_TIMEOUT_NO_GET_ALLOWED')


if __name__ == '__main__':
    main()
