"""N202 finite offline branch, serialized through ordinary build admission."""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import time

from collectors.okx.numeric_archive import sha
from tools.okx_overnight import night_n2 as n, packet_c_control as previous
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot, inspect
from tools.okx_overnight.night_n2_observe import ACTIVATION_SHA
from tools.run_okx_nonbook_t1_20261112 import IMAGE, IDENTITY, LEASES

OUT = n.RUN/'n202-v2'
R2 = n.RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v02-v1'
# Conservative lower bound BEFORE N202 source/fixture preparation, not a new
# clock at launch. C's first fixture timestamp precedes all N202 work.
PREP_STARTED = 1794591164.131486
DEADLINE = min(PREP_STARTED+2700, n.DEADLINE)
NAME = 'primus-hmd-okx-n2-20261114-n202-r1'
TESTS = ['tests.test_okx_'+name for name in ('venue_journal', 'venue_bars', 'venue_inventory',
    'venue_daily_v2', 'venue_source_audit', 'venue_views', 'history_ingest',
    'n2_venue_math', 'n2_venue_audit', 'n2_venue_memory')]


def source():
    return pack(closure(n.REPO, ['tools/okx_overnight/night_n2_venue_control.py',
        'tools/okx_overnight/night_n2_venue_worker.py',
        *[name.replace('.', '/')+'.py' for name in TESTS]]))


def mounts():
    return ((OUT, '/out', False), (OUT/'source.zip', '/source.zip', True),
        (n.RUN/'activation.json', '/activation.json', True), (R2, '/r2', True),
        (n.RUNTIME/'storage', '/storage', True), (n.RUNTIME/'state/monitoring', '/monitor', True),
        (n.RUNTIME/'logs', '/local-check', True), (n.RUNTIME/'state/locks', '/locks', False),
        (IDENTITY, '/identity.json', True), (Path('/etc/primus-hmd-volume/policy.json'), '/policy.json', True),
        *[(p, f'/lease-{i}.lock', False) for i, p in enumerate(LEASES)])


def bootstrap(pin):
    code = ('import hashlib,os,sys,zipfile;from pathlib import Path;'
        "p=Path('/source.zip');"+f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(p);names=z.namelist();assert len(names)==len(set(names));'
        "assert all(not Path(k).is_absolute() and '..' not in Path(k).parts and '\\\\' not in k for k in names);"
        'assert sum(i.file_size for i in z.infolist())<=4194304;'
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        'from tools.okx_overnight.night_n2_venue_worker import main;main()')
    return ['-I', '-B', '-c', code]


def argv(pin):
    command = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', NAME,
        '--restart', 'no', '--read-only', '--network', 'none', '--cgroup-parent', 'primus-build.slice',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '2',
        '--memory', str(2*n.GIB), '--memory-swap', str(2*n.GIB), '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,noexec,size=32m',
        '--log-opt', 'max-size=2m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1',
        '-e', 'TMPDIR=/out/_scratch/fixtures']
    for path, target, readonly in mounts():
        command += ['--mount', f'type=bind,src={path},dst={target}'+(',readonly' if readonly else '')]
    return command+['--entrypoint', 'python', IMAGE, *bootstrap(pin)]


def actual_guard(actual, reg, cid, *, bindings=None):
    state, h = actual['State'], actual['HostConfig']
    n.require(actual['Id'] == cid and actual['Image'] == IMAGE and actual['RestartCount'] == 0
        and h['NanoCpus'] == 2*10**9 and h['Memory'] == h['MemorySwap'] == 2*n.GIB
        and h['PidsLimit'] == 128 and h['ReadonlyRootfs'] is True and h['NetworkMode'] == 'none'
        and h['CgroupParent'] == 'primus-build.slice' and h['CapDrop'] == ['ALL']
        and h['SecurityOpt'] == ['no-new-privileges'] and h['RestartPolicy']['Name'] == 'no'
        and actual['Config']['User'] == '1000:1000'
        and actual['Config']['Cmd'] == bootstrap(reg['source_zip_sha256'])
        and {(m['Source'], m['Destination'], not m['RW']) for m in actual['Mounts'] if m['Type'] == 'bind'}
            == {(str(p), target, ro) for p, target, ro in (mounts() if bindings is None else bindings)},
        'N202_EXACT_ACTUAL_WORKER')
    n.require(not any(state[k] for k in ('OOMKilled', 'Dead', 'Paused', 'Restarting', 'Error')),
              'N202_UNCLEAN_STOP_HARD_STOP')
    return state


def run():
    normal_slot()
    relative = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
    unit = Path(relative).name
    subprocess.run(['sudo', '-n', 'systemctl', 'set-property', '--runtime', unit,
        'CPUQuota=25%', 'MemoryMax=256M', 'MemorySwapMax=0', 'TasksMax=64'], check=True, timeout=15)
    own = Path('/sys/fs/cgroup')/relative.lstrip('/')
    n.require(all((own/key).read_text().strip() == value for key, value in
        {'cpu.max': '25000 100000', 'memory.max': str(256*n.MIB),
         'memory.swap.max': '0', 'pids.max': '64'}.items()), 'N202_CONTROLLER_EXACT_RUNTIME_CAPS')
    resource.setrlimit(resource.RLIMIT_CPU, (25, 30))
    previous.preflight(reserve=True)
    n.require(time.time() < DEADLINE-180, 'N202_RETAINED_STAGE_CLOCK_NOT_ENOUGH_TIME')
    n.require(int(Path('/sys/fs/cgroup/primus.slice/primus-build.slice/memory.current').read_text())
              +2*n.GIB+256*n.MIB <= 8*n.GIB, 'N202_SHARED_MEMORY_TRUE_HEADROOM')
    reg = json.loads((OUT/'registration.json').read_bytes())
    n.require(source()[1] == reg['source_sha256'], 'N202_CURRENT_SOURCE_EQUALS_FROZEN')
    n.require(not (OUT/'launch.json').exists(), 'N202_ONE_WORKER_START')
    command = argv(reg['source_zip_sha256']); exclusive_json(OUT/'command.json', dict(argv=command))
    cid = subprocess.check_output(command, text=True, timeout=45).strip()
    exclusive_json(OUT/'launch.json', dict(container_id=cid, launched_epoch=time.time(), normal_slot_held=True))
    while True:
        actual = inspect(cid); state = actual_guard(actual, reg, cid); normal_slot()
        if not state['Running']: break
        n.require(time.time() < DEADLINE, 'N202_WORKER_MUST_STOP_WITHIN_REGISTERED_CLOCK')
        time.sleep(10)
    exclusive_json(OUT/'actual-terminal.json', actual)
    logs = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=20)
    n.require(len(logs) <= 8*n.MIB, 'N202_LOG_CAP'); exclusive_bytes(OUT/'container.log', logs)
    n.require(state['Status'] == 'exited' and state['ExitCode'] == 0, 'N202_ACTUAL_CLEAN_EXIT_REQUIRED')
    result = json.loads((OUT/'result.json').read_bytes())
    n.require(result['status'] == 'ACCEPTED_SUBSET_WITH_DECLARED_EXCLUSIONS'
        and result['registration_sha256'] == sha(OUT/'registration.json')
        and result['benchmark_status'] == 'N202_PRIVATE_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLIC_ENDPOINT',
        'N202_FULL_ACTUAL_AUDIT_AND_BENCHMARK_REQUIRED')
    exclusive_json(OUT/'completion.json', dict(status=result['status'], result_sha256=sha(OUT/'result.json'),
        container_id=cid, actual_exit_code=0, no_oom=True, consumer_released=False))


def install():
    n.require(os.environ.get(n.APPROVAL_ENV) == n.OWNER_REPLY and os.getuid() == 1000,
              'N202_APPROVED_BOBBY_ONLY')
    activation = json.loads((n.RUN/'activation.json').read_bytes())
    n.validate_activation(activation, now=time.time())
    n.require(sha(n.RUN/'activation.json') == ACTIVATION_SHA and not OUT.exists()
              and time.time() < DEADLINE-180, 'N202_NEW_NAMESPACE_RETAINED_CLOCK')
    previous.preflight(reserve=True)
    prior = n.RUN/'n202-v1'
    old_reg = json.loads((prior/'registration.json').read_bytes())
    old_launch = json.loads((prior/'launch.json').read_bytes())
    actual = inspect(old_launch['container_id'])
    old_bindings = tuple((prior/p.relative_to(OUT) if p.is_relative_to(OUT) else p, target, ro)
                         for p, target, ro in mounts())
    actual_guard(actual, old_reg, old_launch['container_id'], bindings=old_bindings)
    failed = json.loads((prior/'failure.json').read_bytes())
    n.require(not actual['State']['Running'] and actual['State']['Status'] == 'exited'
        and actual['State']['ExitCode'] == 1 and sha(prior/'source.zip') ==
            '60053e5d98f98db751f03fcdc4b37a236959c3bf3b7223005bc45ea8043b1db6'
        and failed['error_type'] == 'FileNotFoundError'
        and failed['reason'] == "[Errno 2] No such file or directory: '/sys/fs/cgroup/memory.peak'"
        and failed['process_measurement']['process_tree_cpu_seconds'] < 4
        and failed['process_measurement']['process_io']['rchar'] < 16*n.MIB
        and not (prior/'private-index.sqlite').exists() and not (prior/'long').exists()
        and not (prior/'tests-result.json').exists(), 'N202_ONLY_SETTLED_METER_NAMESPACE_RETRY')
    from tools.okx_overnight.a1_meter import allocation
    retained = allocation(prior)
    n.retry_allowed('N202', starts=1, terminal=True, costs_settled=True,
        reason='HARNESS_NAMESPACE', now=time.time(), clock=dict(deadline_epoch=DEADLINE))
    raw, pins = source()
    for name, pin in pins.items():
        n.require(hashlib.sha256(subprocess.check_output(['git', 'show', 'HEAD:'+name])).hexdigest() == pin,
                  'N202_SOURCE_CLEAN_COMMITTED:'+name)
    OUT.mkdir(mode=0o750); (OUT/'_scratch').mkdir(mode=0o750); (OUT/'_scratch/fixtures').mkdir(mode=0o750)
    exclusive_bytes(OUT/'source.zip', raw)
    exclusive_json(OUT/'predecessor.json', dict(prior_container_id=actual['Id'], prior_exit_code=1,
        prior_registration_sha256=sha(prior/'registration.json'), prior_failure_sha256=sha(prior/'failure.json'),
        old_clock_retained=True, prior_worker_starts=1, new_worker_start_ordinal=2,
        prior_process_measurement=failed['process_measurement'], retained_allocation=retained,
        old_cpu_debit=old_reg['cpu_debit'], old_read_debit=old_reg['read_debit'],
        corrective_reason='OPTIONAL_CGROUP_MEMORY_PEAK_NAMESPACE_UNAVAILABLE'))
    exclusive_json(OUT/'registration.json', dict(stage='N202', caps=n.CAPS['N202'], tests=TESTS,
        activation_sha256=ACTIVATION_SHA, source_zip_sha256=hashlib.sha256(raw).hexdigest(), source_sha256=pins,
        budget_started_epoch=PREP_STARTED, deadline_epoch=DEADLINE,
        cpu_debit=74, read_debit=176*n.MIB, output_device=OUT.stat().st_dev,
        retained_output_debit=retained['output_bytes'], retained_temp_debit=retained['temp_bytes'],
        host_netns=os.readlink('/proc/self/ns/net'), worker_starts=1,
        clock_basis='CONSERVATIVE_LOWER_BOUND_PRECEDES_N202_PREPARATION',
        consumer_released=False, network_requests=0, raw_deleted=0))
    code = ('import hashlib,sys;from pathlib import Path;'+f'p=Path({str(OUT/"source.zip")!r});'
        f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={sha(OUT/"source.zip")!r};'
        'sys.path.insert(0,str(p));from tools.okx_overnight.night_n2_venue_control import run;run()')
    command = ['sudo', '-n', 'systemd-run', '--unit=primus-hmd-okx-n2-n202-r1-20261114.service',
        '--uid=bobby', '--gid=bobby', '--slice=primus-build.slice', '--property=CPUQuota=25%',
        '--property=MemoryMax=256M', '--property=MemorySwapMax=0', '--property=TasksMax=64',
        '--property=Restart=no', '--property=RuntimeMaxSec='+str(int(DEADLINE-time.time()+30)),
        '--property=WorkingDirectory='+str(n.REPO), '/usr/local/bin/primus-build', '--',
        '/usr/bin/python3', '-I', '-B', '-c', code]
    exclusive_json(OUT/'controller-command.json', dict(argv=command))
    subprocess.run(command, check=True, timeout=30)
    print(json.dumps(dict(status='N202_FINITE_NORMAL_ADMISSION_REQUESTED', deadline_epoch=DEADLINE,
        source_zip_sha256=sha(OUT/'source.zip'), members=len(pins), consumer_released=False)))


if __name__ == '__main__': install()
