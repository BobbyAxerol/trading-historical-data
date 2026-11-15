"""One finite, normal-slot V06 source audit; never a publisher or capture retry."""
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import stat
import subprocess
import sys
import time

from collectors.okx.catalog import strict_json
from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import _identity
from collectors.okx.venue_readonly_inventory import SIDECARS
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.n02_bundle import closure, pack

GIB, MIB = 1024**3, 1024**2
REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
INPUT = RUNTIME/'state/okx_historical/phase_venue_compat/20261114-v06-v1'
OLD_RUN = RUNTIME/'state/okx_historical/phase_venue_acceptance/20261114-source-v1'
OLD_NAME = 'primus-hmd-okx-v06-source-audit-20261114'
OLD_REG_PIN = 'b842481809441eef3967c9af21123657c3c1ea8cf2fe444955a3961ca2404fe6'
OLD_ZIP_PIN = '09bde7bdd2e7a2519ec2baa317ab2745fbfba49e99c25de4aec868e9a12e84ee'
RUN = OLD_RUN.with_name('20261114-source-r1')
NAME = OLD_NAME+'-r1'
UNIT = NAME+'.service'
PREP_STARTED = 1794680327  # 14Nov18:18:47UTC, includes source/fixture preparation
DEADLINE = int(dt.datetime(2026, 11, 15, 12, tzinfo=dt.timezone.utc).timestamp())
CAPS = dict(cpu_seconds=12000, read_bytes=128*GIB, temp_bytes=128*MIB,
    output_bytes=256*MIB, worker_wall_seconds=21600, max_starts=1, retries=0)
PREP_CPU, CONTROLLER_CPU = 360, 180
PRIOR = dict(cpu_seconds=540, read_bytes=768*MIB, output_bytes=16*MIB, temp_bytes=0)
CPU_DEBIT = PRIOR['cpu_seconds']+PREP_CPU+CONTROLLER_CPU
READ_DEBIT, OUTPUT_RESERVE = PRIOR['read_bytes']+768*MIB, PRIOR['output_bytes']+16*MIB
CONTROLLER_READ = 512*MIB
WRITER = '796b13d9c13c54e97d0b7d34295f42d41ed9a18e2dec9533561363ff474a4bff'
MANIFEST = 'dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
INPUT_PINS = {
    'attempt-3/result.json': 'ad827fb55b8a07577de746d165495dd0bee4977b1f71c7c504692a6d44dab513',
    'attempt-3/registration.json': '4d26ea1da35f57e378fc1a98ed9a554ace002658973b98ce7cd9b246a7098650',
    'plan.json': '53e67223fd5cd6b4747a247f9d5943b3b42449d6073c06151d03f6c2e98787b9',
}
SOURCE_PACKET = REPO/'configs/okx_v06_source_audit_r1_20261114.json'
PACKET = 'V06-SOURCE-AUDIT-R1-20261114'
ENTRY_MODULE = 'tools.okx_overnight.v06_audit_runtime'
APPROVAL_ENV = 'PRIMUS_HMD_V06_AUDIT_20261114_APPROVED'
TESTS = ['tests.test_okx_'+name for name in ('venue_capture_acceptance',
    'venue_grid_coverage', 'venue_readonly_inventory', 'venue_current_acceptance',
    'venue_window_acceptance', 'venue_page_acceptance', 'venue_page_acceptance_codec',
    'venue_acceptance_preparation', 'venue_full_history_plan', 'v06_source_runtime')]


def _context(context):
    """Explicit frozen execution policy; never mutate old module globals/pins."""
    return sys.modules[__name__] if context is None else context


def source(*, context=None):
    p = _context(context)
    return pack(closure(REPO, [p.ENTRY_MODULE.replace('.', '/')+'.py',
        *[name.replace('.', '/')+'.py' for name in p.TESTS]]))


def control_json(raw):
    """Finite control floats, exact integer signatures; never market decoding.

    Reuse duplicate/nonfinite validation. Native price/quantity decoding keeps
    strict_json's Decimal; control epochs must survive JSON without becoming
    strings or Decimal-minus-float arithmetic. Overflowing float tokens stop.
    """
    strict_json(raw)
    def finite_float(token):
        value = float(token)
        require(math.isfinite(value), 'V06_AUDIT_FINITE_CONTROL_NUMBER')
        return value
    return json.loads(raw, parse_float=finite_float)


def validate_prior_queue(registration, source_zip, unit, ids, started, sizes):
    """A stopped zero-start queue, NOT a consumed-worker retry or acceptance."""
    require(hashlib.sha256(registration).hexdigest() == OLD_REG_PIN
        and hashlib.sha256(source_zip).hexdigest() == OLD_ZIP_PIN,
        'V06_AUDIT_AUTHENTIC_PRIOR_QUEUE')
    old = control_json(registration)
    require(old['caps'] == CAPS and old['manifest_sha256'] == MANIFEST
        and old['source_zip_sha256'] == OLD_ZIP_PIN
        and old['prep_started_epoch'] == PREP_STARTED and old['hard_deadline_epoch'] == DEADLINE
        and old['prep_cpu_debit']+old['controller_cpu_reserve'] == PRIOR['cpu_seconds']
        and old['read_debit'] == PRIOR['read_bytes'] and old['output_reserve'] == PRIOR['output_bytes'],
        'V06_AUDIT_PRIOR_CLOCK_AND_FULL_COSTS_RETAINED')
    require(unit.get('Id') == OLD_NAME+'.service' and unit.get('ActiveState') == 'inactive'
        and unit.get('MainPID') == '0' and unit.get('Result') == 'success'
        and unit.get('ExecMainStatus') == '0' and ids == [] and started is False
        and sizes['temp_bytes'] == 0 and sizes['output_bytes'] <= PRIOR['output_bytes'],
        'V06_AUDIT_PRIOR_ACTUALLY_STOPPED_ZERO_START_BOUNDED')
    return dict(registration_sha256=OLD_REG_PIN, source_zip_sha256=OLD_ZIP_PIN,
        unit=OLD_NAME+'.service', actual_unit=unit, allocated=sizes,
        worker_starts_consumed=0, charged_resources=PRIOR, old_costs_reset=False)


def prior_queue():
    from tools.okx_overnight.a1_meter import allocation
    def read(name, cap):
        path = OLD_RUN/name
        require(not path.is_symlink() and 0 < path.stat().st_size <= cap,
            'V06_AUDIT_BOUNDED_PRIOR_QUEUE_METADATA')
        raw = path.read_bytes()
        require(len(raw) <= cap, 'V06_AUDIT_PRIOR_QUEUE_READ_BOUND')
        return raw
    raw = subprocess.check_output(['sudo','-n','systemctl','show',OLD_NAME+'.service',
        '--property=Id,ActiveState,MainPID,Result,ExecMainStatus'],timeout=20)
    require(len(raw) <= 4096, 'V06_AUDIT_PRIOR_UNIT_BOUND')
    unit = dict(line.split('=',1) for line in raw.decode().splitlines())
    names = subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=^/'+OLD_NAME+'$','--format','{{.ID}}'],timeout=20)
    require(len(names) <= 130, 'V06_AUDIT_PRIOR_NAME_BOUND')
    started = any((OLD_RUN/name).exists() or (OLD_RUN/name).is_symlink()
        for name in ('launch.json','command.json','control/worker-registration.json'))
    return validate_prior_queue(read('control/registration.json',128*1024),
        read('source.zip',MIB),unit,names.decode().splitlines(),started,allocation(OLD_RUN))


def source_packet(*, context=None):
    p = _context(context)
    SOURCE_PACKET, MANIFEST, PRIOR = p.SOURCE_PACKET, p.MANIFEST, p.PRIOR
    require(SOURCE_PACKET.stat().st_size <= 128*1024, 'V06_AUDIT_SOURCE_PACKET_BOUND')
    value = control_json(SOURCE_PACKET.read_bytes())
    require(value['caps'] == CAPS and value['prep_started_epoch'] == PREP_STARTED
        and value['hard_deadline_epoch'] == DEADLINE and value['input_pins'] == INPUT_PINS
        and value['manifest_sha256'] == MANIFEST and value['max_starts'] == 1
        and value['retries'] == 0 and value['prior_queue_registration_sha256'] == p.OLD_REG_PIN
        and value['prior_costs'] == PRIOR, 'V06_AUDIT_EXACT_FINITE_SOURCE_PACKET')
    if context is not None and p is not sys.modules[__name__]:
        p.validate_source_packet(value)
    raw, pins = source(context=p)
    require(value['source_zip_sha256'] == hashlib.sha256(raw).hexdigest()
        and value['source_sha256'] == pins, 'V06_AUDIT_SOURCE_PACKET_MEMBERS')
    for name, pin in pins.items():
        require(hashlib.sha256(subprocess.check_output(['git', 'show', 'HEAD:'+name])).hexdigest()
            == pin, 'V06_AUDIT_COMMITTED_SOURCE:'+name)
    require(subprocess.check_output(['git', 'show', 'HEAD:configs/'+SOURCE_PACKET.name])
        == SOURCE_PACKET.read_bytes(), 'V06_AUDIT_COMMITTED_PACKET')
    return value, raw


def bootstrap(pin, registration_pin, *, context=None):
    p = _context(context)
    require(isinstance(pin, str) and len(pin) == 64
        and all(c in '0123456789abcdef' for c in pin), 'V06_AUDIT_ZIP_PIN')
    require(isinstance(registration_pin, str) and len(registration_pin) == 64
        and all(c in '0123456789abcdef' for c in registration_pin), 'V06_AUDIT_REGISTRATION_PIN')
    code = ('import hashlib,os,sys,zipfile;from pathlib import Path;'
        "p=Path('/source.zip');"+f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));'
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and chr(92) not in n for n in ns);"
        'assert sum(i.file_size for i in z.infolist())<=4194304;'
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        f'from {p.ENTRY_MODULE} import inside;'+f'inside({registration_pin!r})')
    return ['-I', '-B', '-c', code]


def bindings(*, context=None):
    RUN = _context(context).RUN
    from tools.run_okx_nonbook_t1_20261112 import IDENTITY, LEASES
    return [(RUN/'out', '/out', False), (RUN/'control', '/control', True),
        (RUN/'source.zip', '/source.zip', True), (INPUT, '/input', True),
        (RUNTIME/'storage', '/storage', True), (RUNTIME/'state/monitoring', '/monitor', True),
        (RUNTIME/'logs', '/local-check', True), (IDENTITY, '/identity.json', True),
        (Path('/etc/primus-hmd-volume/policy.json'), '/policy.json', True),
        (RUNTIME/'state/locks/maintenance__single_heavy.lock', '/heavy.lock', False),
        *[(path, f'/lease-{i}.lock', False) for i, path in enumerate(LEASES)]]


def argv(pin, registration_pin, *, context=None):
    p = _context(context)
    from tools.run_okx_nonbook_t1_20261112 import IMAGE
    result = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', p.NAME,
        '--restart', 'no', '--read-only', '--network', 'none', '--cgroup-parent', 'primus-build.slice',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '2',
        '--memory', str(2*GIB), '--memory-swap', str(2*GIB), '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,noexec,size=32m',
        '--log-driver','json-file',
        '--log-opt', 'max-size=2m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=1',
        '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'TMPDIR=/out/_scratch/fixtures']
    for path, target, readonly in bindings(context=p):
        result += ['--mount', f'type=bind,src={path},dst={target}'+(',readonly' if readonly else '')]
    return result+['--entrypoint', 'python', IMAGE, *bootstrap(pin, registration_pin, context=p)]


def actual_profile(actual, reg, cid, *, context=None):
    p = _context(context)
    from tools.run_okx_nonbook_t1_20261112 import IMAGE
    h, state = actual['HostConfig'], actual['State']
    require(actual['Id'] == cid and actual['Image'] == IMAGE and actual['RestartCount'] == 0
        and actual['Name'] == '/'+p.NAME
        and h['NanoCpus'] == 2*10**9 and h['Memory'] == h['MemorySwap'] == 2*GIB
        and h['PidsLimit'] == 128 and h['ReadonlyRootfs'] is True
        and h['NetworkMode'] == 'none' and h['CgroupParent'] == 'primus-build.slice'
        and h['CapDrop'] == ['ALL'] and h['SecurityOpt'] == ['no-new-privileges']
        and h['RestartPolicy']['Name'] == 'no' and actual['Config']['User'] == '1000:1000'
        and actual['Config']['Entrypoint'] == ['python']
        and actual['Config']['Cmd'] == bootstrap(reg['source_zip_sha256'], reg['registration_sha256'], context=p)
        and {'PYTHONDONTWRITEBYTECODE=1','OMP_NUM_THREADS=1','OPENBLAS_NUM_THREADS=1',
            'TMPDIR=/out/_scratch/fixtures'} <= set(actual['Config']['Env'])
        and not h.get('Privileged', False) and not h.get('Binds') and not h.get('Devices')
        and not h.get('CapAdd') and not h.get('DeviceRequests') and h.get('PidMode','') == ''
        and h['LogConfig']['Type'] == 'json-file'
        and h['LogConfig']['Config'] == {'max-size':'2m','max-file':'2'}
        and h['Tmpfs'] == {'/tmp':'rw,nosuid,noexec,size=32m'}
        and {(m['Source'], m['Destination'], not m['RW']) for m in actual['Mounts']
            if m['Type'] == 'bind'} == {(str(path), target, ro) for path, target, ro in bindings(context=p)}
        and not any(state[k] for k in ('OOMKilled', 'Dead', 'Paused', 'Restarting', 'Error')),
        'V06_AUDIT_EXACT_ACTUAL_DOCKER_PROFILE')
    return state


def settle(reg, measured, own, sizes, actual, now, *, context=None):
    """Reserve the finite final tail; unknown/over-cap is never settled PASS."""
    PRIOR = _context(context).PRIOR
    require(measured is not None and actual is not None
        and not actual['State']['Running'] and actual['State']['ExitCode'] == 0
        and not actual['State']['OOMKilled'] and actual['RestartCount'] == 0,
        'V06_AUDIT_SETTLEMENT_ACTUAL_CLEAN_TERMINAL')
    charges = dict(cpu_seconds=measured['cpu_seconds_charged']+30,
        read_bytes=measured['read_bytes_charged']+MIB,
        temp_bytes=sizes['temp_bytes']+PRIOR['temp_bytes'],
        output_bytes=sizes['output_bytes']+PRIOR['output_bytes']+4*MIB)
    require(own['process_tree_cpu_seconds'] < CONTROLLER_CPU
        and own['process_io']['rchar'] <= CONTROLLER_READ
        and all(type(n) in (int,float) and math.isfinite(n) and 0 <= n <= CAPS[key]
            for key,n in charges.items())
        and now <= reg['worker_deadline_epoch'] <= DEADLINE,
        'V06_AUDIT_SETTLEMENT_ALL_COSTS_CLOCK')
    return charges


def host_checks(*, all_holders=False, context=None):
    MANIFEST = _context(context).MANIFEST
    from tools.okx_overnight.n02_tests import inspect
    from tools.okx_overnight import dr3_release_handoff as holders
    from tools import run_okx_venue_v06_20261114 as launch
    require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json') == MANIFEST,
        'V06_AUDIT_UNCHANGED_MANIFEST')
    for name, pin in INPUT_PINS.items(): require(sha(INPUT/name) == pin, 'V06_AUDIT_INPUT_PIN')
    old = strict_json((INPUT/'attempt-3/registration.json').read_bytes())
    actual = inspect(WRITER)
    launch.verify_profile(actual, old['source_zip_sha256'], control=INPUT/'attempt-3',
        attempt=3, settled_recovery=True)
    require(actual['State']['Status'] == 'exited' and not actual['State']['Running']
        and actual['State']['ExitCode'] == 0, 'V06_AUDIT_ACTUAL_WRITER_CLEAN_TERMINAL')
    if all_holders:
        settled = holders.manifest_pin_holders([inspect(cid) for cid in holders.PIN_HOLDERS])
        require(not settled['running_container_ids'], 'V06_AUDIT_WAIT_ACTUAL_MANIFEST_HOLDERS')
    mount = strict_json(subprocess.check_output(['sudo', '-n', '/usr/bin/python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], timeout=20))
    require(mount['status'] == 'ACTIVE_BINDINGS_VERIFIED', 'V06_AUDIT_ACTIVE_BINDINGS')
    require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json', time.time())['healthy'],
        'V06_AUDIT_FRESH_MONITOR')
    return host_admission(bulk=INPUT, local=RUNTIME/'logs', headroom=False)


def database_pin(root, signature, *, guard, charge):
    """Chunked same-inode hash via anchored no-follow FDs; never SQL/write."""
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and not root.is_symlink(),
        'V06_AUDIT_PHYSICAL_DB_ROOT')
    before = _identity(root.stat(follow_symlinks=False))
    with ExitStack() as stack:
        directory = os.open(root, os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        stack.callback(os.close, directory)
        fd = os.open('journal.sqlite', os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK, dir_fd=directory)
        stack.callback(os.close, fd)
        def check():
            guard()
            require(_identity(os.fstat(directory)) == before == _identity(root.stat(follow_symlinks=False))
                and list(_identity(os.fstat(fd))) == signature
                == list(_identity(os.stat('journal.sqlite', dir_fd=directory, follow_symlinks=False)))
                and stat.S_ISREG(os.fstat(fd).st_mode) and signature[0] == before[0],
                'V06_AUDIT_DB_SAME_INODE_SIGNATURE')
            for name in SIDECARS:
                try: os.stat(name, dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError: continue
                require(False, 'V06_AUDIT_UNSETTLED_DB_SIDECAR')
        check(); digest = hashlib.sha256(); offset = 0
        require(0 < signature[2] <= 16*GIB, 'V06_AUDIT_BOUNDED_DB_SIZE')
        while offset < signature[2]:
            check(); size = min(MIB, signature[2]-offset)
            charge('read_bytes', size)
            raw = os.pread(fd, size, offset)
            require(len(raw) == size, 'V06_AUDIT_SHORT_DB_HASH_READ')
            digest.update(raw); offset += size
        check()
    return dict(sha256=digest.hexdigest(), identity=signature)


def physical_witness(root, proof):
    """Recheck all witnessed directories and leaf, without rereading payload."""
    root = Path(root); relative = Path(proof['path'])
    require(not relative.is_absolute() and len(relative.parts) == 2
        and all(part not in {'.','..'} and chr(92) not in part for part in relative.parts),
        'V06_AUDIT_EXACT_WITNESS_RELATIVE_PATH')
    with ExitStack() as stack:
        directory = os.open(root, os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        stack.callback(os.close, directory)
        binding, leaf = relative.parts
        folder = os.open(binding, os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW, dir_fd=directory)
        stack.callback(os.close, folder)
        current = os.stat(leaf, dir_fd=folder, follow_symlinks=False)
        require(stat.S_ISREG(current.st_mode) and root.resolve() == root
            and list(_identity(os.fstat(directory))) == proof['root_identity']
            == list(_identity(root.stat(follow_symlinks=False)))
            and list(_identity(os.fstat(folder))) == proof['directory_identity']
            == list(_identity(os.stat(binding, dir_fd=directory, follow_symlinks=False)))
            and list(_identity(current)) == proof['identity'], 'V06_AUDIT_FINAL_SOURCE_FILE_IDENTITY')


def register(*, context=None):
    p = _context(context)
    RUN, NAME, UNIT = p.RUN, p.NAME, p.UNIT
    SOURCE_PACKET, MANIFEST, TESTS = p.SOURCE_PACKET, p.MANIFEST, p.TESTS
    PREP_CPU, CONTROLLER_CPU = p.PREP_CPU, p.CONTROLLER_CPU
    READ_DEBIT, OUTPUT_RESERVE = p.READ_DEBIT, p.OUTPUT_RESERVE
    require(os.getuid() == 1000 and Path.cwd().resolve() == REPO
        and os.environ.get(p.APPROVAL_ENV) == 'approved'
        and time.time() < DEADLINE-CAPS['worker_wall_seconds']-60,
        'V06_AUDIT_OWNER_GOAL_FINITE_ADMISSION')
    require(len(os.sched_getaffinity(0)) == 1
        and resource.getrlimit(resource.RLIMIT_AS) == (512*MIB,512*MIB)
        and resource.getrlimit(resource.RLIMIT_CPU) == (355,360),
        'V06_AUDIT_PREPARATION_LIMITS_BEFORE_IMPORTS_REQUIRED')
    packet, raw = source_packet(context=p)
    prior = p.prior_queue()
    host_checks(context=p)
    if context is not None: p.validate_baseline()
    require(not subprocess.check_output(['sudo','-n','docker','ps','-a','--filter',
        'name=^/'+NAME+'$','--format','{{.ID}}'], timeout=20).strip(),
        'V06_AUDIT_EXACT_CONTAINER_NAME_UNUSED')
    require(not RUN.exists(), 'V06_AUDIT_ONE_NEW_GENERATION_NO_RETRY')
    from tools.run_okx_nonbook_t1_20261112 import IDENTITY, POLICY
    require(sha('/etc/primus-hmd-volume/policy.json') == POLICY, 'V06_AUDIT_EXACT_POLICY')
    signatures = {}
    for kind in ('minute', 'metrics'):
        path = INPUT/'capture'/kind/'journal.sqlite'
        require(not any(path.with_name(path.name+suffix).exists()
            for suffix in ('-wal', '-shm', '-journal')), 'V06_AUDIT_NO_SOURCE_SIDECARS')
        signatures[kind] = list(_identity(path.stat(follow_symlinks=False)))
    os.umask(0o027); RUN.mkdir(parents=True)
    for name in ('out', 'control', 'out/_scratch/fixtures'):
        (RUN/name).mkdir(parents=True, exist_ok=False)
    exclusive_bytes(RUN/'source.zip', raw)
    reg = dict(packet=p.PACKET, caps=CAPS, prior_queue=prior,
        source_zip_sha256=packet['source_zip_sha256'], source_sha256=packet['source_sha256'],
        source_packet_sha256=sha(SOURCE_PACKET), input_pins=INPUT_PINS,
        manifest_sha256=MANIFEST, prep_started_epoch=PREP_STARTED, hard_deadline_epoch=DEADLINE,
        registered_epoch=time.time(), database_signatures=signatures,
        identity_sha256=sha(IDENTITY), policy_sha256=POLICY,
        output_device=RUN.stat().st_dev, boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        host_netns=os.readlink('/proc/self/ns/net'), tests=TESTS,
        prep_cpu_debit=PREP_CPU, controller_cpu_reserve=CONTROLLER_CPU,
        preparation_profile=dict(cpu_affinity=sorted(os.sched_getaffinity(0)),
            address_space_limit_bytes=512*MIB, process_cpu_limit_seconds=360),
        read_debit=READ_DEBIT, output_reserve=OUTPUT_RESERVE, max_starts=1, retries=0,
        old_costs_reset=False, consumer_released=False, provider_gets=0)
    exclusive_json(RUN/'control/registration.json', reg)
    registration_pin = sha(RUN/'control/registration.json')
    code = ('import hashlib,sys;from pathlib import Path;'+f'p=Path({str(RUN/"source.zip")!r});'
        f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={packet["source_zip_sha256"]!r};'
        f"sys.path.insert(0,str(p));from {p.ENTRY_MODULE} import run;"
        +f'run({registration_pin!r})')
    command = ['sudo', '-n', 'systemd-run', '--unit='+UNIT, '--uid=bobby', '--gid=bobby',
        '--slice=primus-build.slice', '--property=CPUQuota=25%', '--property=MemoryMax=512M',
        '--property=MemorySwapMax=0', '--property=TasksMax=64', '--property=Restart=no',
        '--property=RuntimeMaxSec='+str(int(DEADLINE-time.time()+60)),
        '--property=WorkingDirectory='+str(REPO), '/usr/local/bin/primus-build', '--wait', '--',
        '/usr/bin/python3', '-I', '-B', '-c', code]
    exclusive_json(RUN/'controller-command.json', dict(argv=command))
    subprocess.run(command, check=True, timeout=30)
    print(json.dumps(dict(status='V06_AUDIT_ORDINARY_SLOT_WAIT_NOT_WORKER_START',
        deadline_epoch=DEADLINE, consumer_released=False)))


def inspect_bounded(cid):
    """Retry only read-only observation timeouts, never a launch or data task."""
    from tools.okx_overnight.n02_tests import inspect
    for attempt in range(3):
        try: return inspect(cid)
        except subprocess.TimeoutExpired:
            if attempt == 2: raise
            time.sleep(attempt+1)


def controller_profile():
    """primus-build moved us to a scope: bound that OWN scope explicitly."""
    from tools.okx_overnight.a1_meter import own_cgroup
    group = own_cgroup()
    require(group.name.startswith('primus-build-') and group.name.endswith('.scope'),
        'V06_AUDIT_OWN_NORMAL_SCOPE_ONLY')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',group.name,
        'CPUQuota=25%','MemoryHigh=384M','MemoryMax=512M','MemorySwapMax=0','TasksMax=64'],
        check=True, timeout=15)
    expected = {'cpu.max':'25000 100000','memory.max':str(512*MIB),
        'memory.swap.max':'0','pids.max':'64'}
    require(all((group/key).read_text().strip() == value for key,value in expected.items()),
        'V06_AUDIT_ACTUAL_LIGHTWEIGHT_CONTROLLER')
    return dict(cgroup=str(group), enforced=expected)


def run(registration_pin, *, context=None):
    p = _context(context)
    RUN, NAME, MANIFEST = p.RUN, p.NAME, p.MANIFEST
    CONTROLLER_CPU, CONTROLLER_READ = p.CONTROLLER_CPU, p.CONTROLLER_READ
    from tools.okx_overnight.n02_tests import normal_slot, inspect
    from tools.okx_overnight.a1_meter import process_measurement, allocation
    normal_slot(); profile = controller_profile()
    require(sha(RUN/'control/registration.json') == registration_pin,
        'V06_AUDIT_REGISTERED_CONTROLLER_INPUT')
    reg = control_json((RUN/'control/registration.json').read_bytes())
    if context is not None: p.validate_registration(reg)
    require(reg['caps'] == CAPS and reg['input_pins'] == INPUT_PINS
        and time.time() <= DEADLINE-CAPS['worker_wall_seconds']-60,
        'V06_AUDIT_FULL_FIXED_WORKER_WINDOW_REQUIRED')
    resource.setrlimit(resource.RLIMIT_CPU, (CONTROLLER_CPU-5, CONTROLLER_CPU))
    def abort(*args): raise TimeoutError('V06_AUDIT_CONTROLLER_FINITE_STOP')
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGXCPU): signal.signal(sig, abort)
    host_checks(all_holders=True, context=p)
    require(not (RUN/'launch.json').exists(), 'V06_AUDIT_ONE_CONTAINER_START')
    reg.update(worker_started_epoch=time.time(),
        worker_deadline_epoch=min(time.time()+CAPS['worker_wall_seconds'], DEADLINE))
    exclusive_json(RUN/'control/worker-registration.json', reg)
    reg['registration_sha256'] = sha(RUN/'control/worker-registration.json')
    pinned_paths = [INPUT/name for name in INPUT_PINS]
    pinned_paths += [RUN/'control/registration.json', RUN/'control/worker-registration.json',
        Path('/etc/primus-hmd-volume/policy.json')]
    signatures = {str(path):_identity(path.stat(follow_symlinks=False)) for path in pinned_paths}
    old = strict_json((INPUT/'attempt-3/registration.json').read_bytes())
    def heartbeat():
        normal_slot(); measured = process_measurement()
        require(measured['process_tree_cpu_seconds'] < CONTROLLER_CPU-15
            and measured['process_io']['rchar'] < CONTROLLER_READ-16*MIB,
            'V06_AUDIT_CONTROLLER_FINALIZATION_RESERVE')
        require(all(_identity(Path(path).stat(follow_symlinks=False)) == value
            for path,value in signatures.items()), 'V06_AUDIT_INPUT_METADATA_DRIFT')
        from tools import run_okx_venue_v06_20261114 as launch
        writer = inspect_bounded(WRITER)
        launch.verify_profile(writer, old['source_zip_sha256'], control=INPUT/'attempt-3',
            attempt=3, settled_recovery=True)
        require(not writer['State']['Running'] and writer['State']['Status'] == 'exited'
            and writer['State']['ExitCode'] == 0, 'V06_AUDIT_WRITER_REMAINS_TERMINAL')
        require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json') == MANIFEST
            and monitor_health(RUNTIME/'state/monitoring/discord_monitor.json', time.time())['healthy'],
            'V06_AUDIT_FRESH_SMALL_AUTHORITY_GUARDS')
        host_admission(bulk=RUN, local=RUNTIME/'logs', headroom=False)
        atomic_json(RUN/'control/guard.json', dict(epoch=time.time(),
            writer_terminal=True, manifest_sha256=MANIFEST,
            registration_sha256=reg['registration_sha256']))
    heartbeat()
    command = argv(reg['source_zip_sha256'], reg['registration_sha256'], context=p)
    exclusive_json(RUN/'command.json', dict(argv=command, start_number=1, retries=0))
    cid = None; actual = None; failure = None; checked = False
    try:
        try: cid = subprocess.check_output(command, text=True, timeout=45).strip()
        except subprocess.TimeoutExpired:
            # A start timeout is NOT permission to start again. Only discover
            # this exact uniquely registered name and qualify its whole profile.
            candidate = inspect_bounded(NAME); cid = candidate['Id']
            actual_profile(candidate, reg, cid, context=p)
        exclusive_json(RUN/'launch.json', dict(container_id=cid, started_epoch=time.time()))
        while True:
            actual = inspect_bounded(cid); state = actual_profile(actual, reg, cid, context=p)
            if not state['Running']: break
            if (RUN/'out/kernel.json').exists() and not checked:
                exclusive_json(RUN/'control/profile.json', dict(passed=True, container_id=cid,
                    source_zip_sha256=reg['source_zip_sha256'], registration_sha256=reg['registration_sha256']))
                checked = True
            heartbeat()
            require(time.time() < reg['worker_deadline_epoch']+30, 'V06_AUDIT_ACTUAL_TERMINAL_REQUIRED')
            time.sleep(2 if not checked else 30)
        require(checked and state['Status'] == 'exited' and state['ExitCode'] == 0,
            'V06_AUDIT_QUALIFIED_CLEAN_EXIT_REQUIRED')
        result = control_json((RUN/'out/result.json').read_bytes())
        require(result['status'] == 'V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE'
            and result['registration_sha256'] == reg['registration_sha256'],
            'V06_AUDIT_GENUINE_FULL_RESULT_REQUIRED')
    except BaseException as exc:
        failure = dict(error_type=type(exc).__name__, reason=str(exc)[:160])
        if cid:
            # Only our exact new worker, after full-profile verification. Ask
            # Python to exit through its evidence-preserving handler; no kill9.
            observed = inspect_bounded(cid); actual = observed
            if observed['State']['Running']:
                actual_profile(observed, reg, cid, context=p)
                subprocess.run(['sudo','-n','docker','kill','--signal=USR1',cid], check=True, timeout=20)
            for _ in range(42):
                actual = inspect_bounded(cid)
                if not actual['State']['Running']: break
                time.sleep(5)
            require(not actual['State']['Running'], 'V06_AUDIT_WORKER_TERMINAL_NOT_ASSUMED')
    finally:
        if actual is not None and not actual['State']['Running']:
            exclusive_json(RUN/'actual-terminal.json', actual)
        own = process_measurement(); sizes = allocation(RUN)
        measured = control_json((RUN/'out/result.json').read_bytes()).get('charged_resources') \
            if failure is None else None
        charges = None
        if failure is None:
            try: charges = settle(reg, measured, own, sizes, actual, time.time(), context=p)
            except Exception as exc: failure = dict(error_type=type(exc).__name__, reason=str(exc)[:160])
        settled = failure is None and charges is not None
        exclusive_json(RUN/'completion.json', dict(status=(
            'V06_ORIGINAL_SOURCE_AUDIT_COMPLETE_NOT_RELEASE' if settled else 'V06_SOURCE_AUDIT_NOT_ACCEPTED'),
            failure=failure, container_id=cid, controller=own, controller_profile=profile,
            worker_measurement=measured, allocated=sizes, charged_resources=charges, accounting_settled=settled,
            result_sha256=sha(RUN/'out/result.json') if failure is None else None,
            consumer_released=False, data_accepted=False, old_costs_reset=False))
    require(failure is None and settled, 'V06_AUDIT_TERMINAL_SETTLEMENT_REQUIRED')


def inside(registration_pin, *, context=None):
    p = _context(context)
    MANIFEST, TESTS = p.MANIFEST, p.TESTS
    CPU_DEBIT, OUTPUT_RESERVE = p.CPU_DEBIT, p.OUTPUT_RESERVE
    from collectors.okx.venue_capture_acceptance import reconcile_original_capture
    from tools.okx_overnight.a1_meter import own_cgroup, process_measurement, allocation
    from tools.okx_overnight.packet_c_worker import run_tests
    out = Path('/out')
    require(sha('/control/worker-registration.json') == registration_pin,
        'V06_AUDIT_EXACT_WORKER_REGISTRATION_BYTES')
    reg = control_json(Path('/control/worker-registration.json').read_bytes())
    if context is not None: p.validate_registration(reg)
    require(reg['caps'] == CAPS and reg['input_pins'] == INPUT_PINS
        and sha('/source.zip') == reg['source_zip_sha256'], 'V06_AUDIT_FROZEN_WORKER_REGISTRATION')
    group = own_cgroup(); expected = {'cpu.max':'200000 100000', 'memory.max':str(2*GIB),
        'memory.swap.max':'0', 'pids.max':'128'}
    require(all((group/key).read_text().strip() == value for key, value in expected.items()),
        'V06_AUDIT_ACTUAL_KERNEL_PROFILE')
    require({line.split(':')[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
        == {'lo'} and os.readlink('/proc/self/ns/net') != reg['host_netns'], 'V06_AUDIT_ACTUAL_OFFLINE')
    for name, pin in reg['source_sha256'].items(): require(sha(Path('/tmp/source')/name) == pin,
        'V06_AUDIT_FROZEN_MEMBER')
    logical = 0; last = -float('inf'); latest = {}
    def guard():
        nonlocal last, latest
        require(time.time() < reg['worker_deadline_epoch']-30
            and logical+reg['read_debit'] < CAPS['read_bytes']-MIB, 'V06_AUDIT_FAST_DEADLINE_READ')
        if time.monotonic()-last < 1: return
        last = time.monotonic(); measured = process_measurement()
        used = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        cpu = CPU_DEBIT+max(measured['process_tree_cpu_seconds'], int(used['usage_usec'])/1e6)
        reads = reg['read_debit']+max(logical, measured['process_io']['rchar'])
        size = allocation(out)
        require(cpu < CAPS['cpu_seconds']-30 and reads < CAPS['read_bytes']-MIB
            and size['output_bytes']+OUTPUT_RESERVE < CAPS['output_bytes']-MIB
            and size['temp_bytes'] <= CAPS['temp_bytes'], 'V06_AUDIT_ALL_CHARGED_CAPS')
        live = control_json(Path('/control/guard.json').read_bytes())
        require(0 <= time.time()-live['epoch'] <= 150 and live['writer_terminal'] is True
            and live['manifest_sha256'] == MANIFEST
            and live['registration_sha256'] == registration_pin
            and sha('/storage/_primus_metadata/release_manifest.json') == MANIFEST
            and sha('/identity.json') == reg['identity_sha256']
            and sha('/policy.json') == reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == reg['boot_id']
            and out.stat().st_dev == reg['output_device'], 'V06_AUDIT_LIVE_PINS_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'], 'V06_AUDIT_MONITOR')
        host_admission(bulk=out, local='/local-check', headroom=False)
        latest = dict(cpu_seconds_charged=cpu, read_bytes_charged=reads, **size,
            process_peak_rss_kib=measured['process_peak_rss_kib'])
        atomic_json(out/'progress.json', dict(status='V06_SOURCE_AUDIT_RUNNING_PRIVATE', epoch=time.time(), **latest))
    def charge(kind, count):
        nonlocal logical
        require(kind in {'read_bytes', 'decode_bytes'} and type(count) is int and count >= 0,
            'V06_AUDIT_EXPLICIT_IO_DEBIT')
        logical += count; guard()
    def abort(*args): raise TimeoutError('V06_AUDIT_FINITE_STOP_RETAIN_ALL')
    for sig in (signal.SIGALRM, signal.SIGXCPU, signal.SIGUSR1, signal.SIGTERM): signal.signal(sig, abort)
    signal.alarm(max(1, int(reg['worker_deadline_epoch']-time.time()-30)))
    resource.setrlimit(resource.RLIMIT_CPU,
        (CAPS['cpu_seconds']-CPU_DEBIT-30, CAPS['cpu_seconds']-CPU_DEBIT-5))
    try:
        guard(); exclusive_json(out/'kernel.json', dict(enforced=expected,
            registration_sha256=registration_pin, offline=True))
        until = time.monotonic()+60
        while not Path('/control/profile.json').exists():
            guard(); require(time.monotonic() < until, 'V06_AUDIT_ACTUAL_PROFILE_ACK_REQUIRED')
            time.sleep(.5)
        profile = strict_json(Path('/control/profile.json').read_bytes())
        require(profile['passed'] is True and profile['source_zip_sha256'] == reg['source_zip_sha256']
            and profile['registration_sha256'] == registration_pin, 'V06_AUDIT_MATCHING_ACTUAL_PROFILE')
        tests = run_tests(TESTS); exclusive_json(out/'tests.json', tests)
        require(tests['passed'] and tests['skipped'] == 0, 'V06_AUDIT_MATCHING_CODEC_FIXTURES')
        with ExitStack() as stack:
            for name in ('/heavy.lock', *[f'/lease-{i}.lock' for i in range(4)]):
                handle = stack.enter_context(os.fdopen(os.open(name,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)
            for name, pin in INPUT_PINS.items(): require(sha(Path('/input')/name) == pin,
                'V06_AUDIT_EXACT_ORIGINAL_INPUT')
            roots = {kind:Path('/input/capture')/kind for kind in ('minute','metrics')}
            pins = {}
            for kind, root in roots.items():
                path = root/'journal.sqlite'; signature = list(_identity(path.stat(follow_symlinks=False)))
                require(signature == reg['database_signatures'][kind], 'V06_AUDIT_REGISTERED_DB_SIGNATURE')
                pins[kind] = database_pin(root, signature, guard=guard, charge=charge)
            exclusive_json(out/'database-pins.json', pins)
            counts = dict(witnesses=0, report_bytes=0)
            with (out/'physical-witnesses.jsonl').open('xb') as witnesses, (out/'windows.jsonl').open('xb') as reports:
                def stream(handle, value):
                    raw = encoded(value)+b'\n'; counts['report_bytes'] += len(raw)
                    require(counts['report_bytes']+OUTPUT_RESERVE < CAPS['output_bytes']-8*MIB,
                        'V06_AUDIT_STREAMED_EVIDENCE_CAP')
                    handle.write(raw)
                def witness(value):
                    require(1 <= len(value['physical_files']) <= 2,
                        'V06_AUDIT_GENUINE_PHYSICAL_PAGE_WITNESSES')
                    counts['witnesses'] += 1; stream(witnesses, value)
                plan = strict_json(Path('/input/plan.json').read_bytes())
                captured = strict_json(Path('/input/attempt-3/result.json').read_bytes())['capture']
                result = reconcile_original_capture(roots, pins, plan, captured,
                    guard=guard, terminal_guard=guard, charge=charge, witness=witness,
                    report=lambda value:stream(reports, value), progress=lambda value:
                    atomic_json(out/'audit-progress.json', dict(epoch=time.time(), **value)))
                for handle in (witnesses,reports): handle.flush(); os.fsync(handle.fileno())
            require(result['pages_audited'] == counts['witnesses'] == 116131,
                'V06_AUDIT_ALL_ORIGINAL_PAGES')
            digest = hashlib.sha256()
            with (out/'physical-witnesses.jsonl').open('rb') as stream_in:
                for raw in stream_in:
                    guard(); digest.update(raw); value = strict_json(raw)
                    for proof in value['physical_files']:
                        physical_witness(roots[value['kind']], proof)
            require(digest.hexdigest() == result['physical_witness_digest_sha256'],
                'V06_AUDIT_STREAMED_WITNESSES_UNCHANGED')
            for kind, root in roots.items():
                require(database_pin(root, pins[kind]['identity'], guard=guard, charge=charge)
                    == pins[kind], 'V06_AUDIT_FINAL_DB_HASH')
            require(sha('/control/worker-registration.json') == registration_pin,
                'V06_AUDIT_FINAL_REGISTRATION_UNCHANGED')
            guard(); result.update(registration_sha256=registration_pin,
                charged_resources=latest, database_pins=pins)
            exclusive_json(out/'result.json', result)
    except BaseException as exc:
        atomic_json(out/'failure.json', dict(status='V06_SOURCE_AUDIT_STOPPED_RETAIN_ALL',
            epoch=time.time(), error_type=type(exc).__name__, reason=str(exc)[:240],
            resources=latest, process_measurement=process_measurement(), consumer_released=False))
        raise
    finally: signal.alarm(0)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(); parser.add_argument('--register-approved', action='store_true')
    args = parser.parse_args()
    if args.register_approved: register()
    else: print(json.dumps(dict(status='SOURCE_ONLY_NOT_ACTIVATED', caps=CAPS, deadline_epoch=DEADLINE)))
