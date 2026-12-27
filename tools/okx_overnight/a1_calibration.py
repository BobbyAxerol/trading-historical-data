"""Finite whole-physical-part calibration; never full acceptance or DR1 retry.

Old DR1 receipts, costs and source remain immutable. This additive packet only
measures the SAME build pipeline on eight exact whole parts after real offline
profile/codec qualification. No selected row group may stand for a whole file.
"""
from contextlib import ExitStack
import fcntl
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import threading
import time
import unittest

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import a1_dr1 as prior, a1_full as old, a1_meter as meter
from tools.okx_overnight import n2_r1 as engine
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_queries import QueryInterrupts
from tools.okx_overnight.n02_tests import normal_slot, inspect
from tools.okx_overnight.n2_r2_measurement import actual_memory
from tools.okx_overnight.n204_offline_profile import kernel_facts, validate
from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, IDENTITY, POLICY, LEASES

MIB, GIB = 1024**2, 1024**3
PACKET = 'A1-CAL1-20261114'
STARTED, DEADLINE = 1794663870, 1794666570  # prep-inclusive 13:44:30--14:29:30 UTC
RUN = prior.RUN.parent/'20261114-A1-CAL1-v1'
SOURCE_ROOT = 'tools/okx_overnight/a1_calibration.py'
TESTS = prior.TESTS + ['tests.test_okx_a1_calibration']
APPROVAL_ENV = 'PRIMUS_HMD_OKX_A1_CAL1_20261114_APPROVED'
SOURCE_PACKET = old.n.REPO/'configs/okx_a1_cal1_source_20261114.json'
CAPS = dict(cpu_seconds=1200, read_bytes=8*GIB, temp_bytes=2*GIB, output_bytes=GIB)
PREP_CPU, PREP_READ, PREP_OUT = 120, 64*MIB, 16*MIB
CONTROL_CPU, CONTROL_READ, CONTROL_OUT = 120, 256*MIB, 16*MIB
DR1_CID = 'b2d7da30c4433ed536014696f3647bead142ff4c511ab3e26f91e87f680b235c'
RECEIPTS = {
    'completion.json': 'ce4ae3a83c5465af3f1bf4ede1dcd8dd89af4afbaf860dcbee455fb89217e6be',
    'out/terminal.json': 'd1a86e858e8cb1be344e5400c5d96bcfe80ff5d0d95deb1f4796b026aa4782a1',
    'out/prefix-proof.json': 'a3897face5522dc4ccf024b049480984eda30c6cc4b62b2f9920da6d69ac9afe',
    'out/remaining-fit.json': 'd16b6e55a6ab6c584fe4f5cd94237c72d3ffd40d485c7f6afce5f7b219b7f6cd',
}


def select_whole_parts(bound):
    """Deterministic metadata selection, not payload IO or a row-group sample."""
    require(set(bound['groups']) == set(bound['measurement']) and len(bound['groups']) == 8,
        'CAL1_EXACT_EIGHT_GROUPS')
    result = []
    for group, item in sorted(bound['measurement'].items()):
        require(item['artifact']['group'] == group, 'CAL1_ARTIFACT_GROUP')
        refs = item['parts']
        require(isinstance(refs, list) and 1 <= len(refs) <= 16, 'CAL1_FINITE_INPUT_SELECTORS')
        for p in refs:
            require(type(p['rows']) is int and 0 < p['rows'] <= 65536
                and type(p['bytes']) is int and 0 < p['bytes'] <= 16*MIB,
                'CAL1_WHOLE_PART_LIMIT')
        selected = min(refs, key=lambda p: (-p['rows'], p['path']))
        part = {k: selected[k] for k in ('path', 'sha256', 'bytes', 'rows')}
        require(len(part['sha256']) == 64 and all(c in '0123456789abcdef' for c in part['sha256']),
            'CAL1_EXACT_PART_HASH')
        # A TWO-field key deliberately omits row_group/sample_rows. build()
        # then reads every group in the authentic receipt's physical part.
        result.append(dict(group=group, artifact=item['artifact'], part=part,
            selector=[item['artifact']['report_sha256'], part['path']]))
    require(sum(v['part']['rows'] for v in result) <= 8*65536, 'CAL1_TOTAL_ROW_BOUND')
    return result


def stopped_predecessor(actual, completion, terminal, proof, fit):
    state = actual['State']
    require(actual['Id'] == DR1_CID and state['Status'] == 'exited'
        and state['ExitCode'] == 1 and not state.get('Error')
        and all(state.get(k) is False for k in ('Running', 'OOMKilled', 'Restarting', 'Paused', 'Dead'))
        and actual['RestartCount'] == 0, 'CAL1_EXACT_DR1_TERMINAL_NOOOM')
    require(completion['container_id'] == DR1_CID and completion['extra_start_consumed'] is True
        and completion['new_terminal_accounting'] == 'AVAILABLE'
        and completion['worker_terminal'] == terminal
        and terminal['status'] == 'DR1_STOP_RETAINED_NO_RETRY'
        and terminal['failure']['reason'] == 'DR1_MEASURED_REMAINING_FIT_STOP'
        and fit['status'] == 'STOP_DR1_REMAINING_FIT' and fit['blocking_resources'] == ['read_bytes']
        and proof['status'] == 'EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE'
        and proof['rows'] == 27876073 and proof['input_inventory_sha256'] == prior.OLD_INVENTORY
        and proof['original_opened_for_write'] is False, 'CAL1_AUTHENTIC_RETAINED_STOP')
    return terminal['cpu_seconds_charged'] + completion['controller']['process_tree_cpu_seconds']


def cost_components(sample, *, physical_bytes, receipt_bytes, expected_rows):
    """Expose units separately; this is NOT a whole-store remaining-fit gate.

    Fixed physical-part/receipt charges must NEVER be multiplied by a
    row-group-to-full-row ratio. Keep all unexplained overhead as variable,
    without claiming it is pure row cost or predicting external-sort scaling.
    """
    require(sample['status'] == 'MEASUREMENT_ONLY_NOT_ACCEPTANCE'
        and sample['source_rows'] == expected_rows and sample['source_parts'] == 1,
        'CAL1_WHOLE_PART_COUNTS')
    require(all(type(v) is int and v > 0 for v in (physical_bytes, receipt_bytes, expected_rows)),
        'CAL1_EXACT_PHYSICAL_DENOMINATORS')
    fixed = 3*physical_bytes + 2*receipt_bytes
    require(sample['source_part_read_bytes'] == 3*physical_bytes
        and sample['ingest_read_bytes'] >= fixed
        and all(type(sample[k]) in (int, float) and math.isfinite(sample[k]) and sample[k] >= 0
            for k in ('ingest_cpu_seconds', 'finalize_cpu_seconds', 'finalize_read_bytes')),
        'CAL1_REAL_PHASE_COUNTERS')
    return dict(physical_input_bytes=physical_bytes, complete_physical_rows=expected_rows,
        physical_part_charge_bytes=3*physical_bytes, receipt_charge_bytes=2*receipt_bytes,
        ingest_other_read_bytes=sample['ingest_read_bytes']-fixed,
        finalize_read_bytes=sample['finalize_read_bytes'],
        ingest_cpu_seconds=sample['ingest_cpu_seconds'], finalize_cpu_seconds=sample['finalize_cpu_seconds'],
        extrapolation_performed=False, full_store_fit=False)


def bootstrap(pin):
    require(isinstance(pin, str) and len(pin) == 64 and all(c in '0123456789abcdef' for c in pin),
        'CAL1_EXACT_ZIP_PIN')
    return ['-I', '-B', '-c',
        "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.a1_calibration import inside;inside()"]


def mounts():
    return [(RUN/'source.zip', '/source.zip', False), (RUN/'activation.json', '/activation.json', False),
        (RUN/'registration.json', '/registration.json', False), (RUN/'out', '/out', True),
        (RUN/'out/_tmp', '/worker-tmp', True), (OUTPUT, '/t1', False),
        (old.RUN/'bulk/a1/input-inventory.json', '/inventory.json', False),
        (engine.MANIFEST, '/manifest.json', False), (IDENTITY, '/identity.json', False),
        (Path('/etc/primus-hmd-volume/policy.json'), '/policy.json', False),
        (old.n.RUNTIME/'state/monitoring', '/monitor', False), (old.n.RUNTIME/'logs', '/local-check', False)]


def command(pin):
    result = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name',
        'primus-hmd-okx-a1-cal1-20261114', '--restart', 'no', '--read-only', '--network', 'none',
        '--cgroup-parent', 'primus-build.slice', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
        '--cpus', '2', '--memory', str(4*GIB), '--memory-swap', str(4*GIB), '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,size=64m', '--log-opt', 'max-size=1m',
        '--log-opt', 'max-file=1', '-e', 'TMPDIR=/worker-tmp', '-e', 'PYTHONDONTWRITEBYTECODE=1',
        '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1']
    for src, dst, rw in mounts():
        result += ['--mount', f'type=bind,src={src.resolve()},dst={dst}'+('' if rw else ',readonly')]
    return result + ['--entrypoint', 'python', IMAGE, *bootstrap(pin)]


def profile(actual, kernel, pin, netns):
    checked = validate(actual, kernel, container_id=actual['Id'], command=bootstrap(pin),
        host_netns=netns, resource_profile=(2, 4*GIB))
    require({v['Destination']: (v['Source'], v['RW']) for v in actual['Mounts'] if v['Type'] == 'bind'}
        == {dst: (str(src.resolve()), rw) for src, dst, rw in mounts()}, 'CAL1_EXACT_RO_SOURCE_MOUNTS')
    return checked


def registered_source(packet, pin, members):
    require(packet['packet'] == PACKET and packet['source_zip_sha256'] == pin
        and packet['members'] == members and packet['manifest_sha256'] == old.MANIFEST
        and packet['started_epoch'] == STARTED and packet['deadline_epoch'] == DEADLINE
        and packet['caps'] == CAPS and packet['max_starts'] == 1 and packet['retries'] == 0
        and packet['retained_receipts'] == RECEIPTS and packet['prior_budgets_reset'] is False,
        'CAL1_PRECOMMITTED_SOURCE_PACKET')
    return True


def inside():
    os.umask(0o027)
    out = Path('/out'); reg = json.loads(Path('/registration.json').read_bytes())
    registration_pin = sha('/registration.json')
    activation = json.loads(Path('/activation.json').read_bytes())
    require(reg['packet'] == activation['packet'] == PACKET and reg['caps'] == activation['caps'] == CAPS
        and reg['deadline_epoch'] == activation['deadline_epoch'] == DEADLINE
        and activation['started_epoch'] == STARTED and activation['prior_budgets_reset'] is False
        and sha('/activation.json') == reg['activation_sha256'] and reg['max_starts'] == 1,
        'CAL1_EXACT_REGISTRATION')
    require({k: importlib.metadata.version(k) for k in ('duckdb', 'pyarrow')}
        == {'duckdb': '1.5.5', 'pyarrow': '20.0.0'}, 'CAL1_MATCHING_PINNED_CODECS')
    require(sha('/source.zip') == reg['source_zip_sha256'], 'CAL1_EXACT_FROZEN_ZIP')
    for name, pin in reg['source_sha256'].items():
        require(sha(Path('/tmp/source')/name) == pin, 'CAL1_FROZEN_SOURCE')
    atomic_json(out/'kernel.json', kernel_facts())
    begun = time.monotonic()
    while not (out/'profile.json').exists():
        require(time.monotonic()-begun < 60, 'CAL1_PROFILE_HANDSHAKE'); time.sleep(.25)
    checked = json.loads((out/'profile.json').read_bytes())
    require(checked['passed'] is True and checked['source_zip_sha256'] == reg['source_zip_sha256'],
        'CAL1_ACTUAL_PROFILE_BEFORE_WORK')
    end = threading.Event(); mutex = threading.RLock(); interrupts = QueryInterrupts()
    logical = 0; last = -float('inf'); stage = 'FIXTURES'; failure = None; measurements = {}
    def guard(force=False):
        nonlocal last
        with mutex:
            interrupts.check()
            if not force and time.monotonic()-last < 2: return
            facts = dict(**meter.process_measurement(), **meter.cgroup_measurement(), **{
                k: v for k, v in meter.allocation(out).items() if k in ('temp_bytes', 'output_bytes')})
            facts['temp_bytes'] += 64*MIB
            facts['output_bytes'] += PREP_OUT+CONTROL_OUT
            require(sha('/registration.json') == registration_pin
                and sha('/manifest.json') == old.MANIFEST and sha('/identity.json') == reg['identity_sha256']
                and sha('/policy.json') == POLICY and out.stat().st_dev == reg['output_device']
                and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == old.n.BOOT,
                'CAL1_FIXED_AUTHORITY_MOUNT')
            require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'],
                'CAL1_FRESH_MONITOR')
            old.old.host_admission(bulk=out, local='/local-check', headroom=False)
            charged = meter.fence(facts, now=time.time(), deadline_epoch=DEADLINE, hard_deadline=DEADLINE,
                caps=CAPS, cpu_debit=PREP_CPU+CONTROL_CPU, read_debit=PREP_READ+CONTROL_READ,
                logical_reads=logical)
            require(reg['retained_cpu_debit']+charged['cpu_seconds_charged'] <= 110000,
                'CAL1_HISTORICAL_TOTAL_CPU_PRESERVED')
            atomic_json(out/'progress.json', dict(status='CAL1_MEASUREMENT_ONLY_RUNNING', stage=stage,
                updated_epoch=time.time(), **charged))
            last = time.monotonic()
    def stop(*_):
        interrupts.stop('CAL1_SIGNAL_OR_HARD_GUARD'); raise TimeoutError(interrupts.reason)
    for sig in (signal.SIGTERM, signal.SIGALRM, signal.SIGXCPU, signal.SIGUSR1): signal.signal(sig, stop)
    signal.alarm(max(1, int(DEADLINE-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_CPU, (CAPS['cpu_seconds']-PREP_CPU-CONTROL_CPU-60,
        CAPS['cpu_seconds']-PREP_CPU-CONTROL_CPU))
    def watch():
        while not end.wait(5):
            try: guard(True)
            except Exception as exc:
                interrupts.stop(str(exc)[:180]); os.kill(os.getpid(), signal.SIGUSR1); return
    try:
        guard(True); threading.Thread(target=watch, daemon=True).start()
        suite = unittest.defaultTestLoader.loadTestsFromNames(TESTS)
        count = suite.countTestCases()
        result = unittest.TextTestRunner(verbosity=1).run(suite)
        require(result.wasSuccessful() and not result.skipped and result.testsRun == count
            and count >= 121, 'CAL1_ALL_MATCHING_FIXTURES_ZERO_SKIPS')
        logical += 64*MIB  # retained conservative fixture/subprocess read reserve
        atomic_json(out/'fixtures.json', dict(passed=True, tests_run=count, skipped=0,
            source_zip_sha256=reg['source_zip_sha256']))
        stage = 'WHOLE_PHYSICAL_PARTS'; guard(True)
        require(sha('/inventory.json') == prior.OLD_INVENTORY, 'CAL1_PINNED_INVENTORY')
        bound = json.loads(Path('/inventory.json').read_bytes())
        selected = select_whole_parts(bound)
        require(selected == activation['selected'], 'CAL1_EXACT_SELECTION_BEFORE_PAYLOAD')
        for ordinal, item in enumerate(selected):
            guard(True); part = item['part']; started = time.monotonic()
            receipt = Path(item['artifact']['root'])/'candidate.json'
            require(sha(receipt) == item['artifact']['report_sha256'], 'CAL1_ORIGINAL_RECEIPT')
            measured = build([item['artifact']], out/'pilot'/f'group-{ordinal}', prefix='measurement',
                guard=guard, interrupts=interrupts, measurement_parts={tuple(item['selector'])},
                read_cap=512*MIB, temp_cap=256*MIB, payload_cap=64*MIB, index_cap=4*MIB,
                max_rows=65536, max_parts=65536)
            logical += measured['read_charged_bytes']
            components = cost_components(measured, physical_bytes=part['bytes'],
                receipt_bytes=receipt.stat().st_size, expected_rows=part['rows'])
            measurements[item['group']] = dict(part=part, report_sha256=item['artifact']['report_sha256'],
                measured=measured, components=components, wall_seconds=time.monotonic()-started)
            atomic_json(out/'measurements.json', measurements); guard(True)
        require(len(measurements) == 8, 'CAL1_ALL_EIGHT_COMPLETED')
        stage = 'COMPLETE'; guard(True)
    except Exception as exc:
        failure = dict(type=type(exc).__name__, reason=interrupts.reason or str(exc)[:240], stage=stage)
    finally:
        end.set(); signal.alarm(0)
        facts = dict(**meter.process_measurement(), **meter.cgroup_measurement(), allocation=meter.allocation(out))
        atomic_json(out/'terminal.json', dict(
            status='CAL1_MEASUREMENT_COMPLETE_NOT_ACCEPTANCE' if failure is None else 'CAL1_STOP_NO_RETRY',
            failure=failure, groups=len(measurements), observed_resources=facts,
            cpu_seconds_charged=PREP_CPU+CONTROL_CPU+max(facts['process_tree_cpu_seconds'], facts['cgroup_cpu_seconds']),
            read_bytes_charged=PREP_READ+CONTROL_READ+max(logical, facts['process_io']['rchar']),
            logical_read_bytes=logical, finished_epoch=time.time(), source_zip_sha256=reg['source_zip_sha256'],
            consumer_released=False, source_accepted=False, network_requests=0, raw_deleted=0,
            prior_budgets_reset=False))
    if failure: raise SystemExit(1)


def run():
    """Bobby ordinary-slot controller holds all five leases through final exit."""
    os.umask(0o027)
    require(os.getuid() == 1000 and Path.cwd().resolve() == old.n.REPO
        and os.environ.get(APPROVAL_ENV) == 'approved', 'CAL1_BOBBY_PROJECT_APPROVAL')
    normal_slot(); require(STARTED <= time.time() < DEADLINE-300 and not RUN.exists(), 'CAL1_ONE_FINITE_ACTIVATION')
    admission = engine.common_host(admission=True, context=sys.modules[__name__]); actual_memory()
    require(sha(old.RUN/'bulk/a1/input-inventory.json') == prior.OLD_INVENTORY, 'CAL1_ORIGINAL_INVENTORY_PIN')
    require(all(sha(prior.RUN/name) == pin for name, pin in RECEIPTS.items()), 'CAL1_STOP_RECEIPTS_IMMUTABLE')
    documents = {name: json.loads((prior.RUN/name).read_bytes()) for name in RECEIPTS}
    debit = stopped_predecessor(inspect(DR1_CID), *[documents[name] for name in RECEIPTS])
    require(debit+CAPS['cpu_seconds'] <= 110000, 'CAL1_WITHIN_HISTORICAL_CPU_TOTAL')
    bound = json.loads((old.RUN/'bulk/a1/input-inventory.json').read_bytes())
    selected = select_whole_parts(bound)
    source, pins = engine.source(context=sys.modules[__name__]); pin = hashlib.sha256(source).hexdigest()
    require(SOURCE_PACKET.stat().st_size <= 64*1024, 'CAL1_BOUNDED_REGISTERED_PACKET')
    source_packet = json.loads(SOURCE_PACKET.read_bytes())
    registered_source(source_packet, pin, len(pins))
    require(subprocess.check_output(['git', 'show', 'HEAD:configs/'+SOURCE_PACKET.name])
        == SOURCE_PACKET.read_bytes(), 'CAL1_SOURCE_PACKET_COMMITTED_UNCHANGED')
    scope = meter.own_cgroup().name
    require(scope.startswith('primus-build-') and scope.endswith('.scope'), 'CAL1_ORDINARY_OWN_SCOPE')
    subprocess.run(['sudo', '-n', 'systemctl', 'set-property', '--runtime', scope, 'CPUQuota=25%',
        'MemoryHigh=192M', 'MemoryMax=256M', 'MemorySwapMax=0', 'TasksMax=64'], check=True, timeout=15)
    RUN.mkdir(parents=True, mode=0o750); (RUN/'out/_tmp').mkdir(parents=True)
    activation = dict(packet=PACKET, started_epoch=STARTED, deadline_epoch=DEADLINE, caps=CAPS,
        authority='OWNER_AUTO_APPROVED_ORDERED_COMPLETION_GOAL', max_starts=1, retries=0,
        prior_budgets_reset=False, predecessor_receipts=RECEIPTS, retained_cpu_debit=debit,
        selected=selected, source_zip_sha256=pin, source_sha256=pins,
        source_packet_sha256=sha(SOURCE_PACKET),
        source_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(), admission=admission)
    old.old.exclusive_json(RUN/'activation.json', activation); old.old.exclusive_bytes(RUN/'source.zip', source)
    reg = dict(packet=PACKET, caps=CAPS, deadline_epoch=DEADLINE, max_starts=1,
        source_zip_sha256=pin, source_sha256=pins, activation_sha256=sha(RUN/'activation.json'),
        host_netns=os.readlink('/proc/self/ns/net'), output_device=RUN.stat().st_dev,
        identity_sha256=sha(IDENTITY), retained_cpu_debit=debit)
    old.old.exclusive_json(RUN/'registration.json', reg)
    failure = None; cid = None; terminal = None; consumed = False; qualified = False; last_host = 0
    def stop(*_): raise TimeoutError('CAL1_CONTROLLER_SIGNAL')
    signal.signal(signal.SIGTERM, stop); signal.signal(signal.SIGALRM, stop)
    signal.alarm(max(1, int(DEADLINE-time.time()-30)))
    try:
        with ExitStack() as stack:
            for path in (old.n.RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES):
                h = stack.enter_context(os.fdopen(os.open(path, os.O_RDWR|os.O_NOFOLLOW), 'r+'))
                fcntl.flock(h, fcntl.LOCK_EX|fcntl.LOCK_NB)
            normal_slot(); engine.common_host(context=sys.modules[__name__]); actual_memory()
            require(engine.source(context=sys.modules[__name__])[1] == pins, 'CAL1_SAME_COMMITTED_SOURCE')
            old.old.exclusive_json(RUN/'start.json', dict(start_number=1, retries=0, command=command(pin)))
            consumed = True; cid = subprocess.check_output(command(pin), text=True, timeout=30).strip()
            old.old.exclusive_json(RUN/'launch.json', dict(container_id=cid)); begun = time.monotonic()
            print(json.dumps(dict(status='CAL1_STARTED', container_id=cid)), flush=True)
            while True:
                actual = inspect(cid)
                if not actual['State']['Running']: break
                own = meter.process_measurement()
                require(own['process_tree_cpu_seconds'] < CONTROL_CPU-10
                    and own['process_io']['rchar'] < CONTROL_READ-8*MIB and time.time() < DEADLINE-60,
                    'CAL1_CONTROLLER_FINALIZATION_RESERVE')
                normal_slot()
                if time.monotonic()-last_host >= 60:
                    engine.common_host(context=sys.modules[__name__]); last_host = time.monotonic()
                if (RUN/'out/kernel.json').exists() and not qualified:
                    checked = profile(actual, json.loads((RUN/'out/kernel.json').read_bytes()), pin, reg['host_netns'])
                    atomic_json(RUN/'out/profile.json', dict(passed=True, profile=checked, source_zip_sha256=pin))
                    qualified = True
                require(qualified or time.monotonic()-begun < 60, 'CAL1_STARTUP_BOUND')
                if qualified and (RUN/'out/progress.json').exists():
                    require(time.time()-(RUN/'out/progress.json').stat().st_mtime < 60, 'CAL1_HEARTBEAT')
                time.sleep(1 if not qualified else 15)
            old.old.exclusive_json(RUN/'actual-terminal.json', actual)
            terminal = json.loads((RUN/'out/terminal.json').read_bytes())
            state = actual['State']
            require(qualified and state['Status'] == 'exited' and state['ExitCode'] == 0
                and not state.get('Error') and all(state.get(k) is False
                    for k in ('Running', 'OOMKilled', 'Restarting', 'Paused', 'Dead'))
                and actual['RestartCount'] == 0 and terminal['source_zip_sha256'] == pin
                and terminal['status'] == 'CAL1_MEASUREMENT_COMPLETE_NOT_ACCEPTANCE'
                and terminal['failure'] is None and terminal['groups'] == 8, 'CAL1_ACTUAL_COMPLETE')
    except Exception as exc:
        failure = dict(type=type(exc).__name__, reason=str(exc)[:240])
        if cid:
            actual = inspect(cid)
            if actual['State']['Running']:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '30', cid], check=False, timeout=45)
                actual = inspect(cid)
            atomic_json(RUN/'actual-terminal.json', actual)
    finally:
        signal.alarm(0)
        if (RUN/'out/terminal.json').exists(): terminal = json.loads((RUN/'out/terminal.json').read_bytes())
        own = meter.process_measurement()
        actual_cost = dict(cpu_seconds=max(CONTROL_CPU, own['process_tree_cpu_seconds']),
            read_bytes=max(CONTROL_READ, own['process_io']['rchar']))
        final_cpu = None if terminal is None else terminal['cpu_seconds_charged']-CONTROL_CPU+actual_cost['cpu_seconds']
        final_read = None if terminal is None else terminal['read_bytes_charged']-CONTROL_READ+actual_cost['read_bytes']
        if failure is None and not (final_cpu is not None and final_cpu <= CAPS['cpu_seconds']
                and final_read <= CAPS['read_bytes'] and time.time() <= DEADLINE
                and own['process_tree_cpu_seconds'] <= CONTROL_CPU and own['process_io']['rchar'] <= CONTROL_READ
                and meter.allocation(RUN)['output_bytes']+PREP_OUT < CAPS['output_bytes']
                and meter.allocation(RUN)['temp_bytes']+64*MIB <= CAPS['temp_bytes']):
            failure = dict(reason='CAL1_FINAL_TOTAL_COST_CAPS')
        atomic_json(RUN/'completion.json', dict(status='CAL1_MEASUREMENT_COMPLETE_NOT_ACCEPTANCE'
            if failure is None else 'CAL1_STOP_NO_RETRY', failure=failure, container_id=cid,
            start_consumed=consumed, worker=terminal, controller=own, final_cpu_seconds=final_cpu,
            final_read_bytes=final_read, all_resources=meter.allocation(RUN),
            retained_cpu_debit=debit, retained_DR1_read_bytes=documents['out/terminal.json']['read_bytes_charged'],
            older_read_tail='UNKNOWN_NOT_REFUNDED', prior_budgets_reset=False,
            finished_epoch=time.time(), consumer_released=False, source_accepted=False,
            network_requests=0, raw_deleted=0))
    return 0 if failure is None else 1


if __name__ == '__main__': raise SystemExit(run())
