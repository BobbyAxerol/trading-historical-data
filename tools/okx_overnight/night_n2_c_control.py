"""One normal-slot N2 namespace correction -> F0 -> unchanged full A1 -> V04.

Only the exact three checkout-path harness errors qualify this handoff.
No old C receipt/source is rewritten and no build slot holder is signalled.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import time

from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import night_n2 as n, night_n2_c as c, night_n2_c_contract as contract
from tools.okx_overnight import packet_c as original, packet_c_control as previous
from tools.okx_overnight import packet_c_contract as old_contract
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_control import settled_report
from tools.okx_overnight.n02_tests import inspect, normal_slot
from tools.okx_overnight.night_n2_observe import observed_state, ACTIVATION_SHA

TESTS = [*previous.TESTS, 'tests.test_okx_n2_authority', 'tests.test_okx_n2_c_context']
UNIT = 'primus-hmd-okx-n2-c-admission-r2-20261114.service'


def source():
    return pack(closure(n.REPO, [*previous.ROOTS,
        'tools/okx_overnight/night_n2_c_control.py', 'tools/okx_overnight/night_n2_c_worker.py',
        'tools/okx_overnight/night_n2_c_contract.py',
        'primus/__init__.py', 'primus/historical_market_data/__init__.py',
        *[name.replace('.', '/')+'.py' for name in TESTS]]))


def handoff():
    state = observed_state()
    n.require(state['ActiveState'] == state['SubState'] == 'failed'
        and state['ExecMainStatus'] == '1', 'N2_C_ACTUAL_TERMINAL_BEFORE_SUCCESSOR')
    stop = c.bounded(original.RUN/'controller-stop.json')
    reg = c.bounded(original.RUN/'tests-registration.json')
    launch = c.bounded(original.RUN/'tests-launch.json')
    actual = inspect(launch['container_id'])
    try: old_contract.terminal(actual, reg, launch)
    except Exception as exc:
        n.require(type(exc).__name__ == 'QualificationError' and str(exc) == 'C_ACTUAL_EXIT_ZERO_REQUIRED',
                  'N2_C_ONLY_NAMESPACE_HARNESS_FAILURE')
    else: n.require(False, 'N2_C_FAILURE_HANDOFF_MUST_PRESERVE_EXIT1')
    n.require(stop['stage'] == 'tests' and stop['reason'] == 'C_ACTUAL_EXIT_ZERO_REQUIRED'
        and actual['State']['ExitCode'] == 1 and not actual['State']['OOMKilled']
        and not any((original.RUN/name).exists() for name in
            ('f0-registration.json', 'n02-a1-registration.json', 'v04-registration.json')),
        'N2_C_NO_OLD_DATA_WORKER_OR_UNCLEAN_STOP')
    log = (original.RUN/'tests-container.log').read_bytes()
    n.require(len(log) <= 8*n.MIB, 'N2_C_OLD_FIXTURE_LOG_CAP')
    lines = [json.loads(line.removeprefix('C_TEST_RESULT ')) for line in log.decode().splitlines()
             if line.startswith('C_TEST_RESULT ')]
    n.require(len(lines) == 1 and lines[0]['tests_run'] == 744 and lines[0]['failures'] == 0
        and lines[0]['errors'] == 3 and lines[0]['skipped'] == 0
        and log.count(b"FileNotFoundError: [Errno 2] No such file or directory: '") == 3
        and log.count(b"/srv/primus/src/historical-market-data/collectors/__init__.py'") == 3,
        'N2_C_EXACT_THREE_FROZEN_CHECKOUT_PATH_ERRORS')
    clock = n.successor_clock('A1', now=time.time(),
                              predecessor=dict(budget_started_epoch=reg['phase_started_epoch']))
    n.retry_allowed('A1', starts=1, terminal=True, costs_settled=True,
                   reason='HARNESS_NAMESPACE', now=time.time(), clock=clock)
    return dict(status='C_TERMINAL_NAMESPACE_FAILURE_RETAINED_N2_SUCCESSOR_ONLY',
        actual_c_systemd=state, old_test_container_id=actual['Id'], old_exit_code=1,
        old_actual_terminal=actual, old_tests=lines[0], old_clock=clock,
        old_registration_sha256=sha(original.RUN/'tests-registration.json'),
        old_log_sha256=hashlib.sha256(log).hexdigest(),
        cpu_seconds_debit=790, read_bytes_debit=1024*n.MIB+55106497+192*n.MIB,
        old_test_cpu_reservation=240, new_source_prep_cpu_debit=60,
        debit_basis='OLD430_PLUS_FAILED_TEST_FULL240_PLUS_PREP120_NO_REFUND',
        correction='FROZEN_CHECKOUT_AT_EXACT_HARNESS_PATH_NO_AMBIENT_BIND',
        prior_budgets_reset=False, old_receipts_mutated=False)


def registration(stage, activation, pins, pin, facts, *, clock=None, cpu=10, reads=2*n.MIB):
    now = time.time(); caps = c.CAPS['A1' if stage == 'tests' else stage.upper()]
    wall = 300 if stage == 'tests' else caps['wall']
    deadline = min(now+wall, n.DEADLINE, clock['deadline_epoch'] if clock else n.DEADLINE)
    n.require(deadline-now > 120, 'N2_C_STAGE_REMAINING_FINALIZATION_WINDOW')
    return dict(packet='N2_C_SUCCESSOR', stage=stage, phase_started_epoch=now, deadline_epoch=deadline,
        caps=caps, activation_sha256=c.digest(activation), source_zip_sha256=pin, source_sha256=pins,
        host_netns=os.readlink('/proc/self/ns/net'), cpu_debit=cpu, read_debit=reads,
        identity_sha256=facts['identity_sha256'], policy_sha256=facts['policy_sha256'],
        clock_domain=facts['clock_domain'], output_device=facts['output_device'],
        manifest_sha256=n.MANIFEST, network_requests=0, raw_deleted=0, consumer_released=False)


def execute(stage, reg):
    normal_slot(); previous.preflight()
    memory = c.CAPS['A1' if stage == 'tests' else stage.upper()]['memory']
    n.require(int(Path('/sys/fs/cgroup/primus.slice/primus-build.slice/memory.current').read_text())
              +memory <= 8*n.GIB, 'N2_C_SHARED_MEMORY_HEADROOM')
    command = contract.argv(reg['source_zip_sha256'], stage)
    c.old.exclusive_json(c.RUN/(stage+'-command.json'), dict(argv=command))
    cid = subprocess.check_output(command, text=True, timeout=45).strip()
    launch = dict(container_id=cid, launched_epoch=time.time(), normal_slot_held=True)
    c.old.exclusive_json(c.RUN/(stage+'-launch.json'), launch)
    print(json.dumps(dict(status='N2_C_ONE_STAGE_STARTED', stage=stage, container_id=cid,
        deadline_epoch=reg['deadline_epoch'])), flush=True)
    while True:
        actual = inspect(cid)
        if not actual['State']['Running']: break
        contract.terminal(actual, reg, launch); normal_slot()
        # Never let a stale controller keep a worker past its own bound.
        if time.time() >= reg['deadline_epoch']:
            subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '5', cid], check=True, timeout=15)
            n.require(False, 'N2_C_FORCED_STOP_HARD_STOP_RETAIN_HANDLE')
        time.sleep(10)
    c.old.exclusive_json(c.RUN/(stage+'-actual-terminal.json'), actual)
    logs = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=20)
    n.require(len(logs) <= 8*n.MIB, 'N2_C_CONTAINER_LOG_CAP')
    c.old.exclusive_bytes(c.RUN/(stage+'-container.log'), logs)
    return launch, actual, contract.terminal(actual, reg, launch), logs


def run():
    normal_slot()
    # Cap ONLY this newly created, verified launcher scope. Containers are
    # sibling workers with their own caps; the unchanged parent remains3/8.
    relative = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
    unit = Path(relative).name
    subprocess.run(['sudo', '-n', 'systemctl', 'set-property', '--runtime', unit,
        'CPUQuota=25%', 'MemoryMax=256M', 'MemorySwapMax=0', 'TasksMax=64'], check=True, timeout=15)
    own = Path('/sys/fs/cgroup')/relative.lstrip('/')
    n.require(all((own/key).read_text().strip() == value for key, value in
        {'cpu.max': '25000 100000', 'memory.max': str(256*n.MIB),
         'memory.swap.max': '0', 'pids.max': '64'}.items()), 'N2_C_CONTROLLER_EXACT_RUNTIME_CAPS')
    # The metadata waiter already set hard35. A non-root descendant may
    # lower that ceiling, never raise it. This changes no stage budget.
    resource.setrlimit(resource.RLIMIT_CPU, (25, 30))
    activation = c.bounded(c.RUN/'activation.json'); n.validate_activation(activation, now=time.time())
    retained = c.bounded(c.RUN/'handoff.json'); fresh = handoff()
    n.require(fresh['old_registration_sha256'] == retained['old_registration_sha256']
              and fresh['old_log_sha256'] == retained['old_log_sha256'], 'N2_C_RETAINED_HANDOFF_PINS')
    clock = retained['old_clock']
    n.require(time.time() < clock['deadline_epoch']-1800, 'N2_C_A1_QUEUE_REMAINING_FIT_WINDOW')
    raw = (c.RUN/'source.zip').read_bytes(); pin = hashlib.sha256(raw).hexdigest()
    pins = c.bounded(c.RUN/'source-members.json')
    n.require(source() == (raw, pins), 'N2_C_CURRENT_SOURCE_EQUALS_FROZEN_TESTED_BUNDLE')
    c.old.exclusive_json(c.RUN/'controller-started.json', dict(epoch=time.time(), old_clock=clock))
    stage = 'tests'
    try:
        facts = previous.preflight(reserve=True)
        reg = registration(stage, activation, pins, pin, facts, clock=clock)
        reg['tests'] = TESTS
        c.old.exclusive_json(c.RUN/'tests-registration.json', reg)
        _, _, _, logs = execute(stage, reg)
        lines = [json.loads(line.removeprefix('N2_C_TEST_RESULT ')) for line in logs.decode().splitlines()
                 if line.startswith('N2_C_TEST_RESULT ')]
        n.require(len(lines) == 1 and lines[0]['passed'] is True and lines[0]['skipped'] == 0
                  and lines[0]['tests_run'] >= 744, 'N2_C_ALL_MATCHING_OFFLINE_REGRESSION_PASS')
        tests = lines[0]; c.old.exclusive_json(c.RUN/'tests-result.json', tests)
        n.require(source()[1] == pins, 'N2_C_TESTED_SOURCE_UNCHANGED')
        stage = 'f0'; facts = previous.preflight(reserve=True)
        reg = registration(stage, activation, pins, pin, facts)
        reg['actual_b2'] = facts['actual_b2']
        c.old.exclusive_json(c.RUN/'f0-registration.json', reg)
        _, _, observed, _ = execute(stage, reg)
        c.old.exclusive_json(c.RUN/'f0-observed.json', observed)
        ready = c.readiness(c.bounded(c.RUN/'f0-result.json'), observed)
        c.old.exclusive_json(c.RUN/'f0-readiness.json', ready)
        stage = 'a1'; facts = previous.preflight(reserve=True); now = time.time()
        phase = dict(packet='N2_C_SUCCESSOR', phase_started_epoch=now,
            budget_started_epoch=clock['budget_started_epoch'], deadline_epoch=clock['deadline_epoch'],
            predecessor_readiness_sha256=c.digest(ready))
        c.old.exclusive_json(c.RUN/'n02-activation.json', phase)
        reg = registration(stage, activation, pins, pin, facts, clock=clock)
        reg.update(phase='N02', attempt='a1', prior_attempts=[], caps=c.old.CAPS['N02'],
            phase_started_epoch=now, budget_started_epoch=clock['budget_started_epoch'],
            deadline_epoch=clock['deadline_epoch'], readiness=ready,
            phase_activation_sha256=c.digest(phase),
            cpu_seconds_debit=retained['cpu_seconds_debit']+240,
            read_bytes_debit=retained['read_bytes_debit']+max(256*n.MIB, tests['read_bytes']),
            metadata_output_bytes_debit=128*n.MIB,
            regression=dict(passed=True, skipped=0, codec_versions=tests['codec_versions'],
                            result_sha256=sha(c.RUN/'tests-result.json')))
        c.validate_registration(reg, phase, activation, ready, now=time.time())
        c.old.exclusive_json(c.RUN/'n02-a1-registration.json', reg)
        c.old.exclusive_bytes(c.RUN/'n02-a1-source.zip', raw)
        launch, actual, _, _ = execute(stage, reg)
        result = c.bounded(c.RUN/'n02-a1-result.json')
        n.require(result['registration_sha256'] == sha(c.RUN/'n02-a1-registration.json'), 'N2_C_A1_RESULT_PIN')
        accepted = settled_report(reg, launch, actual, result, terminal_checker=contract.terminal)
        candidate = c.BULK/result['candidate_relative']
        n.require(candidate.resolve() == candidate and candidate.is_relative_to(c.BULK)
                  and sha(candidate) == result['candidate_sha256'], 'N2_C_ACCEPTED_CANDIDATE_PIN')
        c.old.exclusive_json(c.RUN/'a1-completion.json', dict(accepted,
            result_sha256=sha(c.RUN/'n02-a1-result.json'), candidate_sha256=sha(candidate)))
        stage = 'v04'; facts = previous.preflight(reserve=True)
        reg = registration(stage, activation, pins, pin, facts)
        c.old.exclusive_json(c.RUN/'v04-registration.json', reg)
        _, _, observed, _ = execute(stage, reg)
        final = c.bounded(c.V04/'v04-result.json')
        n.require(final['status'] == 'C_V04_CORE5_NATIVE_ACCEPTANCE_AND_PRIVATE_BENCHMARK_PASS'
                  and final['rows'] == 273600, 'N2_C_REAL_CORE5_ACCEPTANCE')
        c.old.exclusive_json(c.RUN/'completion.json', dict(status='N2_F0_A1_V04_PASS_NO_PUBLICATION',
            v04_result_sha256=sha(c.V04/'v04-result.json'), v04_observed=observed,
            manifest_sha256=n.MANIFEST, raw_deleted=0, network_requests=0, consumer_released=False))
    except BaseException as exc:
        atomic_json(c.RUN/'controller-stop.json', dict(status='N2_C_STOPPED_RETAIN_ALL_REVIEW_BEFORE_RETRY',
            stage=stage, epoch=time.time(), error_type=type(exc).__name__, reason=str(exc)[:240],
            consumer_released=False, network_requests=0, raw_deleted=0))
        raise


def wait():
    raw = (c.RUN/'source.zip').read_bytes(); pin = hashlib.sha256(raw).hexdigest()
    code = ('import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(c.RUN/"source.zip")!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'sys.path.insert(0,str(p));from tools.okx_overnight.night_n2_c_control import run;run()')
    deadline = c.bounded(c.RUN/'handoff.json')['old_clock']['deadline_epoch']-1800
    # Nonblocking NORMAL admissions avoid cancelling a racing live wrapper.
    # Only75 means no command started; every other return ends this queue.
    resource.setrlimit(resource.RLIMIT_CPU, (30, 35))
    while time.time() < deadline:
        # Ordinary admission remains mandatory. Wait without allocating a
        # worker while the SAME current+full-cap guard would refuse it; do
        # not drop cache, change the parent, or subtract reclaimable bytes.
        memory = int(Path('/sys/fs/cgroup/primus.slice/primus-build.slice/memory.current').read_text())
        if memory+c.CAPS['A1']['memory'] > 8*n.GIB:
            atomic_json(c.RUN/'queue-progress.json', dict(status='N2_C_WAIT_SHARED_MEMORY_NO_WORKER',
                epoch=time.time(), cutoff_epoch=deadline, parent_memory_current_bytes=memory,
                required_worker_memory_bytes=c.CAPS['A1']['memory']))
            time.sleep(min(60, max(1, deadline-time.time())))
            continue
        result = subprocess.run(['/usr/local/bin/primus-build', '--',
            '/usr/bin/python3', '-I', '-B', '-c', code], check=False)
        if result.returncode != 75:
            raise SystemExit(result.returncode)
        atomic_json(c.RUN/'queue-progress.json', dict(status='N2_C_WAIT_NORMAL_SLOT_NO_WORKER',
            epoch=time.time(), cutoff_epoch=deadline, old_a1_deadline=deadline+1800))
        time.sleep(min(60, max(1, deadline-time.time())))
    c.old.exclusive_json(c.RUN/'queue-stop.json', dict(status='N2_C_QUEUE_CUTOFF_NO_NEW_GRANT',
        epoch=time.time(), worker_started=False))


def install():
    n.require(os.environ.get(n.APPROVAL_ENV) == n.OWNER_REPLY and os.getuid() == 1000,
              'N2_C_OWNER_APPROVED_BOBBY_ONLY')
    activation = c.bounded(n.RUN/'activation.json'); c.validate_activation(activation, now=time.time())
    n.require(sha(n.RUN/'activation.json') == ACTIVATION_SHA
        and sha(original.RUN/'source.zip') == activation['inputs']['c_source']['sha256']
        and sha(original.RUN/'activation.json') == activation['inputs']['c_activation']['sha256'],
        'N2_C_EXACT_N2_AND_RETAINED_C_ACTIVATIONS')
    facts = previous.preflight(reserve=True); inherited = handoff()
    prior = n.RUN/'c-successor-v2'
    n.require(not c.RUN.exists() and prior.is_dir()
        and (prior/'tests-registration.json').is_file()
        and not any((prior/name).exists() for name in ('tests-command.json', 'tests-launch.json',
            'f0-registration.json', 'n02-a1-registration.json', 'v04-registration.json'))
        and c.bounded(prior/'controller-stop.json')['reason'] == 'N2_C_SHARED_MEMORY_HEADROOM'
        and sha(prior/'source.zip') == 'cff83176af607e468f450cfa87c8a8d34c0410776fcdbec8023cdc9833495e59'
        and c.BULK.is_dir() and {p.name for p in c.BULK.iterdir()} == {'fixtures'}
        and not any((c.BULK/'fixtures').iterdir()) and c.V04.is_dir() and not any(c.V04.iterdir()),
        'N2_C_ZERO_WORKER_BOOTSTRAP_REPAIR_ONLY')
    prior_state = dict(line.split('=', 1) for line in subprocess.check_output([
        'systemctl', 'show', 'primus-hmd-okx-n2-c-bootstrap-r1-20261114.service',
        '-p', 'ActiveState', '-p', 'SubState', '-p', 'ExecMainStatus', '-p', 'CPUUsageNSec'],
        text=True, timeout=15).splitlines())
    n.require(prior_state['ActiveState'] == prior_state['SubState'] == 'failed'
              and prior_state['ExecMainStatus'] == '1', 'N2_C_OLD_BOOTSTRAP_ACTUAL_TERMINAL')
    worker_names = subprocess.check_output(['sudo', '-n', 'docker', 'ps', '-a',
        '--filter', 'name=primus-hmd-okx-n2-20261114-c-', '--format', '{{.ID}}'], text=True, timeout=20)
    n.require(not worker_names.strip(), 'N2_C_PREVIOUS_BOOTSTRAP_STARTED_ZERO_WORKERS')
    raw, pins = source()
    for name, digest in pins.items():
        n.require(hashlib.sha256(subprocess.check_output(['git', 'show', 'HEAD:'+name])).hexdigest() == digest,
                  'N2_C_FROZEN_SOURCE_COMMITTED:'+name)
    c.RUN.mkdir(mode=0o750)
    c.old.exclusive_json(c.RUN/'bootstrap-predecessor.json', dict(prior_state,
        prior_source_sha256=sha(prior/'source.zip'), prior_worker_starts=0,
        cause='ORDINARY_SHARED_MEMORY_REFUSAL_BEFORE_DOCKER_COMMAND_OR_LAUNCH',
        new_preparation_cpu_seconds_debit=60,
        new_preparation_read_bytes_debit=64*n.MIB,
        stage_debits_not_reset=True, old_clock_retained=True, old_receipts_retained=True))
    c.old.exclusive_json(c.RUN/'handoff.json', inherited)
    c.old.exclusive_json(c.RUN/'activation.json', activation)
    c.old.exclusive_bytes(c.RUN/'source.zip', raw)
    c.old.exclusive_json(c.RUN/'source-members.json', pins)
    pin = hashlib.sha256(raw).hexdigest()
    code = ('import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(c.RUN/"source.zip")!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'sys.path.insert(0,str(p));from tools.okx_overnight.night_n2_c_control import wait;wait()')
    command = ['sudo', '-n', 'systemd-run', '--unit='+UNIT, '--uid=bobby', '--gid=bobby',
        '--slice=primus-build.slice', '--property=CPUQuota=25%', '--property=MemoryMax=256M',
        '--property=MemorySwapMax=0', '--property=TasksMax=64', '--property=Restart=no',
        '--property=RuntimeMaxSec='+str(max(1, int(n.DEADLINE-time.time()-10))),
        '--property=WorkingDirectory='+str(n.REPO), '/usr/bin/python3', '-I', '-B', '-c', code]
    c.old.exclusive_json(c.RUN/'queue-command.json', dict(argv=command, source_zip_sha256=pin,
        caps=n.CAPS['COORDINATOR'], old_clock=inherited['old_clock'], host=facts['host']))
    subprocess.run(command, check=True, timeout=30)
    print(json.dumps(dict(status='N2_C_SUCCESSOR_QUEUE_INSTALLED_NO_OLD_C_RESTART',
        unit=UNIT, source_zip_sha256=pin, old_clock=inherited['old_clock'], members=len(pins))))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(); parser.add_argument('--install-approved', action='store_true', required=True)
    parser.parse_args(); install()
