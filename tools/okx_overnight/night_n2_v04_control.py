"""First independent V04 after a settled A1 fit refusal; no A1 retry."""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import time

from collectors.okx.numeric_archive import sha
from tools.okx_overnight import night_n2 as n, night_n2_c as c
from tools.okx_overnight import night_n2_c_control as control
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.n02_tests import inspect, normal_slot

OUT = n.RUN/'v04-independent-v1'
PREP_STARTED = 1794593880  #18:18UTC, before this controller's implementation.
DEADLINE = min(PREP_STARTED+1200, n.DEADLINE)
UNIT = 'primus-hmd-okx-n2-v04-independent-20261114.service'


def qualify(failed, actual, tests):
    n.require(failed['stage'] == 'FIT_GATE'
        and failed['reason'] == 'A1_PILOT_ESTIMATE_DOES_NOT_FIT_STOP'
        and failed['status'] == 'STOPPED_RETAINED_NO_IMPLICIT_RETRY'
        and actual['State']['Status'] == 'exited' and not actual['State']['Running']
        and actual['State']['ExitCode'] == 1 and not actual['State']['OOMKilled']
        and actual['RestartCount'] == 0 and tests['passed'] and tests['tests_run'] == 769
        and tests['errors'] == tests['failures'] == tests['skipped'] == 0,
        'N2_V04_INDEPENDENT_ONLY_AFTER_CLEAN_A1_FIT_REFUSAL')
    return dict(nonbook_acceptance_pass=False, a1_retry=False,
        core5_independent_first_worker=True, original_failure_retained=True)


def run():
    normal_slot()
    unit = Path(Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]).name
    subprocess.run(['sudo', '-n', 'systemctl', 'set-property', '--runtime', unit,
        'CPUQuota=25%', 'MemoryMax=256M', 'MemorySwapMax=0', 'TasksMax=64'], check=True, timeout=15)
    resource.setrlimit(resource.RLIMIT_CPU, (25, 30))
    activation = c.bounded(c.RUN/'activation.json'); c.validate_activation(activation, now=time.time())
    tests = c.bounded(c.RUN/'tests-result.json')
    a1_launch = c.bounded(c.RUN/'a1-launch.json')
    actual = inspect(a1_launch['container_id'])
    failed = c.bounded(c.RUN/'n02-a1-failure.json')
    receipt = qualify(failed, actual, tests)
    n.require(sha(c.RUN/'source.zip') == '9e1373bcde2e18f89e0317eb4a589a86437996c6c4e27eccd7b281401e102723'
        and failed['registration_sha256'] == sha(c.RUN/'n02-a1-registration.json')
        and failed['source_zip_sha256'] == sha(c.RUN/'source.zip')
        and not (c.RUN/'v04-registration.json').exists()
        and not (c.RUN/'v04-launch.json').exists() and not any(c.V04.iterdir())
        and time.time() < DEADLINE-180, 'N2_V04_UNUSED_FIRST_START_SAME_TESTED_SOURCE')
    raw, pins = control.source()
    n.require(raw == (c.RUN/'source.zip').read_bytes() and pins == c.bounded(c.RUN/'source-members.json'),
              'N2_V04_ALL_TESTED_FROZEN_MEMBERS_UNCHANGED')
    facts = control.previous.preflight(reserve=True)
    reg = control.registration('v04', activation, pins, sha(c.RUN/'source.zip'), facts,
        cpu=30, reads=16*n.MIB)
    reg.update(phase_started_epoch=PREP_STARTED, deadline_epoch=DEADLINE,
               independent_after_a1_fit_refusal=receipt)
    exclusive_json(OUT/'qualification.json', dict(receipt,
        failed_a1_sha256=sha(c.RUN/'n02-a1-failure.json'), tests_sha256=sha(c.RUN/'tests-result.json'),
        original_a1_exit_code=1, total_cpu_cap=600, prior_cpu_prep_debit=30))
    exclusive_json(c.RUN/'v04-registration.json', reg)
    _, actual, observed, _ = control.execute('v04', reg)
    result = c.bounded(c.V04/'v04-result.json')
    n.require(result['status'] == 'C_V04_CORE5_NATIVE_ACCEPTANCE_AND_PRIVATE_BENCHMARK_PASS'
        and result['rows'] == 273600 and result['native_units_and_all_fields_exact'] is True
        and result['packet_n2_resources']['cpu_seconds_charged'] < 600
        and result['packet_n2_resources']['read_bytes_charged'] <= 8*n.GIB,
        'N2_V04_ACTUAL_COMPLETE_ACCEPTANCE_REQUIRED')
    exclusive_json(OUT/'completion.json', dict(status=result['status'],
        result_sha256=sha(c.V04/'v04-result.json'), terminal=observed,
        nonbook_acceptance_pass=False, consumer_released=False, network_requests=0, raw_deleted=0))


def install():
    n.require(os.environ.get(n.APPROVAL_ENV) == n.OWNER_REPLY and os.getuid() == 1000,
              'N2_V04_APPROVED_BOBBY_ONLY')
    n.require(not OUT.exists() and time.time() < DEADLINE-180, 'N2_V04_NEW_FINITE_CONTROL')
    source = n.REPO/'tools/okx_overnight/night_n2_v04_control.py'
    n.require(hashlib.sha256(subprocess.check_output(['git', 'show',
        'HEAD:tools/okx_overnight/night_n2_v04_control.py'])).hexdigest() == sha(source),
        'N2_V04_CONTROLLER_COMMITTED')
    # Preserve the byte-exact existing worker ZIP; this control adds no worker source.
    raw = source.read_bytes(); OUT.mkdir(mode=0o750)
    control.c.old.exclusive_bytes(OUT/'controller.py', raw)
    pin = sha(OUT/'controller.py')
    code = ('import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(OUT/"controller.py")!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        f'sys.path.insert(0,{str(c.RUN/"source.zip")!r});'
        'scope={"__name__":"n2_v04_control"};'
        'exec(compile(p.read_bytes(),str(p),"exec"),scope);scope["run"]()')
    command = ['sudo', '-n', 'systemd-run', '--unit='+UNIT, '--uid=bobby', '--gid=bobby',
        '--slice=primus-build.slice', '--property=CPUQuota=25%', '--property=MemoryMax=256M',
        '--property=MemorySwapMax=0', '--property=TasksMax=64', '--property=Restart=no',
        '--property=RuntimeMaxSec='+str(int(DEADLINE-time.time()+30)),
        '--property=WorkingDirectory='+str(n.REPO), '/usr/local/bin/primus-build', '--',
        '/usr/bin/python3', '-I', '-B', '-c', code]
    exclusive_json(OUT/'controller-command.json', dict(argv=command,
        source_sha256=pin, deadline_epoch=DEADLINE, worker_starts_before=0))
    subprocess.run(command, check=True, timeout=30)
    print(json.dumps(dict(status='N2_V04_FIRST_INDEPENDENT_ADMISSION_REQUESTED', deadline_epoch=DEADLINE)))


if __name__ == '__main__': install()
