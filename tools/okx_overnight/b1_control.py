"""Prepare/test/freeze ONE approved B1; preserve R2/V03 priority, never retry."""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded, exclusive_file
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import authority as a, b1_authority as b
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import ROOTS as OLD_ROOTS, TESTS as OLD_TESTS
from tools.okx_overnight.a1_meter import process_io
from tools.run_okx_nonbook_t1_20261112 import OUTPUT, S1, IMAGE, IDENTITY, POLICY, LEASES

TESTS = [*OLD_TESTS, 'tests.test_okx_overnight_b1']
ROOTS = [*OLD_ROOTS, 'tools/okx_overnight/b1_control.py', 'tools/okx_overnight/b1_worker.py',
         'tests/test_okx_overnight_b1.py', *['collectors/okx/liquidity_pilot/'+name+'.py'
            for name in ('liquidity', 'liquidity_parquet', 'reader_candidate')]]
NAME = 'primus-hmd-okx-n-20261113-n01-b1'
UNIT = 'primus-hmd-okx-n01-b1-queue-20261113'
VROOT = a.RUNTIME/'state/okx_historical/phase_venue_compat'
PREDECESSORS = (
    ('primus-hmd-okx-venue-v02r2-20261113-v1', VROOT/'20261113-v02-v1/recovery-r2',
     'a43dd9d5fab858dba0e77baf6ee12f9645e65e50a94d88815b097841b6b1dacc'),
    ('primus-hmd-okx-venue-v03-20261113-v1', VROOT/'20261113-v03-v1',
     '550fb0fd663f2de2194f1b40af576ffde8fd265b23c07053c90aafef9b7c862d'))


def inspect(name):
    return json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', name], text=True, timeout=20))[0]


def settled():
    """No race through the R2→V03 lease gap: BOTH actual terminal receipts."""
    result = []
    for name, root, source_pin in PREDECESSORS:
        doc = inspect(name); state = doc['State']
        require(doc['Image'] == IMAGE and doc['RestartCount'] == 0
            and not any(state[k] for k in ('OOMKilled', 'Dead', 'Paused', 'Restarting', 'Error')),
            'B1_PREDECESSOR_IDENTITY_OR_OOM')
        reg = json.loads((root/'registration.json').read_bytes())
        require(sha(root/'source.zip') == reg['source_zip_sha256'] == source_pin,
            'B1_PREDECESSOR_FROZEN_SOURCE')
        if state['Running']: return None
        require(state['Status'] == 'exited' and state['ExitCode'] in (0, 1)
            and (root/'result.json').is_file(), 'B1_PREDECESSOR_TERMINAL_RECEIPT')
        terminal = json.loads((root/'result.json').read_bytes())
        allowed = {'V02R2_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE', 'V02R2_STOPPED_RETAIN_ALL'} if 'v02' in name else {
            'STOPPED_RETAIN_ALL', 'V03_PRIVATE_CANDIDATES_COMPLETE'}
        require(terminal['status'] in allowed and terminal.get('consumer_released') is False
            and terminal.get('raw_deleted') == 0, 'B1_PREDECESSOR_STOP_DISPOSITION')
        result.append(dict(name=name, container_id=doc['Id'], exit_code=state['ExitCode'],
            source_zip_sha256=source_pin, result_sha256=sha(root/'result.json'), status=terminal['status']))
    return result


def preflight():
    require(os.getuid() == 1000 and Path.cwd().resolve() == a.REPO, 'B1_BOBBY_EXACT_CHECKOUT')
    require(subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() == 'feat/option-ingestion',
        'B1_EXACT_BRANCH')
    facts = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-I', '-B',
        '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=20))
    require(facts['status'] == 'ACTIVE_BINDINGS_VERIFIED' and sha(IDENTITY) == b.IDENTITY_SHA
        and sha('/etc/primus-hmd-volume/policy.json') == POLICY
        and sha(a.RUNTIME/'storage/_primus_metadata/release_manifest.json') == b.MANIFEST
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == b.BOOT, 'B1_HOST_PIN_GUARD')
    require(monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json', time.time())['healthy'], 'B1_FRESH_MONITOR')
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024 >= 8*b.GIB,
        'B1_HOST_MEMORY_ADMISSION')
    # Reserve ALL remaining approved output, not just the next file.
    for path, reserve in ((OUTPUT, 305*b.GIB+48*b.GIB-b.OUTPUT_DEBIT), (a.RUNTIME/'logs', 105*b.GIB+2*1024**2)):
        st = os.statvfs(path)
        require(st.f_bavail*st.f_frsize >= reserve and st.f_favail >= 100000, 'B1_DISK_AFTER_RESERVATIONS')
    return facts


def locks_free():
    with ExitStack() as stack:
        for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES):
            handle = stack.enter_context(open(path, 'r+')); fcntl.flock(handle, fcntl.LOCK_EX|fcntl.LOCK_NB)


def bootstrap(module, source='/n/n01-b1-source.zip', target='/tmp/source'):
    # Pin supplied separately by caller; names/expansion checked BEFORE extract.
    return ("import hashlib,os,sys,zipfile,runpy;from pathlib import Path;"
        f"p=Path({source!r});assert hashlib.sha256(p.read_bytes()).hexdigest()==SOURCE_SHA;"
        "z=zipfile.ZipFile(p);n=z.namelist();assert len(n)==len(set(n));"
        "assert all(not Path(v).is_absolute() and '..' not in Path(v).parts and '\\\\' not in v for v in n);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        f"z.extractall({target!r});os.chdir({target!r});sys.path.insert(0,{target!r});"
        f"runpy.run_module({module!r},run_name='__main__')")


def fixture_main(tests=None, label='B1'):
    import unittest
    import signal
    from tools.okx_overnight.a1_meter import process_io
    # Legacy offline fixtures import these three aliases dynamically. Freeze
    # their actual files explicitly; never fall back to the mutable checkout.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'collectors/okx/liquidity_pilot'))
    # Three old launcher *fixture* methods hash their SOURCES from a fixed
    # host REPO. Relocate ONLY those in-process test inputs to this frozen
    # tree; no source bind, production authority/path or test assertion changes.
    from tools import resume_okx_nonbook_t1_r3_20261112 as r3
    from tools import resume_okx_nonbook_t1_r4_20261112 as r4
    from unittest.mock import patch
    signal.alarm(120)
    resource.setrlimit(resource.RLIMIT_CPU, (200, 210))
    with patch.object(r3, 'REPO', Path(__file__).resolve().parents[2]), \
            patch.object(r4, 'REPO', Path(__file__).resolve().parents[2]):
        result = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames(TESTS if tests is None else tests))
    usage = resource.getrusage(resource.RUSAGE_SELF)
    summary = dict(status=label+'_FIXTURES', tests=result.testsRun, failures=len(result.failures),
        errors=len(result.errors), skipped=len(result.skipped), cpu_seconds=usage.ru_utime+usage.ru_stime,
        rchar=process_io()['rchar'], peak_rss_kib=usage.ru_maxrss)
    print(label+'_FIXTURE_MEASUREMENT '+json.dumps(summary), flush=True)
    require(summary['rchar'] <= b.GIB and summary['cpu_seconds'] < 200, 'B1_PREP_TEST_RESOURCE_CAP')
    sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)


def prepare():
    require(os.environ.get(b.APPROVAL) == 'approved' and not (a.RUN/'n01-b1-queue.json').exists()
        and not (a.RUN/'n01-b1-registration.json').exists(), 'B1_OWNER_APPROVAL_ONE_QUEUE')
    preflight(); require(time.time() < b.LATEST-900, 'B1_ADMISSION_EXPIRED')
    old_doc = inspect(b.OLD_CID)
    review = b.review_terminal(OUTPUT, a.RUN, old_doc, image=IMAGE)
    files = closure(a.REPO, ROOTS); raw, pins = pack(files); digest = hashlib.sha256(raw).hexdigest()
    prior_meters = []
    previous = sorted(a.RUN.glob('n01-b1-preparation*'))
    require(len(previous) < 3, 'B1_FINITE_PREPARATION_ATTEMPTS')
    for directory in previous:
        for p in directory.glob('*.json'):
            outcome = json.loads(p.read_bytes())
            lines = [line.split('B1_FIXTURE_MEASUREMENT ',1)[1] for line in outcome['stdout'].splitlines()
                if line.startswith('B1_FIXTURE_MEASUREMENT ')]
            require(len(lines) == 1, 'B1_FAILED_TEST_ACCOUNTING_REQUIRED')
            prior_meters.append(json.loads(lines[0]))
    prior_cpu = sum(m['cpu_seconds']+5 for m in prior_meters)
    prior_read = sum(m['rchar'] for m in prior_meters)
    require(prior_cpu+500 < 1000 and prior_read+512*1024**2 < b.GIB, 'B1_NO_PREPARATION_RESET')
    prep = a.RUN/('n01-b1-preparation' if not previous else 'n01-b1-preparation-r'+str(len(previous)+1))
    prep.mkdir(exist_ok=False)
    exclusive_file(prep/'source.zip', raw)
    results = {}
    code = 'SOURCE_SHA='+repr(digest)+';'+bootstrap('tools.okx_overnight.b1_control', str(prep/'source.zip'), str(prep/'host-source'))
    # fixture entry is chosen by the frozen module, never a mutable source bind.
    code = code.replace("runpy.run_module('tools.okx_overnight.b1_control',run_name='__main__')",
        'from tools.okx_overnight.b1_control import fixture_main;fixture_main()')
    host = ['/usr/local/bin/primus-build', '--wait', '--', '/home/bobby/pool_alpha/.venv/bin/python', '-I', '-B', '-c', code]
    image_code = code.replace(str(prep/'source.zip'), '/source.zip').replace(str(prep/'host-source'), '/tmp/source')
    image = ['/usr/local/bin/primus-build', '--wait', '--', 'sudo', '-n', 'docker', 'run', '--rm', '--pull', 'never',
        '--network', 'none', '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
        '--cgroup-parent', 'primus-build.slice', '--cpus', '2', '--memory', '2g', '--memory-swap', '2g',
        '--pids-limit', '128', '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,size=128m',
        '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1',
        '--mount', f'type=bind,src={prep}/source.zip,dst=/source.zip,readonly',
        '--entrypoint', 'python', IMAGE, '-I', '-B', '-c', image_code]
    for name, argv in (('host', host), ('existing_image', image)):
        tested = subprocess.run(argv, text=True, capture_output=True, timeout=300)
        result = dict(returncode=tested.returncode, stdout=tested.stdout, stderr=tested.stderr)
        exclusive_file(prep/(name+'.json'), encoded(result))
        print(tested.stdout, end=''); print(tested.stderr, end='', file=sys.stderr)
        tested.check_returncode(); results[name] = result
    require(closure(a.REPO, ROOTS) == files, 'B1_MATCHING_TESTED_SOURCE_CHANGED')
    # 1000CPU /1GiBread charged irrespective of lower measured preparation.
    meters = [json.loads(next(line.split('B1_FIXTURE_MEASUREMENT ', 1)[1] for line in r['stdout'].splitlines()
        if line.startswith('B1_FIXTURE_MEASUREMENT '))) for r in results.values()]
    child = resource.getrusage(resource.RUSAGE_CHILDREN); own = resource.getrusage(resource.RUSAGE_SELF)
    prep_cpu = prior_cpu+own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime+meters[1]['cpu_seconds']+120
    prep_read = prior_read+sum(m['rchar'] for m in meters)+64*1024**2
    require(prep_cpu < 1000 and prep_read < b.GIB, 'B1_PREPARATION_RESERVE_EXCEEDED')
    exclusive_file(a.RUN/'n01-b1-source.zip', raw)
    exclusive_file(a.RUN/'n01-b1-old-terminal.json', encoded(old_doc))
    queue = dict(status='ONE_OWNER_APPROVED_B1_FROZEN_QUEUE', owner_reply='Duyệt nhé',
        proposal_sha256=b.PROPOSAL, source_zip_sha256=digest, source_sha256=pins,
        terminal_review=review, old_terminal_sha256=sha(a.RUN/'n01-b1-old-terminal.json'),
        tests=results, measured_preparation_cpu_upper=prep_cpu, measured_preparation_read_upper=prep_read,
        conservative_cpu_debit=b.CPU_DEBIT, conservative_read_debit=b.READ_DEBIT,
        queued_epoch=time.time(), latest_epoch=b.LATEST,
        head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        no_head_dependency_after_freeze=True, raw_deleted=0, consumer_released=False)
    exclusive_file(a.RUN/'n01-b1-queue.json', encoded(queue))
    # The controller itself is frozen; queue has no GET and holds no writer lock.
    code = ('import sys;sys.path.insert(0,'+repr(str(a.RUN/'n01-b1-source.zip'))+');'
        'from tools.okx_overnight.b1_control import queue_main;queue_main()')
    argv = ['sudo', '-n', 'systemd-run', '--unit', UNIT, '--uid', 'bobby', '--gid', 'bobby',
        '--working-directory', str(a.REPO), '--property', 'Slice=primus-build.slice',
        '--property', 'CPUQuota=25%', '--property', 'MemoryMax=512M', '--property', 'MemorySwapMax=0',
        '--property', 'TasksMax=128', '--property', 'Restart=no', '--property', 'RuntimeMaxSec=50000',
        '--setenv', 'PYTHONDONTWRITEBYTECODE=1', '/usr/bin/python3', '-I', '-B', '-c', code]
    launched = subprocess.run(argv, text=True, capture_output=True, timeout=30)
    exclusive_file(a.RUN/'n01-b1-queue-launch.json', encoded(dict(returncode=launched.returncode,
        stdout=launched.stdout, stderr=launched.stderr)))
    launched.check_returncode()
    print('B1_FROZEN_QUEUE_INSTALLED_NO_IMPLICIT_RETRY', flush=True)


def docker_argv(digest):
    code = 'SOURCE_SHA='+repr(digest)+';'+bootstrap('tools.okx_overnight.b1_worker')
    argv = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', NAME, '--restart', 'no',
        '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '2',
        '--memory', '2g', '--memory-swap', '2g', '--pids-limit', '128', '--user', '1000:1000',
        '--tmpfs', '/tmp:rw,nosuid,size=128m', '--log-opt', 'max-size=1m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'OMP_NUM_THREADS=1']
    mounts = [(OUTPUT, '/output', False), (a.RUN, '/n', False), (S1, '/s1', True),
        (a.RUNTIME/'storage/_primus_metadata', '/canonical', True),
        (a.RUNTIME/'state/monitoring', '/monitor', True), (a.RUNTIME/'logs', '/local-check', True),
        (IDENTITY, '/identity.json', True), (Path('/etc/primus-hmd-volume/policy.json'), '/policy.json', True)]
    mounts += [(p, '/lease'+str(i), False) for i,p in enumerate((a.RUNTIME/'state/locks/maintenance__single_heavy.lock', *LEASES))]
    for source, target, ro in mounts:
        argv += ['--mount', f'type=bind,src={source},dst={target}'+(',readonly' if ro else '')]
    return argv+['--entrypoint', 'python', IMAGE, '-I', '-B', '-c', code]


def queue_main():
    try:
        queue = json.loads((a.RUN/'n01-b1-queue.json').read_bytes()); digest = queue['source_zip_sha256']
        require(sha(a.RUN/'n01-b1-source.zip') == digest, 'B1_FROZEN_QUEUE_SOURCE')
        while True:
            require(time.time() <= b.LATEST-900, 'B1_FINITE_QUEUE_ADMISSION_EXPIRED')
            previous = settled()
            if previous is not None:
                try: locks_free(); break
                except BlockingIOError: pass
            atomic_json(a.RUN/'n01-b1-queue-progress.json', dict(status='WAIT_PREDECESSORS_AND_FIVE_LEASES', at_epoch=time.time()))
            time.sleep(30)
        facts = preflight()
        old = b.review_terminal(OUTPUT, a.RUN, inspect(b.OLD_CID), image=IMAGE)
        require(old == queue['terminal_review'], 'B1_TERMINAL_CHANGED_IN_QUEUE')
        prep_cpu = queue['measured_preparation_cpu_upper']+time.process_time()
        prep_reads = queue['measured_preparation_read_upper']+process_io()['rchar']
        amended = b.amendment(time.time(), cpu_debit=30511+max(1000, math.ceil(prep_cpu)),
            read_debit=b.READ_DEBIT+max(0, prep_reads-b.GIB))
        exclusive_file(a.RUN/'n01-b1-amendment.json', encoded(amended))
        reg = dict(status='OWNER_APPROVED_ONE_B1_CAPTURE', amendment=amended,
            amendment_sha256=sha(a.RUN/'n01-b1-amendment.json'), source_zip_sha256=digest,
            source_sha256=queue['source_sha256'], terminal_review=old,
            old_terminal_sha256=queue['old_terminal_sha256'], image=IMAGE,
            manifest_sha256=b.MANIFEST, policy_sha256=POLICY, output_device=OUTPUT.stat().st_dev,
            queue_sha256=sha(a.RUN/'n01-b1-queue.json'), predecessors=previous, host=facts,
            consumer_released=False, raw_deleted=0)
        exclusive_file(a.RUN/'n01-b1-registration.json', encoded(reg))
        launched = subprocess.run(docker_argv(digest), text=True, capture_output=True, timeout=30)
        exclusive_file(a.RUN/'n01-b1-launch.json', encoded(dict(returncode=launched.returncode,
            stdout=launched.stdout, stderr=launched.stderr)))
        launched.check_returncode(); cid = launched.stdout.strip(); doc = inspect(cid)
        h = doc['HostConfig']
        require(doc['Image'] == IMAGE and h['NanoCpus'] == 2*10**9 and h['Memory'] == h['MemorySwap'] == 2*b.GIB
            and h['PidsLimit'] == 128 and h['ReadonlyRootfs'] and h['RestartPolicy']['Name'] == 'no'
            and h['CapDrop'] == ['ALL'] and 'no-new-privileges' in h['SecurityOpt']
            and doc['Config']['User'] == '1000:1000', 'B1_ACTUAL_CONTAINER_CAPS')
        exclusive_file(a.RUN/'n01-b1-container.json', encoded(dict(container_id=cid, name=NAME,
            source_zip_sha256=digest, resources_verified=True, deadline_epoch=amended['deadline_epoch'])))
        print(json.dumps(dict(status='B1_LAUNCHED_NOT_ACCEPTED', container_id=cid,
            deadline_epoch=amended['deadline_epoch'])), flush=True)
    except BaseException as exc:
        exclusive_file(a.RUN/'n01-b1-controller-failure.json', encoded(dict(status='B1_CONTROLLER_STOPPED_NO_RETRY',
            error_type=type(exc).__name__, reason=str(exc)[:240], at_epoch=time.time())))
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true'); mode.add_argument('--run-approved', action='store_true')
    args = parser.parse_args()
    if args.check:
        print(json.dumps(dict(status='READ_ONLY', host=preflight(), predecessors=settled(),
            registered=(a.RUN/'n01-b1-registration.json').exists(), runtime_writes=0)))
    else: prepare()


if __name__ == '__main__': main()
