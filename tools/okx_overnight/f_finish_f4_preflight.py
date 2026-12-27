"""Fixed PREP8 offline fixtures/current public tails; NEVER an F4 updater.

Original F authority plus this exact existing PREP reservation are required.
No reservation creation, GET, writable canonical mount, CAS, install or timer.
Use ordinary primus-build slot for the WHOLE container lifecycle. Source and
configuration are recorded separately; failed receipts are never overwritten.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time

from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight import f_finish_f4_readiness as readiness
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot

REPO = Path('/srv/primus/src/historical-market-data')
BULK = Path('/mnt/primus_market_data_01/primus/historical-market-data')
ROOT = BULK/'state/okx_historical/phase_f_finish/20261115-F-v1'
PREP = ROOT/'f4-prep8-admission-20261117'
PREDECESSOR = BULK/'state/okx_historical/phase_f_finish/20261117-F3Y-v1'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
TOKEN = '73a10c968fc20042d3b291b36a53c6e4099f28f840e9070463b9d2bf6f0ef07c'
DEADLINE = 1794938376.966086
CLASSES = (
    'tests.test_okx_finish_f4_acceptance_native.NativeAcceptanceTests',
    'tests.test_okx_finish_f4_venue_group_native.NativeGroupTests',
    'tests.test_okx_finish_f4_public_native.NativePublicTailTests',
    'tests.test_okx_finish_f4_canonical_native.NativeCanonicalTailTests',
    'tests.test_okx_finish_f4_venue_candidate_native.NativeCandidateChainTests',
    'tests.test_okx_finish_f4_core_bridge_native.NativeCoreBridgeTests',
    'tests.test_okx_finish_f4_core_acceptance_native.NativeCoreAcceptanceTests',
    'tests.test_okx_finish_f4_nitro_native',
    'tests.test_okx_finish_f4_trades_native.NativeTradesBridgeTests',
    'tests.test_okx_finish_f4_readiness_native.NativeReadinessTests')
MIB, GIB = 1024**2, 1024**3


def optional_peak(cgroup):
    """Kernel-dependent counter: report absence, never fabricate a peak."""
    path = Path(cgroup)/'memory.peak'
    try:value = int(path.read_text())
    except FileNotFoundError:return None, 'UNAVAILABLE_NOT_INVENTED'
    require(value >= 0, 'F4_PREP8_NONNEGATIVE_ACTUAL_MEMORY_PEAK')
    return value, 'MEASURED'


def inside(mode, source_pin, deadline):
    """Invoked only by the frozen source bootstrap in actual offline container."""
    import signal
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup, process_io
    require(mode in {'fixtures', 'inputs'} and deadline == DEADLINE,
        'F4_PREP8_FIXED_MODE_AND_DEADLINE')
    started = time.monotonic();signal.alarm(150 if mode == 'fixtures' else 300)
    resource.setrlimit(resource.RLIMIT_CPU, (110, 115) if mode == 'fixtures' else (190, 195))
    kernel = kernel_facts(source_pin)
    require(kernel['uid'] == kernel['euid'] == 1000 and kernel['root_readonly'] is True
        and kernel['no_new_privileges'] == '1' and kernel['interfaces'] == ['lo']
        and all(kernel[key] == '0000000000000000' for key in (
            'capabilities_effective', 'capabilities_permitted', 'capabilities_bounding'))
        and kernel['cgroup'] == dict(**{'cpu.max': '100000 100000',
            'memory.max': str(2*GIB), 'memory.swap.max': '0', 'pids.max': '128'}, oom_kill=0),
        'F4_PREP8_ACTUAL_OFFLINE_NATIVE_PROFILE')
    cg = own_cgroup();logical = dict(read_bytes=0, decode_bytes=0)
    def usage():
        cpu = int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        peak, peak_status = optional_peak(cg)
        return dict(read_charged_bytes=max(logical['read_bytes'], process_io()['rchar'])
            + logical['decode_bytes'], logical=dict(logical), cgroup_cpu_seconds=cpu,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            cgroup_memory_current_bytes=int((cg/'memory.current').read_text()),
            cgroup_memory_peak_bytes=peak, cgroup_memory_peak_status=peak_status)
    def guard():
        require(time.time() < deadline-60 and time.monotonic()-started < 280,
            'F4_PREP8_FIXED_WALL_NO_RENEWAL')
        facts = usage()
        require(facts['cgroup_cpu_seconds'] < 180 and facts['read_charged_bytes'] <= 3*GIB,
            'F4_PREP8_INCLUSIVE_NATIVE_READ_CPU_CAP')
        require(dict(v.split() for v in (cg/'memory.events').read_text().splitlines())['oom_kill'] == '0',
            'F4_PREP8_NO_OOM_AUTORETRY')
    def charge(key, value):
        require(key in logical and type(value) is int and value >= 0,
            'F4_PREP8_ORIGINAL_READ_AND_DECODE_METER')
        logical[key] += value;guard()
    failure = None;payload = None
    try:
        guard()
        if mode == 'fixtures':
            import unittest
            result = unittest.TextTestRunner(verbosity=2).run(
                unittest.defaultTestLoader.loadTestsFromNames(CLASSES))
            payload = dict(tests_run=result.testsRun, failures=len(result.failures),
                errors=len(result.errors), skips=len(result.skipped))
            require(result.wasSuccessful() and not result.skipped, 'F4_PREP8_MATCHING_NATIVE_FIXTURES')
        else:
            import pyarrow, duckdb, pandas
            root = Path('/canonical');require(os.statvfs(root).f_flag & os.ST_RDONLY,
                'F4_PREP8_CANONICAL_IS_ACTUALLY_READONLY')
            entries, descriptors = readiness.release_manifest(root, guard=guard, charge=charge)
            now_ms = int(time.time()*1000)
            payload = readiness.venue_inputs(root, now_ms=now_ms, guard=guard, charge=charge,
                emit=lambda value: print('F4_PREP8_PROGRESS '+json.dumps(value, sort_keys=True), flush=True))
            payload.update(fixed_now_ms=now_ms, eligible_descriptor_ids=sorted(descriptors),
                core_rfq_nitro_frontiers_qualified=False,
                versions=dict(pyarrow=pyarrow.__version__, duckdb=duckdb.__version__, pandas=pandas.__version__))
        guard()
    except Exception as exc:
        failure = dict(type=type(exc).__name__, reason=str(exc)[:500])
    report = dict(status='F4_PREP8_OFFLINE_PASS_NOT_COMMISSIONING' if failure is None
        else 'F4_PREP8_OFFLINE_STOP_RETAINED', mode=mode, failure=failure, payload=payload,
        usage=usage(), kernel=kernel, wall_seconds=time.monotonic()-started,
        source_zip_sha256=source_pin, provider_requests=0, manifest_writes=0,
        market_data_worker=False, updater_commissioned=False)
    print('F4_PREP8_RESULT '+json.dumps(report, sort_keys=True, default=str), flush=True)
    return int(failure is not None)


def run(mode):
    require(mode in {'fixtures', 'fixtures-r1', 'inputs'} and os.getuid() == 1000 and REPO.resolve() == REPO,
        'F4_PREP8_EXACT_OWNER_SOURCE_AND_MODE')
    folder = mode;mode = 'fixtures' if mode == 'fixtures-r1' else mode
    resource.setrlimit(resource.RLIMIT_CPU, (35, 40))
    authority = json.loads((PREP/'authority.json').read_bytes())
    require(authority['token'] == TOKEN and authority['deadline_epoch'] == DEADLINE
        and time.time() < DEADLINE-420 and authority['budget'] == dict(cpu_millis=600000,
            read_bytes=4*GIB, output_bytes=32*MIB, requests=0, response_bytes=0),
        'F4_PREP8_EXISTING_FINITE_AUTHORITY_NOT_NEW_QUOTA')
    with sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=ro', uri=True) as db:
        row = db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?', (TOKEN,)).fetchone()
        binding = db.execute('SELECT binding FROM meta WHERE id=1').fetchone()[0]
        ledger = finite.status(db, binding=binding, now_ms=int(time.time()*1000))
    require(row[:3] == ('F4', 'PREP', 'PENDING') and json.loads(row[3]) == authority['budget'],
        'F4_PREP8_SAME_ORIGINAL_PENDING_PREP')
    whole_caps = dict(cpu_millis=316000000, read_bytes=5891621388288,
        output_bytes=304942678016, requests=4000, response_bytes=16*GIB)
    whole = {key: authority['whole_f_before'][key]+ledger['charged'][key]
        -authority['original_ledger_before'][key] for key in whole_caps}
    require(ledger['pending'] == 1 and ledger['stop_reason'] is None
        and all(0 <= whole[key] <= limit for key, limit in whole_caps.items())
        and ledger['per_stage']['F4']['cpu_millis'] <= 15000000,
        'F4_PREP8_ORIGINAL_AND_AMENDED_WHOLE_F_INCLUSIVE_FIT')
    admission = normal_slot();host = host_admission(bulk=ROOT, local=Path('/srv/primus/historical-market-data/logs'))
    if folder == 'fixtures-r1':
        prior = json.loads((PREP/'fixtures/result.json').read_bytes())
        prior_inspect = json.loads((PREP/'fixtures/inspect.json').read_bytes())
        prior_log = (PREP/'fixtures/output.log').read_text()
        require(prior['status'] == 'F4_PREP8_STOP_RETAINED'
            and prior['report'] is None and not prior_inspect['State']['Running']
            and prior_inspect['State']['ExitCode'] == 1 and not prior_inspect['State']['OOMKilled']
            and prior_inspect['RestartCount'] == 0 and 'FileNotFoundError' in prior_log
            and '/sys/fs/cgroup/memory.peak' in prior_log,
            'F4_PREP8_ONLY_EXPLICIT_RETAINED_OPTIONAL_COUNTER_FIXTURE_CORRECTION')
    if mode == 'inputs':
        fixture = json.loads((PREP/'fixtures-r1/result.json').read_bytes())
        require(fixture['failure'] is None and fixture['report']['payload']['tests_run'] >= 47
            and fixture['report']['status'] == 'F4_PREP8_OFFLINE_PASS_NOT_COMMISSIONING',
            'F4_PREP8_REAL_READ_ONLY_AFTER_MATCHING_NATIVE_PASS')
    out = PREP/folder;require(not out.exists(), 'F4_PREP8_NO_AUTOMATIC_RETRY_OR_OVERWRITE')
    roots = [name.rsplit('.', 1)[0] if not name.endswith('_native') else name for name in CLASSES]
    files = closure(REPO, ['tools/okx_overnight/f_finish_f4_preflight.py',
        *(name.replace('.', '/')+'.py' for name in roots)])
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True, cwd=REPO).strip()
    for name, raw in files.items():
        committed = subprocess.check_output(['git', 'show', head+':'+name], cwd=REPO, timeout=10)
        require(committed == raw, 'F4_PREP8_ALL_FROZEN_MEMBERS_MATCH_COMMITTED_SOURCE')
    raw, pins = pack(files);source_pin = hashlib.sha256(raw).hexdigest()
    if mode == 'inputs':require(source_pin == fixture['source_zip_sha256'], 'F4_PREP8_SAME_TESTED_SOURCE')
    out.mkdir(mode=0o700);exclusive_bytes(out/'source.zip', raw)
    charged = []
    predecessor = readiness.predecessor(PREDECESSOR, guard=lambda: require(time.time()<DEADLINE-60,
        'F4_PREP8_FIXED_PREDECESSOR_CLOCK'), charge=lambda key, value: charged.append((key, value)))
    code = ("import hashlib,io,os,sys,zipfile;from pathlib import Path;"
        f"raw=Path('/source.zip').read_bytes();assert hashlib.sha256(raw).hexdigest()=={source_pin!r};"
        "z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();assert len(names)==len(set(names));"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.f_finish_f4_preflight import inside;"
        f"sys.exit(inside({mode!r},{source_pin!r},{DEADLINE!r}))")
    argv = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name',
        'primus-hmd-f4-prep8-'+folder+'-20261117', '--restart', 'no', '--read-only', '--network', 'none',
        '--ipc', 'private', '--cgroup-parent', 'primus-build.slice', '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges', '--cpus', '1', '--memory', '2g', '--memory-swap', '2g',
        '--pids-limit', '128', '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,noexec,size=128m',
        '--log-opt', 'max-size=4m', '--log-opt', 'max-file=1', '-e', 'PYTHONDONTWRITEBYTECODE=1',
        '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1',
        '--mount', 'type=bind,src='+str(out/'source.zip')+',dst=/source.zip,readonly']
    if mode == 'inputs':argv += ['--mount', 'type=bind,src='+str(BULK/'storage')+',dst=/canonical,readonly']
    argv += ['--entrypoint', 'python', IMAGE, '-I', '-B', '-c', code]
    exclusive_json(out/'config.json', dict(source_commit=head, source_sha256=pins,
        source_zip_sha256=source_pin, parent_token=TOKEN, deadline_epoch=DEADLINE,
        predecessor=predecessor, predecessor_charges=charged, command=argv,
        normal_slot=admission, host=host, whole_f_inclusive=whole, no_market_data_worker=True))
    actual = None;cid = None;failure = None;report = None;log = b'';started = time.monotonic()
    try:
        cid = subprocess.check_output(argv, text=True, timeout=20).strip()
        exclusive_json(out/'launch.json', dict(container_id=cid, started_epoch=time.time()))
        while True:
            actual = json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', cid], timeout=10))[0]
            if not actual['State']['Running']:break
            require(time.monotonic()-started < (170 if mode == 'fixtures' else 320)
                and time.time() < DEADLINE-60, 'F4_PREP8_OUTER_FINITE_WATCHDOG')
            time.sleep(2)
        log = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=10)
        reports = [json.loads(v.split(b' ', 1)[1]) for v in log.splitlines() if v.startswith(b'F4_PREP8_RESULT ')]
        require(len(reports) == 1 and len(log) < 4*MIB, 'F4_PREP8_EXACT_BOUNDED_RESULT')
        report = reports[0];s = actual['State'];h = actual['HostConfig']
        require(actual['Id'] == cid and actual['Image'] == IMAGE and actual['RestartCount'] == 0
            and s['Status'] == 'exited' and s['Pid'] == 0 and s['ExitCode'] == 0
            and not s['OOMKilled'] and not s['Error'], 'F4_PREP8_ACTUAL_TERMINAL_EXIT0_NOOOM')
        require(h['Memory'] == h['MemorySwap'] == 2*GIB and h['NanoCpus'] == 1000000000
            and h['NetworkMode'] == 'none' and h['ReadonlyRootfs'] and h['PidsLimit'] == 128
            and h['CgroupParent'] == 'primus-build.slice' and h['CapDrop'] == ['ALL']
            and h['SecurityOpt'] == ['no-new-privileges'] and h['RestartPolicy']['Name'] == 'no'
            and actual['Config']['User'] == '1000:1000', 'F4_PREP8_ACTUAL_HOST_PROFILE')
        expected = {'/source.zip': str(out/'source.zip')}
        if mode == 'inputs':expected['/canonical'] = str(BULK/'storage')
        require(len(actual['Mounts']) == len(expected) and all(
            v['Destination'] in expected and v['Source'] == expected[v['Destination']] and not v['RW']
            for v in actual['Mounts']), 'F4_PREP8_ACTUAL_EXACT_READONLY_MOUNTS')
        require(report['status'] == 'F4_PREP8_OFFLINE_PASS_NOT_COMMISSIONING'
            and report['source_zip_sha256'] == source_pin, 'F4_PREP8_MATCHING_SUCCESS_REPORT')
        require(all(hashlib.sha256((REPO/name).read_bytes()).hexdigest() == pin for name, pin in pins.items()),
            'F4_PREP8_CHECKOUT_STILL_MATCHES_TESTED_SOURCE')
    except BaseException as exc:
        failure = dict(type=type(exc).__name__, reason=str(exc)[:500])
        if cid:
            actual = json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', cid], timeout=10))[0]
            if actual['State']['Running']:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '5', cid], timeout=15, check=False)
            log = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=10)
            actual = json.loads(subprocess.check_output(['sudo', '-n', 'docker', 'inspect', cid], timeout=10))[0]
    exclusive_bytes(out/'output.log', log);exclusive_json(out/'inspect.json', actual)
    result = dict(status='F4_PREP8_READONLY_PASS_NOT_COMMISSIONING' if failure is None else 'F4_PREP8_STOP_RETAINED',
        failure=failure, container_id=cid, source_zip_sha256=source_pin, source_members=len(pins),
        report=report, elapsed_seconds=time.monotonic()-started, provider_requests=0,
        manifest_writes=0, updater_commissioned=False)
    exclusive_json(out/'result.json', result)
    print(json.dumps({k: v for k, v in result.items() if k != 'report'}, sort_keys=True), flush=True)
    return int(failure is not None)


if __name__ == '__main__':
    require(len(sys.argv) == 2, 'F4_PREP8_EXPLICIT_MODE_REQUIRED')
    sys.exit(run(sys.argv[1]))
