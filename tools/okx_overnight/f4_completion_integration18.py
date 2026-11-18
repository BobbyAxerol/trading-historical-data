"""Original F4 PREP: fresh offline integration, zero market worker starts.

Freeze committed sources/config separately, use the ordinary shared build
slot, retain exact container/kernel/terminal evidence. No canonical mount,
API, market reservation, publication, environment install or timer activation.
"""
import ast
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys
import time
import zipfile

from tools.okx_overnight import f_finish_activation as activation, f_finish_budget as finite
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot

REPO = Path('/srv/primus/src/historical-market-data')
ROOT = activation.RUN/'f4-completion-integration-20261118-v1'
TOKEN = 'b226823dac0421d723acf6d3038c88bfb1ddaeade4e7adac1579c86909dbcadc'
DEADLINE = 1794996453.1863964
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MODULE = 'tools/okx_overnight/f4_completion_integration18.py'
DOC = 'OKX_F4_COMPLETION_INTEGRATION_20261118.md'
NEW = ('tests.test_okx_finish_f4_worker', 'tests.test_okx_finish_f4_controller',
    'tests.test_okx_finish_f4_whole_fit', 'tests.test_okx_finish_f4_operations',
    'tests.test_okx_finish_f4_schedule', 'tests.test_okx_f4_completion_integration18')
GIB, MIB = 1024**3, 1024**2


def sha(raw):return hashlib.sha256(raw).hexdigest()


def read(path, maximum=4*MIB):
    path = Path(path)
    assert path.resolve() == path and path.is_file() and 0 < path.stat().st_size <= maximum
    with path.open('rb') as stream:raw = stream.read(maximum+1)
    assert len(raw) <= maximum
    return raw


def call(argv, timeout=20):return subprocess.check_output(argv, timeout=timeout)


def authority():
    value = json.loads(read(ROOT/'authority.json'))
    assert value['token'] == TOKEN and value['deadline_epoch'] == DEADLINE
    assert time.time() < DEADLINE-180 and value['max_native_fixture_starts'] == 3
    assert value['budget'] == finite.costs(cpu_millis=240000,
        read_bytes=2*GIB, output_bytes=128*MIB)
    assert value['market_worker_starts'] == value['provider_requests'] == 0
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=ro', uri=True) as db:
        row = db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?', (TOKEN,)).fetchone()
        ledger = finite.status(db, binding=value['binding'], now_ms=int(time.time()*1000))
    assert row[:3] == ('F4', 'PREP', 'PENDING') and json.loads(row[3]) == value['budget']
    assert ledger['pending'] == 1 and ledger['stop_reason'] is None
    whole = {key:value['whole_amended_before'][key]+ledger['charged'][key]
        -value['original_ledger_before']['charged'][key] for key in value['whole_caps']}
    assert all(whole[key] <= cap for key, cap in value['whole_caps'].items())
    assert ledger['per_stage']['F4']['cpu_millis'] <= 15000000
    return value


def bootstrap(pin, params):
    return ('import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();'
        'assert len(names)==len(set(names)) and sum(i.file_size for i in z.infolist())<=4194304;'
        'assert all(not Path(n).is_absolute() and ".." not in Path(n).parts and "\\\\" not in n for n in names);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f4_completion_integration18 import inside;'
        f'sys.exit(inside({pin!r},{params!r}))')


def freeze():
    resource.setrlimit(resource.RLIMIT_CPU, (35, 40));authority()
    previous = json.loads(read(activation.RUN/'f4-whole-old-measure-20261118-v1/config.json'))
    old = previous['params']['classes']
    head = call(['git', 'rev-parse', 'HEAD']).decode().strip()
    # New helper closure is reviewed against committed source. Older frozen
    # roots use their committed bytes, never unrelated worktree modifications.
    extra = closure(REPO, [MODULE, *(name.replace('.', '/')+'.py' for name in NEW)])
    for name, raw in extra.items():
        assert call(['git', 'show', head+':'+name]) == raw, name
    files = {name:call(['git', 'show', head+':'+name])
        for name in sorted(set(previous['source_sha256']) | set(extra))}
    raw, members = pack(files);pin = sha(raw)
    counts = {name:sum(isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
        and child.name.startswith('test_') for node in ast.walk(ast.parse(files[name.replace('.', '/')+'.py']))
        if isinstance(node, ast.ClassDef) for child in node.body) for name in NEW}
    params = dict(classes=list(old)+list(NEW), expected_tests=200+sum(counts.values()),
        expected_new=counts, deadline_epoch=DEADLINE)
    argv = ['sudo', '-n', 'docker', 'create', '--pull', 'never', '--name',
        'primus-hmd-okx-f4-integration-20261118-v1', '--restart', 'no', '--read-only',
        '--network', 'none', '--ipc', 'private', '--cgroup-parent', 'primus-build.slice',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', '1',
        '--memory', str(2*GIB), '--memory-swap', str(2*GIB), '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,noexec,size=128m',
        '--log-opt', 'max-size=4m', '--log-opt', 'max-file=1',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=1',
        '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'MALLOC_ARENA_MAX=2',
        '--mount', 'type=bind,src='+str(ROOT/'source.zip')+',dst=/source.zip,readonly',
        '--entrypoint', 'python', IMAGE, '-I', '-B', '-c', bootstrap(pin, params)]
    exclusive_bytes(ROOT/'source.zip', raw)
    config = dict(source_commit=head, source_sha256=members, source_zip_sha256=pin,
        params=params, command=argv, parent_token=TOKEN, deadline_epoch=DEADLINE,
        native_cpu_hard=120, native_wall_hard=300, controller_cpu_hard=60,
        native_read_decode_bytes=1536*MIB, output_cap_bytes=128*MIB,
        temp_cap_bytes=128*MIB, provider_requests=0, market_worker_starts=0)
    exclusive_json(ROOT/'config.json', config)
    print(json.dumps(dict(source_commit=head, members=len(files), expected_tests=params['expected_tests'],
        source_zip_sha256=pin, config_sha256=sha(read(ROOT/'config.json')))))


def inside(pin, params):
    import unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup, process_io
    from tools.okx_overnight.f_finish_f4_rfq_preflight import optional_peak
    signal.alarm(300);resource.setrlimit(resource.RLIMIT_CPU, (115, 120))
    start = time.monotonic();kernel = kernel_facts(pin);cg = own_cgroup()
    assert params['deadline_epoch'] == DEADLINE and time.time() < DEADLINE-120
    assert kernel['uid'] == kernel['euid'] == 1000 and kernel['interfaces'] == ['lo']
    assert kernel['root_readonly'] and kernel['no_new_privileges'] == '1'
    assert all(kernel[key] == '0'*16 for key in (
        'capabilities_effective', 'capabilities_permitted', 'capabilities_bounding'))
    assert kernel['cgroup'] == dict(**{'cpu.max':'100000 100000', 'memory.max':str(2*GIB),
        'memory.swap.max':'0', 'pids.max':'128'}, oom_kill=0)
    loader = unittest.TestLoader();suite = loader.loadTestsFromNames(params['classes'])
    assert not loader.errors and suite.countTestCases() == params['expected_tests']
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    cpu = int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    reads = process_io()['rchar']+128*MIB
    peak, peak_status = optional_peak(cg)
    events = dict(line.split() for line in (cg/'memory.events').read_text().splitlines())
    passed = (result.wasSuccessful() and not result.skipped and cpu < 115
        and reads < 1536*MIB and events['oom_kill'] == '0' and time.time() < DEADLINE-60)
    report = dict(status='FRESH_OFFLINE_INTEGRATION_PASS_NOT_COMMISSIONING' if passed else 'STOP_RETAINED',
        tests_run=result.testsRun, failures=len(result.failures), errors=len(result.errors),
        skips=len(result.skipped), kernel=kernel, source_zip_sha256=pin,
        cpu_seconds=cpu, read_decode_bytes=reads, wall_seconds=time.monotonic()-start,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_memory_peak_bytes=peak, cgroup_memory_peak_status=peak_status,
        canonical_mounted=False, provider_requests=0, market_worker_starts=0,
        consumer_released=False, updater_commissioned=False)
    print('F4_INTEGRATION_RESULT '+json.dumps(report, sort_keys=True), flush=True)
    return int(not passed)


def run():
    normal_slot();resource.setrlimit(resource.RLIMIT_CPU, (55, 60))
    authority();config = json.loads(read(ROOT/'config.json'));raw = read(ROOT/'source.zip')
    card = call(['git', 'show', 'HEAD:'+DOC]).decode()
    assert sha(raw) == config['source_zip_sha256'] and sha(read(ROOT/'config.json')) in card
    assert config['source_zip_sha256'] in card and config['parent_token'] == TOKEN
    host_admission(bulk=ROOT, local=activation.RUNTIME/'logs');activation.host()
    intent = ROOT/'native-start-intent.json'
    exclusive_json(intent, dict(config_sha256=sha(read(ROOT/'config.json')), epoch=time.time()))
    cid = None;actual = None;report = None;failure = None;log = b'';start = time.monotonic()
    try:
        cid = call(config['command']).decode().strip();assert len(cid) == 64
        exclusive_json(ROOT/'launch.json', dict(container_id=cid, epoch=time.time()))
        call(['sudo', '-n', 'docker', 'start', cid])
        while True:
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
            if not actual['State']['Running']:break
            assert time.monotonic()-start < 320 and time.time() < DEADLINE-60
            time.sleep(2)
        log = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=15)
        assert len(log) < 4*MIB
        results = [json.loads(line.split(b' ', 1)[1]) for line in log.splitlines()
            if line.startswith(b'F4_INTEGRATION_RESULT ')]
        assert len(results) == 1;report = results[0];s = actual['State'];h = actual['HostConfig']
        assert actual['Id'] == cid and actual['Image'] == IMAGE and actual['RestartCount'] == 0
        assert s['Status'] == 'exited' and s['Pid'] == 0 and s['ExitCode'] == 0
        assert s['OOMKilled'] is False and not s['Error']
        assert h['ReadonlyRootfs'] and h['NetworkMode'] == 'none' and h['NanoCpus'] == 10**9
        assert h['Memory'] == h['MemorySwap'] == 2*GIB and h['PidsLimit'] == 128
        assert h['CapDrop'] == ['ALL'] and h['SecurityOpt'] == ['no-new-privileges']
        assert h['CgroupParent'] == 'primus-build.slice' and h['RestartPolicy']['Name'] == 'no'
        assert actual['Config']['User'] == '1000:1000' and len(actual['Mounts']) == 1
        assert actual['Mounts'][0]['Source'] == str(ROOT/'source.zip')
        assert actual['Mounts'][0]['Destination'] == '/source.zip' and not actual['Mounts'][0]['RW']
        assert report['status'] == 'FRESH_OFFLINE_INTEGRATION_PASS_NOT_COMMISSIONING'
        assert report['source_zip_sha256'] == config['source_zip_sha256']
        assert report['tests_run'] == config['params']['expected_tests']
    except BaseException as error:
        failure = dict(type=type(error).__name__, reason=str(error)[:320])
        if cid:
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
            if actual['State']['Running']:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '5', cid], timeout=15, check=False)
            log = subprocess.check_output(['sudo', '-n', 'docker', 'logs', cid], stderr=subprocess.STDOUT, timeout=15)
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
    exclusive_bytes(ROOT/'output.log', log);exclusive_json(ROOT/'inspect.json', actual)
    result = dict(status='PASS' if failure is None else 'STOP_RETAINED', failure=failure,
        report=report, container_id=cid, elapsed_seconds=time.monotonic()-start,
        source_zip_sha256=config['source_zip_sha256'], provider_requests=0,
        market_worker_starts=0, updater_commissioned=False)
    exclusive_json(ROOT/'result.json', result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return int(failure is not None)


if __name__ == '__main__':
    assert len(sys.argv) == 2 and sys.argv[1] in {'freeze', 'run'}
    sys.exit(freeze() if sys.argv[1] == 'freeze' else run())
