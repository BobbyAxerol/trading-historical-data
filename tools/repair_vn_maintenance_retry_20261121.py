"""Approved VN-M1, exact deployed-source delta and one same-container resume."""
import ast
import io
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
import zipfile

from tools.repair_vn_daily_retry_20261121 import docker, sha, js, save, replacement, copy

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME / 'releases/vn-daily-maintenance-retry/20261121-v1'
CONTAINER = 'primus-historical-market-data-maintenance-vn-daily-live-1'
CID = '826e8560c1aa9fd4b06c466a81ab5cad27a49ad15300e6ec40ce7e96e585c4f6'
IMAGE = 'sha256:6c969586f48e36050f83f9f844accb8587fae7cda51e1cd0be42a87fccf51ca8'
ORIGINAL = 'bac3e0c0558c48d378d5a193f29ff125f44eec8147e844b59ae15d811f208818'
MANIFEST = 'f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad'
# Conservative earlier bound because the first tool output was truncated.
# Never a refreshed thirty-minute clock: stop at 20:10 Asia/Saigon.
FIRST = 1795264800  # 12:40 UTC, before the first retained clock at12:48:20
DEADLINE = FIRST + 1800


def inspect():
    v = json.loads(docker('inspect', CONTAINER).stdout)[0]
    assert v['Id'] == CID and v['Image'] == IMAGE
    assert v['Config']['Cmd'] == ['python', '-m', 'collectors.data_health_maintenance', '--job', 'vn_daily', '--mode', 'live']
    assert v['Config']['Entrypoint'] == ['/usr/local/bin/primus-hmd-gate']
    assert v['HostConfig']['NanoCpus'] == 1000000000
    assert v['HostConfig']['Memory'] == 1610612736
    assert not v['State']['OOMKilled']
    return dict(id=v['Id'], image=v['Image'], state=v['State'],
                command=v['Config']['Cmd'], mounts=v['HostConfig']['Binds'],
                restart_count=v['RestartCount'])


def patch_source(raw):
    assert sha(raw) == ORIGINAL, 'only frozen deployed source, never dirty local file'
    text = raw.decode()
    text = replacement(text, 'JOBS = (', 'from collectors import vn_maintenance_recovery as recovery\n\nJOBS = (')
    text = replacement(text, '        try:\n            result = run_symbol(symbol,',
                       '        recovery.check_symbol(symbol, done)\n        try:\n            result = run_symbol(symbol,')
    text = replacement(text, '            due = now.strftime("%H:%M") >= schedule and evidence.read().get("requested_end") != _effective_end_date()',
                       '            due = now.strftime("%H:%M") >= schedule and (evidence.read().get("requested_end") != _effective_end_date() or recovery.pending(evidence.read(), _effective_end_date()))')
    text = replacement(text, '                    result = jobs[args.job](logger, heartbeat)',
                       '                    if args.job == "vn_daily" and args.mode == "live" and recovery.pending(evidence.read(), _effective_end_date()):\n                        result = recovery.run(jobs[args.job], logger, heartbeat)\n                    else:\n                        result = jobs[args.job](logger, heartbeat)')
    ast.parse(text)
    return text.encode()


def manifest():
    assert sha((RUNTIME / 'storage/_primus_metadata/release_manifest.json').read_bytes()) == MANIFEST


def prepare():
    before = inspect()
    assert before['state']['Running']
    report_raw = (RUNTIME / 'state/maintenance/vn_daily.json').read_bytes()
    progress_raw = (RUNTIME / 'state/maintenance/vn_daily_progress.json').read_bytes()
    report, progress = json.loads(report_raw), json.loads(progress_raw)
    assert report['status'] == 'requires_repair' and report['completed_symbols'] == 339
    assert progress['end'] == report['requested_end'] == '2026-11-21'
    assert len(progress['done']) == 339 and progress['done'] == report['outcomes']
    failed = sorted(e['symbol'] for e in report['errors'])
    assert len(set(failed)) == len(failed) == 59 and not set(failed) & progress['done'].keys()
    source = docker('exec', CONTAINER, 'python', '-B', '-c',
                    'from pathlib import Path;import sys;sys.stdout.buffer.write(Path("/app/collectors/data_health_maintenance.py").read_bytes())').stdout
    files = {'collectors/data_health_maintenance.py': patch_source(source),
             'collectors/vn_maintenance_recovery.py': (REPO / 'collectors/vn_maintenance_recovery.py').read_bytes(),
             'collectors/__init__.py': b'from pkgutil import extend_path\n__path__=extend_path(__path__,__name__)\n',
             'tests/__init__.py': b'',
             'tests/test_vn_maintenance_retry.py': (REPO / 'tests/test_vn_maintenance_retry.py').read_bytes()}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, body in sorted(files.items()):
            archive.writestr(name, body)
    manifest()
    # Narrow to100 total calls: at15/min plus prior170s derived work and
    # closeout requires720s. The approved295 upper bound is not increased.
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=False)
    save(ROOT / 'original-maintenance.py', source)
    save(ROOT / 'original-report.json', report_raw)
    save(ROOT / 'original-progress.json', progress_raw)
    save(ROOT / 'code.zip', buffer.getvalue())
    save(ROOT / 'artifact.json', js(dict(before=before, zip_sha256=sha(buffer.getvalue()),
         files_sha256={k: sha(v) for k, v in files.items()}, manifest_sha256=MANIFEST)))
    save(ROOT / 'authority.json', js(dict(card='VN-M1', first_epoch=FIRST,
         deadline_epoch=DEADLINE, end=progress['end'], done=progress['done'],
         failed_symbols=failed, cpu_total_cap=600, prep_cpu_reserved=160,
         read_cap=8*1024**3, output_cap=1024**3, scratch_cap=1024**3,
         requests_cap=295, request_limit=100, response_cap=128*1024**2, starts_cap=1,
         clock_note='conservative earlier bound; first tool output unavailable')))
    print('PREPARED_NOT_DEPLOYED', str(ROOT))


def payload(suffix=''):
    meta = json.loads((ROOT / ('artifact'+suffix+'.json')).read_bytes())
    raw = (ROOT / ('code'+suffix+'.zip')).read_bytes()
    assert sha(raw) == meta['zip_sha256']
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        files = {k: archive.read(k) for k in archive.namelist()}
    assert {k: sha(v) for k, v in files.items()} == meta['files_sha256']
    return meta, files


def prepare_r1():
    # Technical correction before any data request; old artifact stays intact.
    meta, files = payload()
    assert not (ROOT / 'claimed.json').exists()
    assert not (RUNTIME / 'state/maintenance/vn_m1_20261121/claimed.json').exists()
    assert (RUNTIME / 'state/maintenance/vn_daily_progress.json').read_bytes() == (ROOT / 'original-progress.json').read_bytes()
    files['collectors/vn_maintenance_recovery.py'] = (REPO / 'collectors/vn_maintenance_recovery.py').read_bytes()
    files['tests/test_vn_maintenance_retry.py'] = (REPO / 'tests/test_vn_maintenance_retry.py').read_bytes()
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, body in sorted(files.items()): archive.writestr(name, body)
    save(ROOT / 'code-r1.zip', buffer.getvalue())
    save(ROOT / 'artifact-r1.json', js(dict(before=meta['before'], zip_sha256=sha(buffer.getvalue()),
        files_sha256={k:sha(v) for k,v in files.items()}, manifest_sha256=MANIFEST,
        prior_artifact_retained=True, new_activation_not_authorized_by_this_step=True)))
    print('CORRECTED_CANDIDATE_ONLY_NO_RESTART')


def test(suffix=''):
    payload(suffix)
    code = '''import socket,signal,resource,sys,unittest,json
resource.setrlimit(resource.RLIMIT_CPU,(30,35));signal.alarm(90)
def denied(*a,**k):raise RuntimeError('offline network denied')
socket.socket.connect=denied;socket.create_connection=denied
sys.path.insert(0,ZIP_PATH)
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromName('tests.test_vn_maintenance_retry'))
print(json.dumps(dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),skipped=len(r.skipped))))
raise SystemExit(0 if r.wasSuccessful() and not r.skipped and r.testsRun>=10 else 1)
'''.replace('ZIP_PATH', repr('/app/releases/vn-daily-maintenance-retry/20261121-v1/code'+suffix+'.zip'))
    start = time.time()
    proc = subprocess.run(['sudo', '-n', 'docker', 'exec', CONTAINER, 'python', '-B', '-c', code], capture_output=True, timeout=95)
    save(ROOT / ('offline-tests'+suffix+'.log'), proc.stdout + proc.stderr)
    save(ROOT / ('offline-tests'+suffix+'.json'), js(dict(returncode=proc.returncode, wall_seconds=time.time()-start, network='denied')))
    print((proc.stdout + proc.stderr).decode())
    proc.check_returncode()


def test_r1():
    test('-r1')


def close_failed():
    assert (ROOT / 'deployed.json').is_file()
    assert not (ROOT / 'claimed.json').exists()
    assert not (RUNTIME / 'state/maintenance/vn_m1_20261121/claimed.json').exists()
    assert (RUNTIME / 'state/maintenance/vn_daily_progress.json').read_bytes() == (ROOT / 'original-progress.json').read_bytes()
    before = inspect()
    logs = docker('logs', '--since', '2026-11-21T12:54:00Z', '--tail', '100', CONTAINER)
    assert b'Read-only file system' in logs.stderr + logs.stdout
    save(ROOT / 'bootstrap-failure.log', logs.stdout + logs.stderr)
    # Stop the failed granted recovery, not an unrelated service or lock holder.
    docker('stop', '--time', '30', CONTAINER, timeout=40)
    after = inspect()
    manifest()
    assert not after['state']['Running']
    save(ROOT / 'closed-before-provider.json', js(dict(status='BLOCKED_RETAINED',
         before=before, after=after, epoch=time.time(), provider_attempts=0,
         evidence='claim open failed before Guard/transport installation; progress byte-identical',
         completed_prefix=339, remaining_symbols=59, manifest_unchanged=True,
         corrected_candidate_tests=json.loads((ROOT / 'offline-tests-r1.json').read_bytes()),
         extra_restart_not_authorized=True)))
    print('STOPPED_FAILED_RECOVERY; 339 PREFIX RETAINED; 0 PROVIDER ATTEMPTS; NO RESTART')


def deploy():
    assert json.loads((ROOT / 'offline-tests.json').read_bytes())['returncode'] == 0
    meta, files = payload()
    before = inspect()
    assert before['state']['Running'] and before['mounts'] == meta['before']['mounts']
    assert (RUNTIME / 'state/maintenance/vn_daily_progress.json').read_bytes() == (ROOT / 'original-progress.json').read_bytes()
    assert time.time() < DEADLINE - 720, 'FIT fails: narrowed100 attempts at retained15/min plus derived/closeout exceed remaining fixed window'
    manifest()
    observed = docker('exec', CONTAINER, 'python', '-B', '-c',
        'from pathlib import Path;import hashlib;from collectors.common.config import load_yaml;'
        'print(hashlib.sha256(Path("/app/collectors/data_health_maintenance.py").read_bytes()).hexdigest());'
        'print(load_yaml("symbols.vn_daily.yml")["max_calls_per_minute"])').stdout.decode().splitlines()
    assert observed == [ORIGINAL, '15'], 'deployed source/config drift'
    save(ROOT / 'deployment-intent.json', js(dict(epoch=time.time(), before=before)))
    docker('stop', '--time', '30', CONTAINER, timeout=40)
    stopped = inspect()
    save(ROOT / 'stopped.json', js(stopped))
    assert not stopped['state']['Running'] and stopped['state']['Pid'] == 0
    copy(CONTAINER, {k: files[k] for k in ('collectors/data_health_maintenance.py', 'collectors/vn_maintenance_recovery.py')})
    docker('start', CONTAINER)
    after = inspect()
    save(ROOT / 'deployed.json', js(dict(epoch=time.time(), after=after, files_sha256={k:sha(files[k]) for k in ('collectors/data_health_maintenance.py','collectors/vn_maintenance_recovery.py')})))
    assert after['state']['Running']
    print('STARTED_ONE_CORRECTIVE_CYCLE', after['id'])


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('step', choices=('prepare', 'test', 'deploy', 'prepare_r1', 'test_r1', 'close_failed'))
    args = parser.parse_args()
    assert os.getuid() == os.geteuid() == 1000 and Path.cwd().resolve() == REPO
    assert os.environ.get('PRIMUS_HMD_VN_M1_APPROVED') == 'approved'
    assert FIRST <= time.time() < DEADLINE
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=1024**3)
    resource.setrlimit(resource.RLIMIT_CPU, (20, 25)); signal.alarm(120)
    globals()[args.step]()
