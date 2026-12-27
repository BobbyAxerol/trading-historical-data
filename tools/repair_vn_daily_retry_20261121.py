"""One-service, same-container retry repair. Never weakens the global monitor."""
import argparse
import ast
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import tarfile
import time
import zipfile

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME/'releases/vn-daily-retry/20261121-v1'
CONTAINER = 'primus-historical-market-data-vn-daily-1'
IMAGE = 'sha256:200c973099ed821f323c9f373399a9b4b95ee94dfaaccd7447848c622da98b46'
ORIGINAL = 'ff26ad3aa30720498c97876e21f5614ba0af92cf3d5ea091eba75a4e5bd1fe08'
MANIFEST = 'f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad'
FIRST = 1795255619
DEADLINE = FIRST + 3600  # fixed source/repair window; no F4 authority reuse


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def js(value):
    return (json.dumps(value, sort_keys=True, indent=2)+'\n').encode()


def save(path, raw):
    with path.open('xb') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def docker(*args, **kwargs):
    return subprocess.run(['sudo', '-n', 'docker', *args], check=True,
                          capture_output=True, timeout=kwargs.pop('timeout', 30), **kwargs)


def inspect():
    value = json.loads(docker('inspect', CONTAINER).stdout)[0]
    assert value['Image'] == IMAGE
    assert value['Config']['Cmd'] == ['python', '-m', 'collectors.vn_daily', '--mode', 'live',
                                     '--symbols', 'FPT', '--schedule', '16:30', '--skip-derived']
    assert value['Config']['Entrypoint'] == ['/usr/local/bin/primus-hmd-gate']
    assert value['HostConfig']['NanoCpus'] == 500000000
    assert value['HostConfig']['Memory'] == 536870912
    assert not value['State']['OOMKilled']
    return dict(container_id=value['Id'], image=value['Image'], state=value['State'],
                command=value['Config']['Cmd'], entrypoint=value['Config']['Entrypoint'],
                mounts=value['HostConfig']['Binds'], nano_cpus=value['HostConfig']['NanoCpus'],
                memory=value['HostConfig']['Memory'], restart_count=value['RestartCount'])


def replacement(text, old, new):
    assert text.count(old) == 1, 'exact original source site required'
    return text.replace(old, new)


def patch_legacy(raw):
    assert sha(raw) == ORIGINAL
    text = raw.decode()
    changes = [
        ('DATASET = "vn_equity_1d"', 'from collectors import vn_daily_schedule as cycle\n\nDATASET = "vn_equity_1d"'),
        ('    schedule = schedule_state.read()', '    schedule = cycle.recover_legacy_failure(schedule_state.read(), heartbeat.state.read())'),
        ('        if args.mode == "once" or should_run(args.schedule, last_run_date):',
         '        if args.mode == "once" or cycle.due(args.schedule, schedule):\n            schedule = cycle.begin(schedule)\n            schedule_state.write(schedule)'),
        ('            end = _effective_end_date()', '            end = _effective_end_date()\n            failures = []'),
        ('                    heartbeat.beat(symbol=symbol)',
         '                    heartbeat.beat(status="error" if failures else "ok", symbol=symbol, failed_count=len(failures))'),
        ('                    heartbeat.beat(status="error", symbol=symbol, error=str(exc))',
         '                    heartbeat.beat(status="error", symbol=symbol, error=str(exc))\n                    failures.append(symbol)'),
        ('                    heartbeat.beat(status="error", error=f"universe_report_failed: {exc}")',
         '                    heartbeat.beat(status="error", error=f"universe_report_failed: {exc}")\n                    failures.append("universe_report")'),
        ('                    heartbeat.beat(status="error", error=f"matrix_build_failed: {exc}")',
         '                    heartbeat.beat(status="error", error=f"matrix_build_failed: {exc}")\n                    failures.append("matrix")'),
        ('''            last_run_date = datetime.now().strftime("%Y-%m-%d")
            schedule_state.write({
                "last_run_date": last_run_date,
                "updated_at": utc_now_iso(),
                "symbols_count": len(symbols),
            })''', '''            schedule = cycle.finish(schedule, failures, symbols_count=len(symbols))
            schedule_state.write(schedule)
            last_run_date = schedule.get("last_run_date")
            if failures:
                heartbeat.beat(status="error", error="daily_cycle_failed", failed_count=len(failures))
            else:
                heartbeat.beat(status="ok", symbols_count=len(symbols), cycle_complete=True)'''),
        ('''    if df.empty:
        manifest.update_symbol(symbol, last_error="empty_response", last_success_at=utc_now_iso())
        logger.warning("%s daily returned no rows", symbol)
        return''', '''    if df.empty:
        raise RuntimeError(f"{symbol} daily empty_response is not a successful source cycle")
    cycle.validate_frame(df, symbol, start, end)'''),
    ]
    for old, new in changes:
        text = replacement(text, old, new)
    ast.parse(text)
    return text.encode()


def prepare():
    before = inspect()
    assert before['state']['Running']
    source = docker('exec', CONTAINER, 'python', '-B', '-c',
                    'from pathlib import Path;import sys;sys.stdout.buffer.write(Path("/app/collectors/vn_daily.py").read_bytes())').stdout
    patched = patch_legacy(source)
    files = {'collectors/vn_daily.py': patched,
             'collectors/vn_daily_schedule.py': (REPO/'collectors/vn_daily_schedule.py').read_bytes(),
             'collectors/__init__.py': b'from pkgutil import extend_path\n__path__=extend_path(__path__,__name__)\n',
             'tests/__init__.py': b'',
             'tests/test_vn_daily_schedule.py': (REPO/'tests/test_vn_daily_schedule.py').read_bytes(),
             'tests/test_vn_daily_runtime_recovery.py': (REPO/'tests/test_vn_daily_runtime_recovery.py').read_bytes()}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, body in sorted(files.items()):
            archive.writestr(name, body)
    assert sha((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()) == MANIFEST
    ROOT.mkdir(parents=True, mode=0o700, exist_ok=False)
    save(ROOT/'original-vn_daily.py', source)
    save(ROOT/'code.zip', buffer.getvalue())
    for relative in ('state/vn_daily_schedule.json', 'state/heartbeats/vn_equity_1d.json'):
        save(ROOT/Path(relative).name, (RUNTIME/relative).read_bytes())
    save(ROOT/'artifact.json', js(dict(before=before, zip_sha256=sha(buffer.getvalue()),
        files_sha256={name: sha(body) for name, body in files.items()}, first_epoch=FIRST,
        deadline_epoch=DEADLINE, manifest_sha256=MANIFEST, original_source_sha256=ORIGINAL,
        scope='VN daily FPT retry only; no F4 activation', max_daily_cycle_attempts=3)))
    print(json.dumps(dict(status='PREPARED_NOT_DEPLOYED', root=str(ROOT))))


def payload():
    meta = json.loads((ROOT/'artifact.json').read_bytes())
    raw = (ROOT/'code.zip').read_bytes()
    assert sha(raw) == meta['zip_sha256']
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        files = {name: archive.read(name) for name in archive.namelist()}
    assert {name: sha(body) for name, body in files.items()} == meta['files_sha256']
    return meta, files


def test():
    payload()
    code = '''import json,resource,signal,socket,sys,unittest
resource.setrlimit(resource.RLIMIT_CPU,(60,65));signal.alarm(120)
def denied(*a,**k):raise RuntimeError('offline test network denied')
socket.socket.connect=denied;socket.create_connection=denied
sys.path.insert(0,'/app/releases/vn-daily-retry/20261121-v1/code.zip')
suite=unittest.defaultTestLoader.loadTestsFromNames(['tests.test_vn_daily_schedule','tests.test_vn_daily_runtime_recovery'])
r=unittest.TextTestRunner(verbosity=2).run(suite)
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
raise SystemExit(0 if r.wasSuccessful() and not r.skipped and r.testsRun==15 else 1)
'''
    started = time.monotonic()
    process = subprocess.run(['sudo', '-n', 'docker', 'exec', CONTAINER, 'python', '-B', '-c', code],
                             capture_output=True, timeout=125)
    save(ROOT/'offline-tests.log', process.stdout+process.stderr)
    save(ROOT/'offline-tests.json', js(dict(returncode=process.returncode,
         wall_seconds=time.monotonic()-started, expected_tests=15, network='denied')))
    print((process.stdout+process.stderr).decode())
    process.check_returncode()


def copy(container, files):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as archive:
        for name, body in files.items():
            item = tarfile.TarInfo(name)
            item.size=len(body);item.mode=0o644;item.uid=item.gid=1000
            archive.addfile(item, io.BytesIO(body))
    docker('cp', '-', container+':/app', input=buffer.getvalue())


def deploy():
    assert json.loads((ROOT/'offline-tests.json').read_bytes())['returncode'] == 0
    meta, files = payload()
    before = inspect()
    assert before['container_id'] == meta['before']['container_id'] and before['state']['Running']
    heartbeat = json.loads((RUNTIME/'state/heartbeats/vn_equity_1d.json').read_bytes())
    assert heartbeat['status'] == 'error', 'do not restart an already recovered collector'
    monitor = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_bytes())
    assert monitor['status'] == 'pass'
    assert set(monitor.get('blocked_checks', [])) <= {'expected_heartbeats', 'collector_exit_alert'}
    assert 0 <= time.time()-datetime.fromisoformat(monitor['updated_at']).timestamp() < 180
    assert sha((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()) == MANIFEST
    observed = docker('exec', CONTAINER, 'python', '-B', '-c',
        'from pathlib import Path;import hashlib;print(hashlib.sha256(Path("/app/collectors/vn_daily.py").read_bytes()).hexdigest())').stdout.decode().strip()
    assert observed == ORIGINAL
    save(ROOT/'deployment-intent.json', js(dict(before=before, observed_epoch=time.time(),
         global_monitor_waived=False, original_heartbeat_preserved=True)))
    docker('stop', '--time', '30', CONTAINER, timeout=40)
    stopped = inspect()
    assert not stopped['state']['Running'] and stopped['state']['Pid'] == 0
    selected = {name: files[name] for name in ('collectors/vn_daily.py', 'collectors/vn_daily_schedule.py')}
    try:
        copy(CONTAINER, selected)
    except BaseException:
        copy(CONTAINER, {'collectors/vn_daily.py': (ROOT/'original-vn_daily.py').read_bytes()})
        docker('start', CONTAINER)
        raise
    docker('start', CONTAINER)
    after = inspect()
    assert after['container_id'] == before['container_id'] and after['state']['Running']
    assert after['mounts'] == before['mounts'] and after['command'] == before['command']
    observed = docker('exec', CONTAINER, 'python', '-B', '-c',
        'from pathlib import Path;import hashlib,json;print(json.dumps({p:hashlib.sha256(Path("/app",p).read_bytes()).hexdigest() for p in '+repr(list(selected))+'}))').stdout
    assert json.loads(observed) == {name: sha(raw) for name, raw in selected.items()}
    save(ROOT/'deployed.json', js(dict(before=before, after=after, observed_epoch=time.time(),
         files_sha256={name: sha(raw) for name, raw in selected.items()}, no_image_build=True)))
    print(json.dumps(dict(status='DEPLOYED_SAME_CONTAINER_IMAGE', container_id=after['container_id'])))


def verify():
    deployed = json.loads((ROOT/'deployed.json').read_bytes())
    state = inspect()
    heartbeat = json.loads((RUNTIME/'state/heartbeats/vn_equity_1d.json').read_bytes())
    schedule = json.loads((RUNTIME/'state/vn_daily_schedule.json').read_bytes())
    monitor = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_bytes())
    # Docker emits nanosecond RFC3339 timestamps, unsupported by Python3.10
    # fromisoformat. Compare with our retained numeric pre-stop intent instead.
    intent = json.loads((ROOT/'deployment-intent.json').read_bytes())
    after = datetime.fromisoformat(heartbeat['updated_at']).timestamp() >= intent['observed_epoch']-1
    passed = (after and heartbeat['status'] in {'ok','sleeping'} and schedule.get('cycle_status') == 'ok'
              and monitor['status'] == 'pass' and not monitor.get('blocked_checks')
              and 0 <= time.time()-datetime.fromisoformat(monitor['updated_at']).timestamp() < 180)
    result = dict(status='PASS' if passed else 'WAIT_OR_SOURCE_FAILURE', container_id=state['container_id'],
        heartbeat={k: heartbeat.get(k) for k in ('status','updated_at','cycle_complete','failed_count')},
        schedule={k:schedule.get(k) for k in ('cycle_status','cycle_attempts','last_run_date','legacy_failed_cycle_retained')},
        monitor={k:monitor.get(k) for k in ('status','operational_status','updated_at','blocked_checks')},
        manifest_unchanged=sha((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes())==MANIFEST,
        restart_count=state['restart_count'], oom_killed=state['state']['OOMKilled'])
    assert result['manifest_unchanged']
    if passed:
        save(ROOT/'verification.json', js(result))
    print(json.dumps(result))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(); parser.add_argument('step', choices=('prepare','test','deploy','verify'))
    args = parser.parse_args()
    assert os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==REPO
    assert os.environ.get('PRIMUS_HMD_VN_DAILY_RETRY_REPAIR_APPROVED') == 'approved'
    assert FIRST <= time.time() < DEADLINE
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=1024**3);resource.setrlimit(resource.RLIMIT_CPU,(80,90));signal.alarm(180)
    globals()[args.step]()
