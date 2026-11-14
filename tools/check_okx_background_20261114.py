"""Bounded read-only V06/A1 status. No scheduler, retry, audit or grant.

Do not infer slot wait from service-active/no-child: primus-build execs the
controller in place and Docker workers are not its direct child processes.
Only exact-ID Docker inspection plus retained receipts describe worker state.
"""
import datetime as dt
import json
import math
from pathlib import Path
import subprocess
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import require
from tools import okx_v06_contract as c
from tools import run_okx_venue_v06_20261114 as v06
from tools.okx_overnight import a1_full as a1
from tools.okx_overnight import a1_full_control
from tools.okx_overnight.a1_supervision import controller_accounting, handoff_state

MIB = 1024**2


def timestamp(value):
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
        'OKX_STATUS_FINITE_TIMESTAMP')
    return value


def summarize_worker(*, launch, actual, progress, terminal, now, pass_status):
    """Pure liveness/content summary, NOT data acceptance or restart permission."""
    timestamp(now)
    require(isinstance(launch, dict) and isinstance(actual, dict)
        and launch.get('container_id') == actual.get('Id')
        and isinstance(actual.get('Id'), str) and len(actual['Id']) == 64,
        'OKX_STATUS_EXACT_CONTAINER_RECEIPT')
    state = actual.get('State', {})
    require(type(state.get('Running')) is bool and type(state.get('ExitCode')) is int
        and type(state.get('OOMKilled')) is bool and type(actual.get('RestartCount')) is int,
        'OKX_STATUS_ACTUAL_LIFECYCLE_FIELDS')
    issues = []
    if state['OOMKilled']: issues.append('ACTUAL_OOM')
    if actual['RestartCount']: issues.append('ACTUAL_RESTARTS')
    if state.get('Error'): issues.append('ACTUAL_RUNTIME_ERROR')
    age = None
    if progress is not None:
        require(isinstance(progress, dict), 'OKX_STATUS_PROGRESS_DOCUMENT')
        updated = progress.get('at_epoch')
        if updated is None:
            text = progress.get('updated_at')
            require(isinstance(text, str), 'OKX_STATUS_PROGRESS_TIMESTAMP')
            stamp = dt.datetime.fromisoformat(text)
            require(stamp.tzinfo is not None and stamp.utcoffset() is not None,
                'OKX_STATUS_TIMEZONE_REQUIRED')
            updated = stamp.timestamp()
        age = now-timestamp(updated)
        if age < -5: issues.append('PROGRESS_FROM_FUTURE')
        if state['Running'] and age > 120: issues.append('STALE_PROGRESS')
    elif state['Running']:
        issues.append('PROGRESS_NOT_YET_OBSERVED')
    if state['Running']:
        status = 'RUNNING_WITH_WARNINGS' if issues else 'RUNNING_EXACT_WORKER'
        if terminal is not None: issues.append('TERMINAL_REPORT_WHILE_CONTAINER_RUNNING')
    else:
        if state.get('Status') != 'exited': issues.append('NOT_TERMINAL_EXITED')
        if state['ExitCode'] != 0: issues.append('NONZERO_EXIT')
        if terminal is None: issues.append('NO_FINAL_REPORT')
        elif terminal.get('status') != pass_status: issues.append('FINAL_REPORT_NOT_EXPECTED_SUCCESS')
        if terminal is not None and terminal.get('failure'):
            issues.append('REPORTED_FAILURE')
        status = 'STOPPED_RETAINED_REVIEW_REQUIRED' if issues else 'CLEAN_EXIT_REPORTED_NOT_PUBLISHED'
    if state['Running'] and issues:
        status = 'RUNNING_WITH_WARNINGS'
    return dict(status=status, container_id=actual['Id'], running=state['Running'],
        started_at=state.get('StartedAt'), finished_at=state.get('FinishedAt'),
        exit_code=None if state['Running'] else state['ExitCode'],
        oom_killed=state['OOMKilled'], restart_count=actual['RestartCount'],
        progress_age_seconds=age, issues=issues, progress=progress,
        final_status=terminal.get('status') if terminal is not None else None,
        source_history_complete=False, data_accepted=False, consumer_released=False,
        restart_authorized=False, publication_authorized=False)


def read_pressure(*, observed, cap):
    require(type(observed) is int and observed >= 0 and type(cap) is int and cap > 0,
        'OKX_STATUS_EXACT_READ_COUNTER_AND_CAP')
    return dict(observed_bytes=observed, cap_bytes=cap,
        remaining_bytes=max(0, cap-observed),
        status='AT_OR_OVER_CAP' if observed >= cap else 'NEAR_CAP' if observed*10 >= cap*9 else 'WITHIN_CAP',
        cumulative_costs_reset=False, quota_changed=False)


class Metadata:
    """Small receipt budget only; never open SQLite or market-data parts."""
    def __init__(self, cap=8*MIB):
        self.used = 0
        self.cap = cap

    def json(self, path):
        path = Path(path)
        if not path.exists() and not path.is_symlink(): return None
        require(path.resolve() == path.absolute() and path.is_file()
            and not path.is_symlink() and path.stat().st_size <= 2*MIB,
            'OKX_STATUS_BOUNDED_PHYSICAL_METADATA')
        size = path.stat().st_size
        require(self.used+size <= self.cap, 'OKX_STATUS_METADATA_READ_CAP')
        raw = path.read_bytes()
        self.used += len(raw)
        require(len(raw) <= 2*MIB and self.used <= self.cap, 'OKX_STATUS_METADATA_GREW')
        value = json.loads(raw)
        require(isinstance(value, dict), 'OKX_STATUS_METADATA_OBJECT')
        return value


def main():
    now = time.time()
    metadata = Metadata()
    lanes = {}
    root = c.RUN/'attempt-3'
    launch = metadata.json(root/'container.json')
    if launch is not None:
        actual = v06.inspect(launch['container_id'])
        registration = metadata.json(root/'registration.json')
        v06.verify_profile(actual, registration['source_zip_sha256'], control=root,
            attempt=3, settled_recovery=True)
        require(sha(root/'source.zip') == registration['source_zip_sha256'],
            'OKX_STATUS_V06_FROZEN_SOURCE_PIN')
        progress = metadata.json(root/'progress.json')
        lanes['V06-R'] = summarize_worker(launch=launch, actual=actual, progress=progress,
            terminal=metadata.json(root/'result.json'), now=now,
            pass_status='V06_FINITE_CAPTURE_FINISHED_NOT_ACCEPTED')
        lanes['V06-R']['heartbeat'] = metadata.json(root/'heartbeat.json')
        lanes['V06-R']['deadline_epoch'] = registration['deadline_epoch']
    else:
        lanes['V06-R'] = dict(status='NO_ACTUAL_LAUNCH_RECEIPT', restart_authorized=False)
    root = a1.RUN
    launch = metadata.json(root/'full-launch.json')
    if launch is not None:
        actual = v06.inspect(launch['container_id'])
        registration = metadata.json(root/'n02-a1-registration.json')
        activation = metadata.json(root/'activation.json')
        kernel = metadata.json(root/'full-kernel.json')
        a1_full_control.verify_profile(actual, kernel, activation['source_zip_sha256'],
            'full', registration['host_netns'])
        require(sha(root/'source.zip') == activation['source_zip_sha256'],
            'OKX_STATUS_A1_FROZEN_SOURCE_PIN')
        lanes['A1'] = summarize_worker(launch=launch, actual=actual,
            progress=metadata.json(root/'n02-a1-progress.json'),
            terminal=metadata.json(root/'n02-a1-result.json'), now=now,
            pass_status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS')
        lanes['A1']['completion'] = metadata.json(root/'completion.json')
        if lanes['A1']['completion'] is not None:
            completion = lanes['A1']['completion']
            lanes['A1']['controller_accounting_audit'] = controller_accounting(completion)
            lanes['A1']['handoff_assessment'] = handoff_state(actual=actual, completion=completion)
            if completion.get('failure'):
                lanes['A1']['issues'].append('CONTROLLER_STOP_RECORDED')
                lanes['A1']['controller_stop_reason'] = completion['failure']['reason']
        lanes['A1']['failure'] = metadata.json(root/'n02-a1-failure.json')
        lanes['A1']['deadline_epoch'] = a1.DEADLINE
        unit = dict(line.split('=', 1) for line in subprocess.check_output(['sudo', '-n',
            'systemctl', 'show', 'primus-hmd-okx-a1-full-20261114.service',
            '-p', 'MainPID', '-p', 'ActiveState'], text=True, timeout=20).splitlines())
        lanes['A1']['controller_unit'] = unit
        pid = int(unit['MainPID'])
        # Only the project's own named service PID, never inspect other sessions.
        proc = Path('/proc')/str(pid)
        if pid > 0 and proc.is_dir():
            raw = (proc/'io').read_text()
            counters = {k:int(v) for k,v in (line.split(':',1) for line in raw.splitlines())}
            lanes['A1']['controller_read'] = read_pressure(observed=counters['rchar'],
                cap=a1.CONTROLLER_READ)
    else:
        lanes['A1'] = dict(status='NO_FULL_WORKER_LAUNCH_RECEIPT_CHECK_ADMISSION',
            actual_worker_started=False, shared_slot_wait_inferred=False,
            retry_authorized=False)
    manifest_pin = sha(c.RUNTIME/'storage/_primus_metadata/release_manifest.json')
    print(json.dumps(dict(status='BOUNDED_READ_ONLY_BACKGROUND_OBSERVATION',
        observed_epoch=now, lanes=lanes,
        monitor=monitor_health(c.RUNTIME/'state/monitoring/discord_monitor.json', time.time()),
        manifest_sha256=manifest_pin, manifest_matches_capture_pins=manifest_pin == c.MANIFEST == a1.MANIFEST,
        metadata_read_bytes=metadata.used, payload_scans=0, network_requests=0,
        runtime_writes=0, container_starts=0, publication_authorized=False), sort_keys=True))


if __name__ == '__main__':
    main()
