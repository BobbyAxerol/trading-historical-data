"""Authenticate the CURRENT finite F4 timer invocation; never create/start one.

Production collects actual manager/proc/journal/root-fragment facts itself.
RefuseManualStart=yes is mandatory on this exact frozen transient service;
TriggeredBy/timer LastTrigger and PID/cgroup/InvocationID then identify its
scheduled start under the trusted root-owned-unit architecture. No global
DEBUG logging, freeform MESSAGE grep, supplied green receipt or elapsed-time
fallback. Tests may mock private collection only; that is not host evidence.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import stat
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight.n02_tests import normal_slot

STARTING = '7d4958e842da4a758f6c1cdc7b36dcc5'
HEX32 = re.compile('[0-9a-f]{32}')
HEX64 = re.compile('[0-9a-f]{64}')
SERVICE_PROPERTIES = ('Id', 'LoadState', 'ActiveState', 'SubState', 'MainPID',
    'ExecMainPID', 'ControlGroup', 'InvocationID', 'TriggeredBy', 'Transient',
    'FragmentPath', 'RefuseManualStart', 'NRestarts', 'Restart', 'Type', 'User',
    'ExecMainStartTimestampMonotonic')
TIMER_PROPERTIES = ('Id', 'LoadState', 'ActiveState', 'SubState', 'Unit',
    'Triggers', 'Transient', 'FragmentPath', 'Persistent', 'TimersMonotonic',
    'LastTriggerUSecMonotonic')
SCOPE_PROPERTIES = ('Id', 'LoadState', 'ActiveState', 'SubState', 'ControlGroup',
    'Slice', 'Transient', 'Description')
BUILD_PARENT = '/primus.slice/primus-build.slice/'


def _pin(value):
    require(type(value) is str and HEX64.fullmatch(value), 'F4_SCHEDULE_EXACT_PIN')
    return value


def _names(reg):
    require(type(reg) is dict and reg.get('mode') == 'scheduled'
        and type(reg.get('relative_folder')) is str
        and re.fullmatch(__import__('tools.okx_overnight.f4r_context',fromlist=['stage_pattern']).stage_pattern()+'/scheduled', reg['relative_folder']), # legacy f4-stage-[1-4]
        'F4_SCHEDULE_ONLY_ORIGINAL_FINITE_STAGE')
    stage = reg['relative_folder'].split('/')[0]
    title = 'primus-hmd-okx-' + stage + '-scheduled'
    reference = reg.get('scheduled_trigger_reference')
    require(type(reference) is dict and set(reference) == {'service', 'timer',
        'service_fragment_sha256', 'timer_fragment_sha256'}
        and reference['service'] == title+'.service'
        and reference['timer'] == title+'.timer',
        'F4_SCHEDULE_EXACT_THREE_FINITE_UNIT_PAIRS_NOT_ONGOING_OR_FOREIGN')
    for key in ('service_fragment_sha256', 'timer_fragment_sha256'):
        _pin(reference[key])
    for key in ('source_zip_sha256', 'manifest_sha256', 'cycle_sha256',
            'finite_token', 'activation_binding', 'scope_sha256',
            'canary_publication_sha256', 'canary_host_result_sha256'):
        _pin(reg.get(key))
    require(type(reg.get('canary_completed_ms')) is int
        and type(reg.get('scheduled_not_before_ms')) is int
        and 0 <= reg['canary_completed_ms'] < reg['scheduled_not_before_ms'],
        'F4_SCHEDULE_EXACT_FROZEN_CANARY_AND_SCHEDULE_CLOCKS')
    return stage, reference


def _command(argv, maximum=65536):
    """Bound stdout AND stderr during collection, not after unbounded capture."""
    # The root read-only command has its OWN finite timeout, even if its sudo
    # foreman cannot be signalled by Bobby after an output/parent failure.
    require(argv[:2] == ['sudo', '-n'], 'F4_SCHEDULE_ONLY_ROOT_READONLY_METADATA_TRANSPORT')
    argv = argv[:2]+['/usr/bin/timeout', '--signal=TERM', '--kill-after=1s', '8s']+argv[2:]
    process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env=dict(PATH='/usr/sbin:/usr/bin:/sbin:/bin',
            LC_ALL='C', SYSTEMD_COLORS='0', SYSTEMD_PAGER='cat'))
    chunks = {'out': bytearray(), 'err': bytearray()}
    try:
        deadline = time.monotonic()+10
        with selectors.DefaultSelector() as selector:
            for stream, name in ((process.stdout, 'out'), (process.stderr, 'err')):
                os.set_blocking(stream.fileno(), False)
                selector.register(stream, selectors.EVENT_READ, name)
            while selector.get_map():
                require(time.monotonic() < deadline, 'F4_SCHEDULE_METADATA_TRANSPORT_TIMEOUT')
                for key, _ in selector.select(min(.2, max(0, deadline-time.monotonic()))):
                    target = chunks[key.data]
                    cap = maximum if key.data == 'out' else 16384
                    raw = os.read(key.fileobj.fileno(), min(8192, cap-len(target)+1))
                    if not raw:
                        selector.unregister(key.fileobj); continue
                    target.extend(raw)
                    require(len(target) <= cap, 'F4_SCHEDULE_METADATA_OUTPUT_CAP')
            process.wait(timeout=max(.01, deadline-time.monotonic()))
        require(process.returncode == 0, 'F4_SCHEDULE_ACTUAL_MANAGER_OR_JOURNAL_UNAVAILABLE')
        return bytes(chunks['out'])
    finally:
        if process.poll() is None:
            try: process.kill()  # Only this metadata client, never a unit/job.
            except PermissionError: pass  # Root timeout above still terminates.
            process.wait(timeout=11)
        process.stdout.close(); process.stderr.close()


def _show(name, properties):
    raw = _command(['sudo', '-n', '/usr/bin/systemctl', 'show', name,
        *['-p'+key for key in properties]])
    rows = [line.split('=', 1) for line in raw.decode('utf-8').splitlines()]
    require(all(len(row) == 2 for row in rows)
        and len(rows) == len(properties) and {row[0] for row in rows} == set(properties),
        'F4_SCHEDULE_EXACT_ACTUAL_MANAGER_FIELDS')
    return dict(rows)


def _fragment(name, pin):
    path = Path('/run/systemd/transient')/name
    raw = bounded(path, 128*1024)
    node = path.lstat()
    require(stat.S_ISREG(node.st_mode) and node.st_uid == 0
        and not node.st_mode & 0o022 and node.st_nlink == 1
        and 0 < len(raw) == node.st_size <= 128*1024
        and hashlib.sha256(raw).hexdigest() == _pin(pin),
        'F4_SCHEDULE_EXACT_FROZEN_ROOT_OWNED_TRANSIENT_FRAGMENT')
    return dict(raw=raw, uid=node.st_uid, mode=stat.S_IMODE(node.st_mode),
        links=node.st_nlink, path=str(path))


def _document(path, pin):
    raw = bounded(path, 1024*1024)
    require(hashlib.sha256(raw).hexdigest() == _pin(pin),
        'F4_SCHEDULE_ORIGINAL_CANARY_RECEIPT_DRIFT')
    value = strict_json(raw)
    require(type(value) is dict, 'F4_SCHEDULE_ORIGINAL_CANARY_OBJECT')
    return value


def _self_identity():
    """Bound actual proc reads; start ticks bind PID against reuse/other scopes."""
    def read(name, maximum):
        with (Path('/proc/self')/name).open('rb') as stream:
            raw = stream.read(maximum+1)
        require(0 < len(raw) <= maximum, 'F4_SCHEDULE_BOUNDED_SELF_PROC_IDENTITY')
        return raw.decode('ascii')
    raw = read('stat', 16384)
    prefix, separator, fields = raw.rpartition(')')
    values = fields.split()
    require(separator and '(' in prefix and len(values) >= 20,
        'F4_SCHEDULE_SELF_PROC_STAT_IDENTITY')
    pid = prefix.split('(', 1)[0].strip()
    ticks = values[19]
    rows = [line.split()[1:] for line in read('status', 65536).splitlines()
        if line.startswith('Uid:')]
    require(pid.isdigit() and int(pid) == os.getpid()
        and ticks.isdigit() and int(ticks) > 0 and rows == [['1000']*4],
        'F4_SCHEDULE_ACTUAL_SELF_PID_START_TICKS_AND_BOBBY_UID')
    return dict(pid=int(pid), start_ticks=ticks, uid=1000,
        cgroup=read('cgroup', 4096))


def _scope_name(identity):
    pid, ticks = identity.get('pid'), identity.get('start_ticks')
    require(type(pid) is int and pid > 0 and type(ticks) is str
        and ticks.isdigit() and int(ticks) > 0 and str(int(ticks)) == ticks
        and identity.get('uid') == 1000,
        'F4_SCHEDULE_EXACT_SELF_BUILD_SCOPE_IDENTITY')
    return f'primus-build-{pid}-{ticks}.scope'


def _collect(reg):
    """Actual host collection only. No caller-supplied reads, PID or env ID."""
    stage, ref = _names(reg)
    invocation = os.environ.get('INVOCATION_ID')
    require(type(invocation) is str and HEX32.fullmatch(invocation)
        and os.getuid() == os.geteuid() == 1000,
        'F4_SCHEDULE_ACTUAL_BOBBY_SYSTEMD_INVOCATION_REQUIRED')
    identity = _self_identity()
    scope_name = _scope_name(identity)
    root = Path(profile.CONTROL)/stage
    publication = _document(root/'host-canary/cycle-publication.json',
        reg.get('canary_publication_sha256'))
    completed = _document(root/'canary/host-cycle-result.json',
        reg.get('canary_host_result_sha256'))
    initial = _document(root/'canary/registration.json', completed.get('registration_sha256'))
    service = _show(ref['service'], SERVICE_PROPERTIES)
    timer = _show(ref['timer'], TIMER_PROPERTIES)
    scope = _show(scope_name, SCOPE_PROPERTIES)
    fragments = {key: _fragment(ref[key], ref[key+'_fragment_sha256'])
        for key in ('service', 'timer')}
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip().replace('-', '')
    require(HEX32.fullmatch(boot), 'F4_SCHEDULE_ACTUAL_BOOT_ID')
    clock = dict(real_ns=time.time_ns(), mono_ns=time.monotonic_ns())
    fields = ('__CURSOR,__REALTIME_TIMESTAMP,__MONOTONIC_TIMESTAMP,_BOOT_ID,'
        '_PID,_UID,_COMM,_TRANSPORT,UNIT,INVOCATION_ID,MESSAGE_ID,JOB_ID,JOB_TYPE')
    journal = _command(['sudo', '-n', '/usr/bin/journalctl', '--no-pager', '--quiet',
        '--output=json', '--all', '--output-fields='+fields, '--boot='+boot,
        'UNIT='+ref['service'], 'MESSAGE_ID='+STARTING, '_PID=1', '_UID=0',
        '--since=@'+str(reg['canary_completed_ms']//1000),
        '--until=@'+str(clock['real_ns']//1000000000+1), '--lines=16'], 128*1024)
    # Close collection races: exact invocation/PID, timer trigger and frozen
    # fragments must still be identical after the independent journal query.
    require(_show(ref['service'], SERVICE_PROPERTIES) == service
        and _show(ref['timer'], TIMER_PROPERTIES) == timer
        and _show(scope_name, SCOPE_PROPERTIES) == scope
        and _self_identity() == identity,
        'F4_SCHEDULE_MANAGER_INVOCATION_OR_TIMER_CHANGED_DURING_OBSERVATION')
    for key in fragments:
        require(_fragment(ref[key], ref[key+'_fragment_sha256']) == fragments[key],
            'F4_SCHEDULE_FROZEN_FRAGMENT_CHANGED_DURING_OBSERVATION')
    return dict(pid=identity['pid'], invocation=invocation, boot=boot,
        identity=identity, scope=scope, service=service, timer=timer,
        fragments=fragments, publication=publication, completed=completed,
        initial=initial, clock=clock,
        final_clock=dict(real_ns=time.time_ns(), mono_ns=time.monotonic_ns()),
        journal=journal)


def _directives(raw):
    section = None; result = []
    for line in raw.decode('utf-8').splitlines():
        line = line.strip()
        if not line or line.startswith(('#', ';')): continue
        if line.startswith('[') and line.endswith(']'):
            section = line[1:-1]; continue
        require('=' in line and not line.endswith('\\'),
            'F4_SCHEDULE_SIMPLE_FROZEN_UNIT_DIRECTIVES_ONLY')
        key, value = line.split('=', 1)
        result.append((section, key.strip(), value.strip()))
    return result


def _validate(reg, actual):
    """Private content checker for generated tests, never actual collection."""
    _, ref = _names(reg)
    s, t = actual['service'], actual['timer']
    invocation = actual['invocation']; pid = actual['pid']
    require(type(pid) is int and pid > 0 and HEX32.fullmatch(invocation),
        'F4_SCHEDULE_CURRENT_PROCESS_ID_AND_INVOCATION')
    identity, scope = actual['identity'], actual['scope']
    scope_name = _scope_name(identity)
    # primus-build execs this same PID after moving it out of the service into
    # its verified PID/start-ticks scope. The original service keeps its manager
    # MainPID/InvocationID and empty ControlGroup; a prefix-only match is unsafe.
    require(identity['pid'] == pid
        and identity['cgroup'].strip() == '0::'+BUILD_PARENT+scope_name
        and scope.get('Id') == scope_name and scope.get('LoadState') == 'loaded'
        and scope.get('ActiveState') == 'active' and scope.get('SubState') == 'running'
        and scope.get('ControlGroup') == BUILD_PARENT+scope_name
        and scope.get('Slice') == 'primus-build.slice' and scope.get('Transient') == 'yes'
        and scope.get('Description') == 'Bobby bounded build/test command',
        'F4_SCHEDULE_EXACT_VERIFIED_SELF_BUILD_SCOPE_NOT_PREFIX_OR_SERVICE_GROUP')
    group = BUILD_PARENT+ref['service']
    require(s.get('Id') == ref['service'] and s.get('LoadState') == 'loaded'
        and (s.get('ActiveState'), s.get('SubState')) in {('active', 'running'), ('activating', 'start')}
        and s.get('MainPID') == s.get('ExecMainPID') == str(pid)
        and s.get('ControlGroup') == group
        and s.get('InvocationID') == invocation and s.get('TriggeredBy') == ref['timer']
        and s.get('Transient') == 'yes' and s.get('RefuseManualStart') == 'yes'
        and s.get('User') in {'bobby', '1000'} and s.get('NRestarts') == '0'
        and s.get('Restart') == 'no' and s.get('Type') in {'exec', 'simple', 'oneshot'}
        and s.get('FragmentPath') == '/run/systemd/transient/'+ref['service'],
        'F4_SCHEDULE_ACTUAL_SELF_UNIT_CGROUP_INVOCATION_AND_NO_MANUAL_START')
    require(t.get('Id') == ref['timer'] and t.get('LoadState') == 'loaded'
        and t.get('ActiveState') == 'active' and t.get('SubState') in {'running', 'waiting', 'elapsed'}
        and t.get('Unit') == t.get('Triggers') == ref['service']
        and t.get('Transient') == 'yes' and t.get('Persistent') == 'no'
        and t.get('FragmentPath') == '/run/systemd/transient/'+ref['timer']
        and type(t.get('TimersMonotonic')) is str
        and t['TimersMonotonic'].count('OnActiveUSec=') == 1
        and not any(x in t['TimersMonotonic'] for x in
            ('OnBoot', 'OnStartup', 'OnUnitActive', 'OnUnitInactive')),
        'F4_SCHEDULE_ACTUAL_FINITE_LINKED_NONPERSISTENT_MONOTONIC_TIMER')
    for key in ('service', 'timer'):
        node = actual['fragments'][key]
        require(node['uid'] == 0 and not node['mode'] & 0o022 and node['links'] == 1
            and node['path'] == '/run/systemd/transient/'+ref[key]
            and hashlib.sha256(node['raw']).hexdigest() == ref[key+'_fragment_sha256'],
            'F4_SCHEDULE_EXACT_FROZEN_ROOT_FRAGMENT_CONTENT')
    directives = _directives(actual['fragments']['service']['raw'])
    require([row for row in directives if row[1] == 'RefuseManualStart'] ==
        [('Unit', 'RefuseManualStart', 'yes')], 'F4_SCHEDULE_ROOT_FRAGMENT_REFUSES_MANUAL_START')
    directives = _directives(actual['fragments']['timer']['raw'])
    require(len([row for row in directives if row[:2] == ('Timer', 'OnActiveSec')]) == 1
        and not any(row[1].startswith(('OnCalendar', 'OnBoot', 'OnStartup',
            'OnUnitActive', 'OnUnitInactive')) for row in directives),
        'F4_SCHEDULE_ONE_FINITE_TIMER_NOT_RECURRING_UPDATER')
    publication, completed, initial = (actual[key] for key in ('publication', 'completed', 'initial'))
    require(publication.get('status') == 'F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS'
        and publication.get('mode') == 'canary' and publication.get('consumer_released') is True
        and publication.get('original_native_source_cycle_authenticated') is True
        and publication.get('actual_three_environments_pre_and_post_passed') is True
        and publication.get('source_zip_sha256') == reg.get('source_zip_sha256')
        and publication.get('manifest_sha256') == reg.get('manifest_sha256')
        and publication.get('cycle') != reg.get('cycle_sha256'),
        'F4_SCHEDULE_OWN_ACCEPTED_CANARY_SOURCE_PUBLICATION_REQUIRED')
    require(completed.get('status') == 'F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED'
        and completed.get('mode') == 'canary'
        and completed.get('publication_sha256') == reg['canary_publication_sha256']
        and completed.get('container_id') == publication.get('container_id')
        and completed.get('manifest_sha256') == publication.get('manifest_sha256')
        and completed.get('completed_ms') == reg.get('canary_completed_ms')
        and all(initial.get(key) == reg.get(key) for key in
            ('source_zip_sha256', 'finite_token', 'activation_binding', 'scope_sha256')),
        'F4_SCHEDULE_PINNED_PHYSICAL_CANARY_COMPLETION_AND_SAME_ORIGINAL_LEASE')
    before, after = actual['clock'], actual['final_clock']
    require(all(type(value[key]) is int and value[key] > 0 for value in (before, after)
        for key in ('real_ns', 'mono_ns'))
        and 0 <= after['mono_ns']-before['mono_ns'] <= 45000000000
        and abs((after['real_ns']-before['real_ns'])-(after['mono_ns']-before['mono_ns'])) < 1000000000,
        'F4_SCHEDULE_INDEPENDENT_ACTUAL_CLOCKS_NO_BOOT_OR_REALTIME_STEP')
    trigger, start = t.get('LastTriggerUSecMonotonic'), s.get('ExecMainStartTimestampMonotonic')
    require(all(type(v) is str and v.isdigit() and int(v) > 0 for v in (trigger, start)),
        'F4_SCHEDULE_ACTUAL_MANAGER_TRIGGER_AND_PROCESS_START_CLOCKS')
    trigger, start = int(trigger), int(start)
    require(trigger <= start <= after['mono_ns']//1000 and start-trigger <= 30000000,
        'F4_SCHEDULE_CURRENT_FINITE_TIMER_TRIGGER_PRECEDES_THIS_PROCESS_START')
    epochs = [v['real_ns']//1000+trigger-v['mono_ns']//1000 for v in (before, after)]
    require(type(reg.get('scheduled_not_before_ms')) is int
        and type(reg.get('canary_completed_ms')) is int
        and 0 <= reg['canary_completed_ms'] < reg['scheduled_not_before_ms']
        and reg['scheduled_not_before_ms']*1000 <= min(epochs),
        'F4_SCHEDULE_GENUINE_TIMER_AFTER_PINNED_CANARY_AND_NOT_BEFORE_SCHEDULE')
    rows = [json.loads(line) for line in actual['journal'].splitlines() if line.strip()]
    require(0 < len(rows) <= 16, 'F4_SCHEDULE_INDEPENDENT_MANAGER_JOURNAL_START_REQUIRED')
    matches = [row for row in rows if row.get('INVOCATION_ID') == invocation]
    require(len(matches) == 1, 'F4_SCHEDULE_ONE_TRUSTED_MANAGER_RECORD_FOR_CURRENT_INVOCATION')
    row = matches[0]
    expected = dict(_PID='1', _UID='0', _COMM='systemd', _TRANSPORT='journal',
        _BOOT_ID=actual['boot'], UNIT=ref['service'], INVOCATION_ID=invocation,
        MESSAGE_ID=STARTING, JOB_TYPE='start')
    require(all(row.get(key) == value for key, value in expected.items())
        and type(row.get('JOB_ID')) is str and row['JOB_ID'].isdigit()
        and int(row['JOB_ID']) > 0 and type(row.get('__CURSOR')) is str and row['__CURSOR']
        and type(row.get('__MONOTONIC_TIMESTAMP')) is str
        and row['__MONOTONIC_TIMESTAMP'].isdigit()
        and trigger <= int(row['__MONOTONIC_TIMESTAMP']) <= start+1000000
        and abs(start-int(row['__MONOTONIC_TIMESTAMP'])) <= 30000000,
        'F4_SCHEDULE_TRUSTED_PID1_JOURNAL_CURRENT_JOB_NOT_FREEFORM_MESSAGE_OR_OLD_START')


def authenticate(reg):
    """Raise unless THIS process is the genuine own scheduled invocation.

    Returns None only after independently collecting all actual facts. This
    proves scheduling, not source acceptance/publication or ongoing authority;
    normal slot is checked here; leases/resource/host-canary authentication
    remain mandatory independently.
    """
    _names(reg)
    normal_slot()
    actual=_collect(reg)
    _validate(reg, actual)
    # Persist original independently collected PID1/manager/proc evidence so
    # the final root installer can rejoin this exact invocation after exit.
    # This is an additive actual-runtime receipt, never a supplied gate.
    from copy import deepcopy
    from tools.okx_overnight.authority import exclusive_json
    saved=deepcopy(actual)
    saved['journal']=saved['journal'].decode('utf-8')
    for row in saved['fragments'].values():row['raw']=row['raw'].decode('utf-8')
    folder=Path(profile.CONTROL)/reg['relative_folder']
    path=folder/'scheduled-trigger-evidence.json'
    # Generated content tests mock collection without a physical registered
    # own cycle; do not turn them into runtime publication evidence.
    if folder.is_dir() and (folder/'registration.json').is_file():
        exclusive_json(path,dict(schema='HMD_F4_ACTUAL_SCHEDULED_TRIGGER_V1',
            registration_sha256=hashlib.sha256(bounded(folder/'registration.json')).hexdigest(),
            actual=saved))
    return None
