"""Concrete ongoing container session on the ORIGINAL shared-day ledger.

This is a separate schema/profile/session, never a finite canary registration
with renamed fields. No finite DB, finite lease/F deadline, reservation, timer,
GET or settlement is created here. The host must reserve Work and authenticate
actual commissioning/scheduled/source/publication proof before this worker.
The fixed root-protected certificate/proof graph is the independently installed
host authority, not a caller-supplied callback. Kernel/ACK/mount and original
shared-ledger/finite-settlement guards are also checked in the real container.
"""
from dataclasses import asdict
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import time
from tools.okx_overnight.f4_guard_path import ack_snapshot

from collectors.okx.commissioning_kernel import kernel_facts
from collectors.okx.commissioning_readiness import ExecutionProfile, PINNED_IMAGE, execution_evidence
from collectors.okx.numeric_archive import atomic_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_operations as operations
from tools.okx_overnight import f_finish_f4_profile as profile, n2_services
from tools.okx_overnight import f_finish_f4_worker as worker
from tools.okx_overnight.f_finish_f4_meter import binding, policy
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_budget import CAPS, DAY, GROWTH_CAP, DailyLedger, costs, identifier

SCHEMA = 'HMD_F4_ONGOING_CONTAINER_SESSION_V1'
# Preserve the exact path in the host-created certificate's ledger_identity.
# Host admission must prove one RW bind AT this same path, not /output alias.
ROOT = Path(profile.CONTROL)
CANONICAL = worker.CANONICAL
CONTROL = Path(operations.CONTROL)
ACCEPTED_SCHEMA = 'HMD_F4_ONGOING_ACCEPTED_CONTROL_V1'
MIB, GIB = 1024**2, 1024**3


def work_document(work):
    require(type(work) is ongoing.Work, 'F4_ONGOING_WORKER_EXACT_ORIGINAL_WORK')
    result = asdict(work); result['limits'] = json.loads(work.limits)
    return result


def registered_work(document):
    fields = {'certificate_sha256', 'source_sha256', 'token', 'cycle', 'day',
        'started_ms', 'deadline_ms', 'limits'}
    require(type(document) is dict and set(document) == fields
        and type(document['limits']) is dict,
        'F4_ONGOING_WORKER_EXACT_SERIALIZED_HOST_WORK')
    checked = costs(**document['limits'])
    require(document['limits'] == checked, 'F4_ONGOING_WORKER_FULL_NORMALIZED_WORK_LIMITS')
    data = dict(document); data['limits'] = encoded(checked)
    result = ongoing.Work(**data)
    for key in ('certificate_sha256', 'source_sha256', 'token', 'cycle'):
        identifier(getattr(result, key))
    require(all(type(getattr(result, key)) is int and getattr(result, key) >= 0
        for key in ('day', 'started_ms', 'deadline_ms')),
        'F4_ONGOING_WORKER_EXACT_WORK_CLOCKS_NOT_BOOL')
    return result


def execution_profile(mode):
    value = n2_services.worker_profile(mode)
    result = ExecutionProfile(value['cpu_count'], value['memory_bytes'], 'bridge')
    result.validate()
    return result


def mount_map(source):
    # Reuse exact original physical source path/injection validation, NOT its
    # finite /output mount alias or finite profile/lease.
    profile.mount_map(source)
    return {'/source.zip':(source, False), '/canonical':(profile.PHYSICAL+'/storage', False),
        str(ROOT):(str(ROOT), True), str(CONTROL):(str(CONTROL), False)}


def create_argv(*, mode, name, source, command):
    """Render exact real ongoing Docker CREATE only; does not start anything."""
    p = execution_profile(mode)
    require(type(name) is str and re.fullmatch('primus-hmd-okx-f4-[a-z0-9-]{1,48}', name)
        and type(command) is list and 1 <= len(command) <= 16
        and all(type(value) is str and '\x00' not in value and 0 < len(value) <= 65536 for value in command)
        and sum(map(len, command)) <= 120000, 'F4_ONGOING_EXACT_BOUNDED_FROZEN_COMMAND')
    argv = ['sudo', '-n', 'docker', 'create', '--pull', 'never', '--name', name,
        '--user', '1000:1000', '--cpus', str(p.cpu_count), '--memory', str(p.memory_bytes),
        '--memory-swap', str(p.memory_bytes), '--pids-limit', '128', '--read-only',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--restart', 'no',
        '--network', p.network, '--ipc', 'private', '--cgroup-parent', 'primus-build.slice',
        '--tmpfs', '/tmp:rw,noexec,nosuid,size=128m',
        '--env', 'PYTHONDONTWRITEBYTECODE=1', '--env', 'PYTHONUNBUFFERED=1',
        '--env', 'OMP_NUM_THREADS=1', '--env', 'OPENBLAS_NUM_THREADS=1',
        '--env', 'MALLOC_ARENA_MAX=2', '--entrypoint', 'python']
    for target, (origin, writable) in mount_map(source).items():
        argv += ['--mount', 'type=bind,src='+origin+',dst='+target+('' if writable else ',readonly')]
    return argv+[PINNED_IMAGE, *command]


def check_execution(document, kernel, *, mode, container_id, command, source_zip_sha256,
                    source, host_namespaces, terminal=False):
    """Exact actual ongoing profile/mounts; content check is NOT commissioning."""
    require(type(terminal) is bool, 'F4_ONGOING_EXPLICIT_TERMINAL_CHECK')
    checked = execution_evidence(document, kernel, container_id=container_id, command=command,
        source_zip_sha256=source_zip_sha256, host_namespaces=host_namespaces,
        expected_mounts=mount_map(source), profile=execution_profile(mode), writable_destination=str(ROOT))
    if terminal:
        state = document.get('State', {})
        require(state.get('Status') == 'exited' and state.get('Running') is False
            and type(state.get('ExitCode')) is int and state['ExitCode'] == 0
            and type(state.get('Pid')) is int and state['Pid'] == 0
            and all(state.get(key) is False for key in ('OOMKilled', 'Dead', 'Restarting', 'Paused'))
            and state.get('Error') == '' and type(state.get('FinishedAt')) is str
            and re.fullmatch(r'20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z', state['FinishedAt']),
            'F4_ONGOING_ACTUAL_CLEAN_EXIT_NOT_RUNNING_DEFAULT_EXITCODE')
        try: datetime.fromisoformat(state['FinishedAt'][:-1]+'+00:00')
        except ValueError: require(False, 'F4_ONGOING_REAL_TERMINAL_CALENDAR_TIMESTAMP')
    return dict(checked, mode=mode, terminal_content_checked=terminal,
        shared_daily_ledger_checked=False, finite_reservation_required=False,
        actual_scheduled_cycle_attested=False, timer_enabled=False, consumer_released=False)


def registration(reg, *, relative, now_ms):
    required = {'schema', 'relative_folder', 'mode', 'source_zip_sha256', 'manifest_sha256',
        'activation_binding', 'scope_sha256', 'commissioning_certificate_sha256', 'accepted_control_sha256',
        'daily_work_token', 'cycle_sha256', 'growth_baseline_sha256', 'request_plan_sha256',
        'work_limits', 'work_deadline_ms', 'work', 'registered_at_ms', 'plan_clock_ms',
        'boot_id', 'storage_identity', 'allocation_baseline_bytes', 'growth_baseline_bytes',
        'host_namespaces'}
    from tools.okx_overnight.f4full_anchor import enabled
    if enabled():required |= {'root_frontier_sha256','metadata_anchor_sha256'}
    require(type(reg) is dict and required <= set(reg) <= required | {'trade_sizing_hints','mode_rotation'}
        and reg['schema'] == SCHEMA and type(relative) is str
        and re.fullmatch(r'f4-ongoing/[0-9a-f]{64}', relative)
        and reg['relative_folder'] == relative and reg['mode'] in n2_services.MODES
        and type(now_ms) is int, 'F4_ONGOING_WORKER_DISTINCT_SCHEMA_PATH_AND_SERVICE')
    if 'mode_rotation' in reg:
        from tools.okx_overnight import f4rm_rotation as rotation
        rotation.registered(reg['mode_rotation'],mode=reg['mode'])
    if enabled():
        identifier(reg['root_frontier_sha256'])
        if reg['metadata_anchor_sha256'] is not None:identifier(reg['metadata_anchor_sha256'])
    for key in ('source_zip_sha256', 'manifest_sha256', 'activation_binding', 'scope_sha256',
            'commissioning_certificate_sha256', 'accepted_control_sha256', 'daily_work_token', 'cycle_sha256',
            'growth_baseline_sha256', 'request_plan_sha256'):
        identifier(reg[key])
    work = registered_work(reg['work']); limits = costs(**reg['work_limits'])
    maximum_wall = n2_services.transaction_wall_seconds(reg['mode']) * 1000
    require(reg['work_limits'] == limits == json.loads(work.limits)
        and limits['requests'] == limits['response_bytes'] == 0
        and 60000 < limits['cpu_millis'] <= CAPS['cpu_millis']
        and 120000 < limits['wall_millis'] <= maximum_wall
        and worker.CODEC_READ_RESERVE < limits['read_bytes'] <= CAPS['read_bytes']
        and MIB < limits['output_bytes'] <= CAPS['output_bytes'],
        'F4_ONGOING_WORKER_ORIGINAL_SHARED_LIMITS_AND_SERVICE_WALL')
    require((work.certificate_sha256, work.source_sha256, work.token, work.cycle)
        == (reg['commissioning_certificate_sha256'], reg['source_zip_sha256'],
            reg['daily_work_token'], reg['cycle_sha256'])
        and relative == 'f4-ongoing/' + work.cycle
        and type(reg['work_deadline_ms']) is int and work.deadline_ms == reg['work_deadline_ms']
        and work.day == work.started_ms // DAY == now_ms // DAY
        and work.deadline_ms == min((work.day+1)*DAY, work.started_ms+limits['wall_millis'])-60000
        and all(type(reg[key]) is int for key in ('plan_clock_ms', 'registered_at_ms'))
        and work.started_ms <= reg['plan_clock_ms'] <= reg['registered_at_ms'] <= now_ms < work.deadline_ms,
        'F4_ONGOING_WORKER_SAME_HOST_WORK_DAY_SOURCE_AND_NO_CLOCK_RESET')
    require(type(reg['boot_id']) is str and re.fullmatch(
        r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', reg['boot_id'])
        and type(reg['storage_identity']) is list and len(reg['storage_identity']) == 2
        and all(type(v) is int and v >= 0 for v in reg['storage_identity'])
        and all(type(reg[key]) is int and reg[key] >= 0
            for key in ('allocation_baseline_bytes', 'growth_baseline_bytes'))
        and reg['allocation_baseline_bytes'] >= reg['growth_baseline_bytes'],
        'F4_ONGOING_WORKER_ORIGINAL_BOOT_MOUNT_AND_GROWTH_BASELINES')
    namespaces = reg['host_namespaces']
    require(type(namespaces) is dict and set(namespaces) == {'net', 'pid', 'ipc'}
        and all(type(value) is str and re.fullmatch(key+r':\[[0-9]+\]', value)
            for key, value in namespaces.items()), 'F4_ONGOING_WORKER_HOST_NAMESPACES')
    return work


def acknowledgement(document, reg, regpin, kernel, *, now, bootstrap=False):
    cid = worker.ack(document, reg, regpin, kernel, now=now, bootstrap=bootstrap)
    require(all(document.get(key) == reg[key] for key in
        ('commissioning_certificate_sha256', 'accepted_control_sha256', 'daily_work_token', 'cycle_sha256',
         'source_zip_sha256', 'request_plan_sha256', 'mode')),
        'F4_ONGOING_WORKER_FRESH_ACK_EXACT_COMMISSION_WORK_SOURCE_AND_PLAN')
    return cid


def measured(reg, *, now, cpu, rchar, logical, allocation, output_highwater,
             growth_highwater, reserved):
    """Same inclusive fence as finite worker, ONLY original day-work clock."""
    require(all(type(value) in (int, float) and math.isfinite(value) and value >= 0
        for value in (now, cpu, rchar, logical, output_highwater, growth_highwater, reserved))
        and type(reserved) is int and type(allocation) is dict
        and all(type(allocation.get(key)) is int and allocation[key] >= 0
            for key in ('output_bytes', 'temp_bytes')), 'F4_ONGOING_WORKER_ACTUAL_RESOURCE_MEASUREMENTS')
    limits = reg['work_limits']; reads = rchar + logical + worker.CODEC_READ_RESERVE
    retained = max(output_highwater, 0, allocation['output_bytes']-reg['allocation_baseline_bytes'])
    growth = max(growth_highwater, 0, allocation['output_bytes']-reg['growth_baseline_bytes'])
    require(now*1000 < reg['work_deadline_ms'] and cpu*1000 < limits['cpu_millis']-30000
        and reads < limits['read_bytes'] and retained+reserved < limits['output_bytes']
        and growth+reserved <= GROWTH_CAP and allocation['temp_bytes'] < 4*GIB,
        'F4_ONGOING_WORKER_CPU_READ_TEMP_OUTPUT_GROWTH_OR_DAY_WORK_STOP')
    return dict(cpu_seconds=cpu, read_decode_bytes=reads,
        retained_output_highwater_bytes=retained, growth_highwater_bytes=growth,
        temp_bytes=allocation['temp_bytes'], reserved_response_bytes=reserved)


def allocation(*,root=None,stages=None):
    root=ROOT if root is None else root
    stages=(__import__('tools.okx_overnight.f4r_context',fromlist=['allocation_stages']).allocation_stages()
        if stages is None else stages)
    roots = [root/name for name in (*stages,'f4-shared', 'f4-ongoing') if (root/name).is_dir()]
    require(roots, 'F4_ONGOING_WORKER_ORIGINAL_OWNED_OUTPUT_ROOTS')
    result = meter.allocation_many(roots)
    # Retained finite metadata still occupies disk; NO opening/querying of a
    # finite database or requirement that a finite lease remain live exists.
    for name in ('budget.sqlite', 'budget.sqlite-journal', 'budget.sqlite-wal', 'budget.sqlite-shm'):
        path = root/name
        try: node = path.lstat()
        except FileNotFoundError: continue
        require(stat.S_ISREG(node.st_mode) and node.st_dev == root.stat().st_dev and node.st_nlink == 1,
            'F4_ONGOING_WORKER_NO_RETAINED_CONTROL_LINK_ALIAS')
        result['output_bytes'] += max(node.st_size, node.st_blocks*512)
    return result


def protected_node(path, *, directory=False):
    """Root-installed immutable authority; an owned runtime JSON is NOT it."""
    path = Path(path)
    require(path.is_absolute() and path.resolve() == path and not path.is_symlink(),
        'F4_ONGOING_ROOT_CONTROL_PHYSICAL_PATH')
    node = path.lstat()
    require(node.st_uid == 0 and not node.st_mode & 0o022
        and (stat.S_ISDIR(node.st_mode) if directory else
            stat.S_ISREG(node.st_mode) and node.st_nlink == 1),
        'F4_ONGOING_ROOT_CONTROL_OWNER_MODE_AND_TYPE')
    return (node.st_dev, node.st_ino, node.st_size, node.st_mtime_ns,
        node.st_ctime_ns, node.st_uid, node.st_gid, node.st_mode, node.st_nlink)


class RootCommission:
    """Concrete read-only independently ROOT-installed qualification authority.

    The installer must collect the ACTUAL original proofs before copying this
    exact graph. Content checks here cannot manufacture collection. Neither
    writable worker state nor an arbitrary callback can replace accepted.json.
    All bytes are bounded/hashed once; every admission rechecks physical root
    ownership, RO mount and exact signatures. Replacement never follows latest.
    """
    def __init__(self, reg, frozen):
        require(type(frozen) is ongoing.Certificate,
            'F4_ONGOING_ROOT_ORIGINAL_CERTIFICATE_REQUIRED')
        self.reg = dict(reg); self.frozen = frozen; self.signatures = {}; self.parents = {}
        self._directories()
        raw = self._read(CONTROL/'accepted.json', reg['accepted_control_sha256'], 65536)
        accepted = json.loads(raw)
        required = {'schema', 'certificate_sha256', 'source_zip_sha256', 'activation_binding',
            'scope_sha256', 'growth_baseline_sha256', 'proof_files'}
        require(type(accepted) is dict and set(accepted) == required and encoded(accepted) == raw
            and accepted['schema'] == ACCEPTED_SCHEMA
            and all(accepted[key] == reg[regkey] for key, regkey in (
                ('certificate_sha256', 'commissioning_certificate_sha256'),
                ('source_zip_sha256', 'source_zip_sha256'), ('activation_binding', 'activation_binding'),
                ('scope_sha256', 'scope_sha256'), ('growth_baseline_sha256', 'growth_baseline_sha256'))),
            'F4_ONGOING_ROOT_EXACT_ACCEPTED_COMMISSION_SOURCE_SCOPE_BASELINE')
        certificate = self._read(CONTROL/'certificate.json', frozen.sha256, ongoing.MAX_CERTIFICATE)
        require(certificate == frozen.raw, 'F4_ONGOING_ROOT_CERTIFICATE_NOT_WRITABLE_RUNTIME_CLAIM')
        body = frozen.document()
        pins = {body[key] for key in ('growth_baseline_sha256', 'commissioning_sha256',
            'host_profile_sha256', 'finite_settlement_sha256')}
        for dataset in body['datasets']: pins.update(dataset[key] for key in ongoing.PROOFS)
        proof_files = accepted['proof_files']
        require(type(proof_files) is dict and 1 <= len(pins) <= 64
            and proof_files == {pin:pin+'.json' for pin in pins},
            'F4_ONGOING_ROOT_EXACT_COMPLETE_HASH_ADDRESSED_PROOF_GRAPH')
        documents = {}; total = 0
        for pin in sorted(pins):
            data = self._read(CONTROL/'proofs'/proof_files[pin], pin, operations.MAX_PROOF_BYTES)
            total += len(data)
            require(total <= 16*MIB, 'F4_ONGOING_ROOT_BOUNDED_PROOF_GRAPH')
            documents[pin] = data
        self.bindings = operations.commissioning_bindings(frozen, documents=documents)
        from tools.okx_overnight import f4full_anchor as anchor
        if anchor.enabled():
            raw=self._read(CONTROL/'frontier.json',reg['root_frontier_sha256'],65536)
            chain=json.loads(raw)
            require(chain.get('metadata_anchor_sha256')==reg['metadata_anchor_sha256']
                and chain['current_manifest_sha256']==reg['manifest_sha256'],
                'F4FULL_ANCHOR_WORKER_EXACT_PRE_WORK_METADATA_AND_FRONTIER')
            protected_node(CONTROL/'metadata',directory=True)
            self.signatures[CONTROL/'metadata']=protected_node(CONTROL/'metadata',directory=True)
            def read_anchor(path,cap):
                return self._read(path,path.name.split('.')[0],cap)
            config=json.loads(self._read(CONTROL/'runtime-config.json',
                hashlib.sha256(worker.bounded(CONTROL/'runtime-config.json',65536)).hexdigest(),65536))
            from tools.okx_overnight.f4_production18_protocol import checked_config
            checked_config(config)
            require(all(config[key]==reg[key] for key in ('accepted_control_sha256',
                'source_zip_sha256','commissioning_certificate_sha256','activation_binding',
                'scope_sha256','growth_baseline_sha256')),
                'F4FULL_ANCHOR_WORKER_PROTECTED_CONFIG_JOINS_ACCEPTED_SOURCE')
            anchor.verify(CONTROL,chain,config,read=read_anchor)
        self.verify(frozen)

    def _directories(self):
        require(CONTROL.is_absolute() and CONTROL.resolve() == CONTROL
            and bool(os.statvfs(CONTROL).f_flag & os.ST_RDONLY),
            'F4_ONGOING_ROOT_CONTROL_READONLY_MOUNT_REQUIRED')
        for path in (CONTROL, *CONTROL.parents, CONTROL/'proofs'):
            value = protected_node(path, directory=True)
            if path not in {CONTROL, CONTROL/'proofs'}:
                # Unrelated /etc entries may change on the HOST. Freeze only
                # ancestor identity/ownership/permissions, not unrelated child
                # additions, directory size/mtime or directory link counts.
                identity = value[:2]+value[5:8]
                if path in self.parents:
                    require(self.parents[path] == identity, 'F4_ONGOING_ROOT_CONTROL_ANCESTOR_DRIFT')
                else: self.parents[path] = identity
                continue
            # Directory sizes/ctime may change before this frozen container
            # starts, but NEVER inside its accepted root authority thereafter.
            if path in self.signatures:
                require(self.signatures[path] == value, 'F4_ONGOING_ROOT_CONTROL_DIRECTORY_DRIFT')
            else: self.signatures[path] = value

    def _read(self, path, pin, maximum):
        before = protected_node(path)
        raw = worker.pinned(path, pin, maximum)
        require(protected_node(path) == before, 'F4_ONGOING_ROOT_CONTROL_READ_IDENTITY_DRIFT')
        self.signatures[path] = before
        return raw

    def verify(self, frozen):
        require(type(frozen) is ongoing.Certificate and frozen == self.frozen,
            'F4_ONGOING_ROOT_UNCHANGED_FROZEN_CERTIFICATE')
        self._directories()
        for path, expected in self.signatures.items():
            require(protected_node(path, directory=stat.S_ISDIR(expected[7])) == expected,
                'F4_ONGOING_ROOT_PROOF_SIGNATURE_OWNER_OR_MODE_DRIFT')


class OngoingSession:
    """Actual isolated worker attached to host-reserved original ongoing Work.

    Fixed root-owned accepted controls authenticate the independently collected
    retained commissioning graph. No alternate caller callback is accepted.
    Exit, including failure, retains the day-work reservation for the independent
    host's actual terminal/publication/accounting; no worker self-settlement.
    """
    def __init__(self, relative, registration_pin):
        self.shared = None; self.latest = None; self.container_id = None
        self.last = self.last_host = self.last_security = -math.inf; self.logical = 0
        self.output_highwater = self.growth_highwater = 0
        require(type(relative) is str
            and re.fullmatch(r'f4-ongoing/[0-9a-f]{64}', relative),
            'F4_ONGOING_WORKER_REAL_COMMISSION_AUTHENTICATOR_AND_PATH_REQUIRED')
        self.folder = ROOT/relative; self.regpin = identifier(registration_pin)
        self.reg = json.loads(worker.pinned(self.folder/'registration.json', self.regpin))
        self.work = registration(self.reg, relative=relative, now_ms=int(time.time()*1000))
        self.profile = execution_profile(self.reg['mode'])
        self.worker_deadline=n2_services.worker_deadline(self.reg['mode'],started=time.time(),
            work_deadline=self.work.deadline_ms/1000)
        self.kernel = worker.security_profile(kernel_facts(self.reg['source_zip_sha256']), self.reg, self.profile)
        self.cgroup = meter.own_cgroup()
        tasks = list(Path('/proc/self/task').iterdir())
        require(0 < len(tasks) <= 128, 'F4_ONGOING_WORKER_BOUNDED_OWN_TASKS')
        for task in tasks:
            with (task/'children').open('rb') as stream: children = stream.read(4097)
            require(len(children) <= 4096 and not children.strip(), 'F4_ONGOING_WORKER_NO_UNMETERED_CHILD')
        sys.addaudithook(worker.deny_child_processes)
        atomic_json(self.folder/'kernel.json', dict(self.kernel, registration_sha256=self.regpin))
        started = time.monotonic()
        while True:
            require(time.monotonic()-started < 75, 'F4_ONGOING_WORKER_ACTUAL_PROFILE_ACK_NOT_RECEIVED')
            if (self.folder/'guard.json').is_file():
                document = json.loads(ack_snapshot(self.folder/'guard.json'))
                cid = acknowledgement(document, self.reg, self.regpin, self.kernel,
                    now=time.time(), bootstrap=True)
                if document['profile_qualified'] is True: self.container_id = cid; break
            time.sleep(.5)
        try:
            path = ROOT/'f4-shared/ledger.sqlite'; node = path.lstat()
            require(path.resolve() == path and not path.is_symlink() and stat.S_ISREG(node.st_mode)
                and node.st_nlink == 1 and 0 < node.st_size <= 256*MIB,
                'F4_ONGOING_WORKER_EXISTING_ORIGINAL_SHARED_LEDGER_ONLY')
            baseline = json.loads(worker.pinned(ROOT/'f4-shared/baseline.json', self.reg['growth_baseline_sha256']))
            require(baseline == dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
                activation_binding=self.reg['activation_binding'], scope_sha256=self.reg['scope_sha256'],
                allocation_bytes=self.reg['growth_baseline_bytes']),
                'F4_ONGOING_WORKER_ORIGINAL_GROWTH_BASELINE_NOT_NEW_CYCLE_BASELINE')
            raw = worker.pinned(self.folder/'commissioning.json',
                self.reg['commissioning_certificate_sha256'], ongoing.MAX_CERTIFICATE)
            self.frozen = ongoing.certificate(raw, expected_sha256=self.reg['commissioning_certificate_sha256'],
                activation=self.reg['activation_binding'], scope=self.reg['scope_sha256'],
                source_sha256=self.reg['source_zip_sha256'])
            require(self.frozen.document()['growth_baseline_sha256'] == self.reg['growth_baseline_sha256'],
                'F4_ONGOING_WORKER_COMMISSIONING_SAME_ORIGINAL_GROWTH_BASELINE')
            self.commission = RootCommission(self.reg, self.frozen)
            worker.pinned(self.folder/'request-plan.json', self.reg['request_plan_sha256'], 4*MIB)
            self._current_controls(force=True)
            self.shared = DailyLedger(path, binding=binding(self.reg['activation_binding'], self.reg['scope_sha256']),
                policy_digest=policy(self.reg['scope_sha256']), now_ms=int(time.time()*1000))
            self.pauses = Registry(self.shared, activation=self.reg['activation_binding'], scope=self.reg['scope_sha256'])
            self.admission = ongoing.Admission(self.shared, self.pauses, frozen=self.frozen,
                authenticate=self._authenticate, now_ms=int(time.time()*1000), work=self.work)
            self.ledger = ongoing.CycleLedger(self.admission, self.work, clock_ms=lambda:int(time.time()*1000))
            self.guard(force=True)
        except BaseException: self.close(); raise

    def _authenticate(self, frozen, *, now_ms, phase):
        require(type(frozen) is ongoing.Certificate and frozen.sha256 == self.reg['commissioning_certificate_sha256']
            and worker.pinned(self.folder/'commissioning.json', frozen.sha256, ongoing.MAX_CERTIFICATE) == frozen.raw,
            'F4_ONGOING_WORKER_UNCHANGED_ACTUAL_COMMISSIONING_CERTIFICATE')
        self.commission.verify(frozen)
        require(type(now_ms) is int and self.work.started_ms <= now_ms < self.work.deadline_ms,
            'F4_ONGOING_WORKER_CURRENT_ORIGINAL_WORK_CLOCK')
        # Independent host ACK must still refer to this ACTUAL container and
        # same root authority. Original Admission enforces same physical DB,
        # all finite response links and absence of foreign/unknown leases.
        document = json.loads(ack_snapshot(self.folder/'guard.json'))
        require(acknowledgement(document, self.reg, self.regpin, self.kernel,
            now=now_ms/1000) == self.container_id, 'F4_ONGOING_WORKER_AUTH_SAME_ACTUAL_CID')
        worker.pinned(ROOT/'f4-shared/baseline.json', self.reg['growth_baseline_sha256'])
        self._current_controls()

    def _current_controls(self, *, force=False):
        """Actual root/source/kernel/mount, never cached green proof content."""
        mono = time.monotonic()
        if force or mono-self.last_security >= 15:
            self.kernel = worker.security_profile(kernel_facts(self.reg['source_zip_sha256']), self.reg, self.profile)
            self.last_security = mono
        source = Path('/source.zip'); node = source.lstat()
        require(not source.is_symlink() and stat.S_ISREG(node.st_mode)
            and [node.st_dev, node.st_ino, node.st_size, node.st_mtime_ns, node.st_ctime_ns]
                == self.kernel.get('source_signature')
            and bool(os.statvfs(source).f_flag & os.ST_RDONLY),
            'F4_ONGOING_WORKER_CURRENT_READONLY_SOURCE_IDENTITY')
        require(Path('/proc/sys/kernel/random/boot_id').read_text().strip() == self.reg['boot_id'],
            'F4_ONGOING_WORKER_ACTUAL_BOOT_CHANGE_STOP')
        node = CANONICAL.stat()
        require([node.st_dev, node.st_ino] == self.reg['storage_identity']
            and ROOT.stat().st_dev == node.st_dev
            and bool(os.statvfs(CANONICAL).f_flag & os.ST_RDONLY),
            'F4_ONGOING_WORKER_READONLY_VOLUME_BIND_IDENTITY')
        worker.pinned(CANONICAL/'_primus_metadata/release_manifest.json', self.reg['manifest_sha256'], 4*MIB)

    def close(self):
        if self.shared is not None: self.shared.__exit__(None, None, None); self.shared = None

    def __enter__(self): return self
    def __exit__(self, *args): self.close()

    def charge_decode(self, size):
        require(type(size) is int and size >= 0, 'F4_ONGOING_WORKER_EXACT_LOGICAL_READ_DECODE_CHARGE')
        self.logical += size; self.guard()

    def growth(self):
        self.guard(force=True); return self.growth_highwater

    def guard(self, reserved=0, *, force=False):
        require(type(reserved) is int and reserved >= 0 and type(force) is bool,
            'F4_ONGOING_WORKER_EXACT_RESPONSE_RESERVATION')
        from tools.okx_overnight.f4_guard_path import run
        run(self,reserved=reserved,force=force,quick=self._quick_guard,allocate=allocation,
            check=lambda sizes:self._resource_guard(sizes,reserved),host=self._host_guard)

    def _quick_guard(self):
        now = time.time(); self.ledger.guard(int(now*1000), phase='worker_guard')
        require(now<self.worker_deadline,'F4_ONGOING_INDEPENDENT_WORKER_WALL_STOP')
        require(int(dict(row.split() for row in (self.cgroup/'memory.events').read_text().splitlines())['oom_kill']) == 0,
            'F4_ONGOING_WORKER_ACTUAL_OOM_STOP_RETAIN_PENDING')
        document = json.loads(ack_snapshot(self.folder/'guard.json'))
        require(acknowledgement(document, self.reg, self.regpin, self.kernel, now=now) == self.container_id,
            'F4_ONGOING_WORKER_SAME_ACTUAL_CID_ACK')

    def _resource_guard(self,sizes,reserved):
        now=time.time()
        cpu = int(dict(row.split() for row in (self.cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        self.ledger.guard(int(now*1000), phase='worker_guard_after_allocation')
        previous = self.shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0]
        self.latest = measured(self.reg, now=now, cpu=cpu, rchar=meter.process_io()['rchar'], logical=self.logical,
            allocation=sizes, output_highwater=self.output_highwater,
            growth_highwater=max(previous, self.growth_highwater), reserved=reserved)
        self.output_highwater = self.latest['retained_output_highwater_bytes']
        self.growth_highwater = self.latest['growth_highwater_bytes']

    def _host_guard(self):
        now=time.time()
        worker.pinned(self.folder/'registration.json', self.regpin)
        worker.pinned(self.folder/'request-plan.json', self.reg['request_plan_sha256'], 4*MIB)
        self._current_controls(force=True)
        filesystem = os.statvfs(CANONICAL)
        require(filesystem.f_bavail*filesystem.f_frsize >= 305*GIB and filesystem.f_favail >= 100000,
            'F4_ONGOING_WORKER_VOLUME_DISK_INODE_FLOOR')
        worker.pinned(CANONICAL/'_primus_metadata/release_manifest.json', self.reg['manifest_sha256'], 4*MIB)
        atomic_json(self.folder/'worker-progress.json', dict(status='F4_PRIVATE_ONGOING_WORKER_GUARDED_NOT_ACCEPTED',
            mode=self.reg['mode'], container_id=self.container_id, registration_sha256=self.regpin,
            commissioning_certificate_sha256=self.frozen.sha256, source_zip_sha256=self.reg['source_zip_sha256'],
            epoch=now, measured=self.latest, work_reservation_pending=True,
            finite_reservation_required=False, commissioned=False, consumer_released=False))
        self.last = time.monotonic()

    def wire(self, *, venue_windows=(), catalogue=(), spreads=(), native_pages=(),
             native_authenticate=None, core_windows=()):
        self.guard(force=True)
        plan = json.loads(worker.pinned(self.folder/'request-plan.json', self.reg['request_plan_sha256'], 4*MIB))
        worker.wire_plan(plan, venue_windows=venue_windows, catalogue=catalogue, spreads=spreads,
            native_pages=native_pages, native_authenticate=native_authenticate, core_windows=core_windows)
        root = self.folder/'wire'
        require(root.is_dir() and root.resolve() == root, 'F4_ONGOING_WORKER_PREPARED_PHYSICAL_WIRE_ROOT')
        return VenueWire(venue_windows=venue_windows, pauses=self.pauses, catalogue=catalogue, spreads=spreads,
            native_pages=native_pages, native_authenticate=native_authenticate, core_windows=core_windows,
            ledger=self.ledger, root=root, cycle=self.work.cycle, clock_ms=lambda:int(time.time()*1000),
            guard=self.guard, growth=self.growth)
