"""One genuine ongoing shared-ledger cycle, entered by the protected foreman.

No CLI grant, finite DB/deadline, provider fallback or latest-manifest adoption.
The root foreman owns the protected accepted-frontier chain and launches this
Bobby coordinator in a real RO control namespace/ordinary shared build slot.
Only this cycle's original Work is reserved; failures retain it and all files.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import stat
import time

from collectors.okx.catalog import strict_json
from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight import f_finish_f4_cycle as cycle
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_ongoing_worker as worker
from tools.okx_overnight import f_finish_f4_operations as operations
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import f_finish_f4_publish as publisher
from tools.okx_overnight.f_finish_f4_meter import binding, policy
from tools.okx_overnight.f_finish_f4_ongoing_host import OngoingHost, signature
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import n04_budget as daily, n2_services
from tools.okx_overnight import f4_production18_bounds as bounds
from tools.okx_overnight import f4_production18_protocol as protocol
from tools.okx_overnight import f4r_context

MIB, GIB = 1024**2, 1024**3
ROOT, CONTROL = Path(profile.CONTROL), Path(operations.CONTROL)
STORAGE = Path(profile.PHYSICAL)/'storage'
CONFIG_SCHEMA = protocol.CONFIG_SCHEMA
FRONTIER_SCHEMA = protocol.FRONTIER_SCHEMA
COMPLETION_RESERVE = protocol.COMPLETION_RESERVE
ROOT_FINALIZATION_RESERVE = protocol.ROOT_FINALIZATION_RESERVE


def host_allocation(canonical_inodes=()):
    """Host-only borrowed OLD shadow accounting; no worker schema changes."""
    roots=[ROOT/name for name in (*f4r_context.allocation_stages(),'f4-shared','f4-ongoing')
        if (ROOT/name).is_dir()]
    require(roots,'F4_ONGOING_HOST_EXISTING_OWNED_ALLOCATION_ROOTS')
    seen=set(canonical_inodes);result=None
    for root in roots:
        facts=meter.allocation(root,seen=seen)
        result=facts if result is None else {key:result[key]+facts[key] for key in facts}
    for name in ('budget.sqlite','budget.sqlite-journal','budget.sqlite-wal','budget.sqlite-shm'):
        path=ROOT/name
        try:node=path.lstat()
        except FileNotFoundError:continue
        require(stat.S_ISREG(node.st_mode) and node.st_dev==ROOT.stat().st_dev and node.st_nlink==1,
            'F4_ONGOING_HOST_NO_CONTROL_LINK_ALIAS')
        result['output_bytes']+=max(node.st_size,node.st_blocks*512)
    return result


def initial_origin(frozen,measured):
    """Accepted root proof -> initial canary registration -> SAME origin pin.

    This reads retained provenance only, not a finite ledger/deadline. Never
    derive exclusions from a later own-CAS manifest or the link count alone.
    """
    body=frozen.document();pin=body['datasets'][0]['acceptance_sha256']
    path=CONTROL/'proofs'/(pin+'.json');worker.protected_node(path)
    measured.charge('read_bytes',path.stat().st_size)
    proof=strict_json(worker.worker.pinned(path,pin,operations.MAX_PROOF_BYTES))
    require(proof['schema']=='HMD_F4_EXECUTED_ORIGINAL_NATIVE_AUDIT_GRAPH_V1'
        and proof['source_zip_sha256']==body['source_sha256'],
        'F4_ONGOING_HOST_ORIGINAL_PROTECTED_ACCEPTANCE_GRAPH')
    # The protected graph pins the actual predecessor, never a hardcoded
    # stage1 path or a discovered "latest successful" registration.
    result_path=Path(proof['actual_original_cycles']['canary']['path'])
    allowed={ROOT/name/'canary/result.json' for name in f4r_context.allocation_stages()}
    require(result_path in allowed,'F4_ONGOING_HOST_EXACT_PINNED_FINITE_GENERATION')
    path=result_path.parent/'registration.json'
    measured.charge('read_bytes',path.stat().st_size)
    reg=strict_json(worker.worker.pinned(path,
        proof['actual_original_cycles']['canary']['registration_sha256'],65536))
    require(reg['mode']=='canary' and reg['source_zip_sha256']==body['source_sha256']
        and reg['scope_sha256']==body['scope_sha256'] and reg['activation_binding']==body['activation'],
        'F4_ONGOING_HOST_ORIGINAL_CANARY_PROVENANCE_NOT_NEW_AUTHORITY')
    origin=('canonical-origin-stage10.json' if result_path.is_relative_to(ROOT/'f4-stage-10') else
        'canonical-origin-stage9.json' if result_path.is_relative_to(ROOT/'f4-stage-9') else
        'canonical-origin-stage8.json' if result_path.is_relative_to(ROOT/'f4-stage-8') else
        'canonical-origin-stage7.json' if result_path.is_relative_to(ROOT/'f4-stage-7') else
        'canonical-origin-stage6.json' if result_path.is_relative_to(ROOT/'f4-stage-6') else
        'canonical-origin-stage5.json' if result_path.is_relative_to(ROOT/'f4-stage-5') else
        'canonical-origin-stage4.json' if result_path.is_relative_to(ROOT/'f4-stage-4') else
        'canonical-origin-stage3.json' if result_path.is_relative_to(ROOT/'f4-stage-3') else
        'canonical-origin-stage2.json' if result_path.is_relative_to(ROOT/'f4-stage-2') else 'canonical-origin.json')
    path=ROOT/'f4-shared'/origin
    measured.charge('read_bytes',path.stat().st_size)
    raw=worker.worker.pinned(path,reg['canonical_origin_sha256'],4*MIB)
    return bounds.origin_inodes(strict_json(raw),STORAGE,reg['manifest_sha256'],guard=measured.guard)


def finalization_consumed(before,after):
    """Measured terminal-phase delta; never relabel the reserved cap as usage."""
    before,after=daily.costs(**before),daily.costs(**after)
    require(all(after[key]>=before[key] for key in ('cpu_millis','read_bytes','output_bytes','wall_millis')),
        'F4_ONGOING_FINALIZATION_MONOTONIC_ACTUAL_COST')
    return daily.costs(**{key:after[key]-before[key]
        for key in ('cpu_millis','read_bytes','output_bytes','wall_millis')})


def checked_config(body):
    return protocol.checked_config(body)


def checked_frontier(body, config):
    return protocol.checked_frontier(body,config)


def _protected(path, maximum):
    worker.protected_node(path)
    raw = worker.worker.bounded(path, maximum)
    return raw, strict_json(raw)


class Meter:
    """Host + independently limited worker/users, inclusive from first read."""
    def __init__(self):
        self.started = time.time(); self.before = meter.process_measurement()
        self.cgroup = meter.own_cgroup()
        self.cgroup_before = self._cpu(); self.logical = daily.costs()
        self.decode = 0; self.external = daily.costs()
        self.worker_cpu = self.worker_read = 0; self.work = None; self.folder = None
        self.before_output = None; self.growth_baseline = None
        self.output_high = self.growth_high = self.temp_high = 0
        self.canonical_inodes=set()
        self.terminal_mode = False
        self.last_host = self.last_allocation = -math.inf; self.last_allocation_facts = None
        self.progress_signature=None

    def _cpu(self):
        return int(dict(line.split() for line in (self.cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1000

    def charge(self, kind, amount):
        require(kind in {'cpu_millis', 'read_bytes', 'decode_bytes', 'output_bytes'}
            and type(amount) is int and amount >= 0, 'F4_ONGOING_COORDINATOR_INCLUSIVE_RESOURCE_CHARGE')
        if kind == 'decode_bytes': self.decode += amount
        else: self.logical[kind] += amount
        if self.work is not None: self.guard()

    def charge_external(self, kind, amount):
        require(kind in {'cpu_millis', 'read_bytes'} and type(amount) is int and amount >= 0,
            'F4_ONGOING_COORDINATOR_INDEPENDENT_USER_UNIT_COST')
        self.external[kind] += amount
        if self.work is not None: self.guard()

    def measure(self, *, force=False):
        facts = meter.process_measurement()
        process_cpu = max(0, facts['process_tree_cpu_seconds']-self.before['process_tree_cpu_seconds'])*1000
        host_cpu = max(process_cpu, self._cpu()-self.cgroup_before)
        if self.folder is not None and (self.folder/'worker-progress.json').is_file():
            progress=self.folder/'worker-progress.json';current=signature(progress)
            if force or current!=self.progress_signature:
                raw = worker.worker.bounded(progress, MIB); value = strict_json(raw)
                require(value.get('registration_sha256') == self.registration_pin
                    and value.get('commissioning_certificate_sha256') == self.work.certificate_sha256
                    and value.get('source_zip_sha256') == self.work.source_sha256
                    and signature(progress)==current,
                    'F4_ONGOING_COORDINATOR_WORKER_PROGRESS_EXACT_SOURCE_AND_WORK')
                measured = value['measured'];self.progress_signature=current
                self.worker_cpu = max(self.worker_cpu, math.ceil(measured['cpu_seconds']*1000))
                self.worker_read = max(self.worker_read, measured['read_decode_bytes'])
        if force or time.monotonic()-self.last_allocation >= 15 or self.last_allocation_facts is None:
            self.last_allocation_facts = host_allocation(self.canonical_inodes); self.last_allocation = time.monotonic()
        allocation = self.last_allocation_facts
        if self.before_output is not None:
            self.output_high = max(self.output_high, allocation['output_bytes']-self.before_output, 0)
        if self.growth_baseline is not None:
            self.growth_high = max(self.growth_high, allocation['output_bytes']-self.growth_baseline, 0)
        self.temp_high = max(self.temp_high, allocation['temp_bytes'])
        return daily.costs(cpu_millis=math.ceil(host_cpu)+self.worker_cpu+self.logical['cpu_millis']
                +self.external['cpu_millis'],
            read_bytes=max(self.logical['read_bytes'],
                max(0, facts['process_io']['rchar']-self.before['process_io']['rchar']))
                +self.decode+self.worker_read+self.external['read_bytes']+worker.worker.CODEC_READ_RESERVE,
            output_bytes=max(self.output_high, self.logical['output_bytes']),
            wall_millis=math.ceil((time.time()-self.started)*1000))

    def guard(self, *, forward=None):
        forward = not self.terminal_mode if forward is None else forward
        normal_slot(); now = time.time()
        require(dict(line.split() for line in (self.cgroup/'memory.events').read_text().splitlines())['oom_kill']=='0',
            'F4_ONGOING_COORDINATOR_NO_HOST_OOM')
        if time.monotonic()-self.last_host >= 30:
            activation.host()
            require(monitor_health(activation.RUNTIME/'state/monitoring/discord_monitor.json', now)['healthy'],
                'F4_ONGOING_COORDINATOR_EXISTING_ALERT_MONITOR_MUST_BE_HEALTHY')
            self.last_host = time.monotonic()
        costs = self.measure()
        if self.work is not None and forward:
            limits = strict_json(self.work.limits)
            require(now*1000 < self.work.deadline_ms-60000
                and costs['cpu_millis'] < limits['cpu_millis']-30000
                and costs['read_bytes'] < limits['read_bytes']
                and costs['output_bytes'] < limits['output_bytes']
                and costs['wall_millis'] < limits['wall_millis']-60000
                and self.temp_high < 4*GIB and self.growth_high <= daily.GROWTH_CAP,
                'F4_ONGOING_COORDINATOR_INCLUSIVE_WORK_RESOURCE_OR_DAY_STOP')
        return costs


def run(mode):
    """Called once in a real protected namespace; never retry a failed Work."""
    require(mode in n2_services.MODES and os.getuid()==os.geteuid()==1000
        and Path.cwd().resolve()==activation.REPO, 'F4_ONGOING_COORDINATOR_BOBBY_EXACT_MODE_AND_PROJECT')
    normal_slot()
    from tools.okx_overnight import f4r_context
    context=f4r_context.context()
    if context and context['name'] in f4r_context.SPLIT_CONTEXTS:
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    measured = Meter(); measured.guard()
    require(bool(os.statvfs(CONTROL).f_flag & os.ST_RDONLY),
        'F4_ONGOING_COORDINATOR_ACTUAL_ROOT_CONTROL_READONLY_NAMESPACE')
    config_raw, config = _protected(CONTROL/'runtime-config.json', 65536); checked_config(config)
    frontier_raw, frontier = _protected(CONTROL/'frontier.json', 65536); checked_frontier(frontier, config)
    frozen_files = {p:signature(p) for p in (CONTROL/'runtime-config.json', CONTROL/'frontier.json', CONTROL/'source.zip')}
    worker.protected_node(CONTROL/'source.zip')
    source = worker.worker.pinned(CONTROL/'source.zip', config['source_zip_sha256'], 4*MIB)
    cert_raw = worker.worker.pinned(CONTROL/'certificate.json', config['commissioning_certificate_sha256'], ongoing.MAX_CERTIFICATE)
    frozen = ongoing.certificate(cert_raw, expected_sha256=config['commissioning_certificate_sha256'],
        activation=config['activation_binding'], scope=config['scope_sha256'], source_sha256=config['source_zip_sha256'])
    proof_reg = dict(config)
    from tools.okx_overnight import f4full_anchor as anchor
    if anchor.enabled():
        proof_reg.update(root_frontier_sha256=hashlib.sha256(frontier_raw).hexdigest(),
            metadata_anchor_sha256=frontier.get('metadata_anchor_sha256'),
            manifest_sha256=frontier['current_manifest_sha256'])
    commission = worker.RootCommission(proof_reg, frozen)
    measured.canonical_inodes=initial_origin(frozen,measured)
    measured.last_allocation_facts=None
    baseline_raw = worker.worker.pinned(ROOT/'f4-shared/baseline.json', config['growth_baseline_sha256'])
    baseline = strict_json(baseline_raw)
    require(baseline == dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
        activation_binding=config['activation_binding'], scope_sha256=config['scope_sha256'],
        allocation_bytes=baseline.get('allocation_bytes')) and type(baseline['allocation_bytes']) is int,
        'F4_ONGOING_COORDINATOR_ORIGINAL_IMMUTABLE_GROWTH_BASELINE')
    path = ROOT/'f4-shared/ledger.sqlite'; identity = signature(path)
    require(dict(path=str(path), device=identity[0], inode=identity[1]) == frozen.document()['ledger_identity'],
        'F4_ONGOING_COORDINATOR_ORIGINAL_EXISTING_SHARED_LEDGER_NOT_CREATE')
    canonical = STORAGE/'_primus_metadata/release_manifest.json'
    worker.worker.pinned(canonical, frontier['current_manifest_sha256'], 4*MIB)
    def authenticate(cert, *, now_ms, phase):
        require(all(signature(p)==before for p,before in frozen_files.items()),
            'F4_ONGOING_COORDINATOR_PROTECTED_ACCEPTED_FRONTIER_OR_SOURCE_CHANGED')
        commission.verify(cert)
    with daily.DailyLedger(path, binding=binding(config['activation_binding'],config['scope_sha256']),
            policy_digest=policy(config['scope_sha256']), now_ms=int(time.time()*1000)) as shared:
        registry = Registry(shared, activation=config['activation_binding'], scope=config['scope_sha256'])
        admission = ongoing.Admission(shared, registry, frozen=frozen, authenticate=authenticate,
            now_ms=int(time.time()*1000))
        stamp = int(time.time()*1000)
        cycle_pin = hashlib.sha256(encoded([CONFIG_SCHEMA, config['source_zip_sha256'],
            config['commissioning_certificate_sha256'], hashlib.sha256(frontier_raw).hexdigest(), mode, stamp])).hexdigest()
        try:
            work = admission.reserve_work(cycle=cycle_pin, limits=config['work_limits'][mode], now_ms=stamp)
        except daily.AdmissionWait as exc:
            # Only BEFORE Work admission. Never catch/convert an actual cycle
            # failure into WAIT or replay an admitted provider transaction.
            require(context and context['name'] in f4r_context.NOW_CONTEXTS,
                'F4NOW_TYPED_WAIT_EXPLICIT_CONTEXT')
            return dict(status='WAITING_PRE_WORK_QUOTA_OR_DAY_NO_WORK_STARTED',
                reason=str(exc),not_before_ms=exc.until_ms,provider_requests=0,
                updater_cycle_complete=False,source_zip_sha256=config['source_zip_sha256'],
                mode=mode,pre_work_cost=measured.measure(force=True))
        folder = ROOT/'f4-ongoing'/cycle_pin
        require(not folder.exists() and not folder.is_symlink(), 'F4_ONGOING_COORDINATOR_NEW_ORIGINAL_WORK_FOLDER')
        folder.parent.mkdir(mode=0o700, exist_ok=True); folder.mkdir(mode=0o700)
        measured.work, measured.folder = work, folder
        measured.before_output = host_allocation(measured.canonical_inodes)['output_bytes']
        measured.growth_baseline = baseline['allocation_bytes']
        try:
            exclusive_bytes(folder/'source.zip', source); exclusive_bytes(folder/'commissioning.json', cert_raw)
            plan_clock = int(time.time()*1000)
            if mode == 'eth-archive':
                plan = dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1', venue_windows=[], core_windows=[],
                    native_windows=[], catalogue=[], spreads=[])
            else:
                from tools.okx_overnight import f4rm_rotation as rotation
                plan, proof, _, _ = cycle.freeze(STORAGE, now_ms=plan_clock, guard=measured.guard,
                    charge=measured.charge, emit=lambda value:atomic_json(folder/'plan-progress.json', value),
                    manifest_sha256=frontier['current_manifest_sha256'],ongoing_mode=mode,
                    rotation_state=frontier.get('mode_rotation',rotation.empty()))
                exclusive_json(folder/'host-plan-proof.json', proof)
            plan_raw = encoded(plan); exclusive_bytes(folder/'request-plan.json', plan_raw)
            allocation = worker.allocation()
            reg = dict(schema=worker.SCHEMA, relative_folder=folder.relative_to(ROOT).as_posix(), mode=mode,
                source_zip_sha256=config['source_zip_sha256'], manifest_sha256=frontier['current_manifest_sha256'],
                activation_binding=config['activation_binding'], scope_sha256=config['scope_sha256'],
                commissioning_certificate_sha256=config['commissioning_certificate_sha256'],
                accepted_control_sha256=config['accepted_control_sha256'], daily_work_token=work.token,
                cycle_sha256=cycle_pin, growth_baseline_sha256=config['growth_baseline_sha256'],
                request_plan_sha256=hashlib.sha256(plan_raw).hexdigest(), work_limits=strict_json(work.limits),
                work_deadline_ms=work.deadline_ms, work=worker.work_document(work), registered_at_ms=int(time.time()*1000),
                plan_clock_ms=plan_clock, boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                storage_identity=[STORAGE.stat().st_dev,STORAGE.stat().st_ino],
                allocation_baseline_bytes=allocation['output_bytes'], growth_baseline_bytes=baseline['allocation_bytes'],
                host_namespaces={key:os.readlink('/proc/self/ns/'+key) for key in ('net','pid','ipc')})
            bounded_idle=False
            if anchor.enabled():
                reg.update(root_frontier_sha256=hashlib.sha256(frontier_raw).hexdigest(),
                    metadata_anchor_sha256=frontier.get('metadata_anchor_sha256'))
            if mode!='eth-archive':
                reg['mode_rotation']=dict(state=frontier.get('mode_rotation',rotation.empty()),
                    proposal_sha256=hashlib.sha256(encoded(proof['rotation'])).hexdigest())
                bounded_idle=rotation.idle_plan(plan)
            worker.registration(reg, relative=reg['relative_folder'], now_ms=int(time.time()*1000))
            raw = encoded(reg); exclusive_bytes(folder/'registration.json', raw)
            pin = hashlib.sha256(raw).hexdigest(); measured.registration_pin = pin
            command=protocol.ongoing_bootstrap(reg['relative_folder'],pin)
            context = OngoingHost(admission=admission, work=work, folder=folder, source=folder/'source.zip',
                registration_pin=pin, command=command, guard=measured.guard, charge=measured.charge,
                terminal_cost_guard=lambda:measured.guard(forward=False))
            terminal = context.run_worker(name='primus-hmd-okx-f4-'+mode+'-'+cycle_pin[:24])
            measured.worker_cpu = max(measured.worker_cpu, math.ceil(terminal['cpu_seconds_upper_bound']*1000))
            publication = None
            if mode != 'eth-archive' and not bounded_idle:
                publication = publisher.publish(folder, source=context.source, command=command, registration_pin=pin,
                    shared=shared, guard=measured.guard, charge=measured.charge, ongoing_host=context,
                    external_charge=measured.charge_external)
            final_manifest = frontier['current_manifest_sha256'] if publication is None else publication['manifest_sha256']
            worker.worker.pinned(canonical, final_manifest, 4*MIB)
            finalization_before = measured.measure(force=True)
            actual = dict(finalization_before)
            # Terminal authentication/settlement and root foreman finalization
            # are included conservatively, not zero-priced after this sample.
            actual['cpu_millis'] += 30000; actual['read_bytes'] += 512*MIB
            actual['output_bytes'] += 2*MIB
            finalization_started = int(time.time()*1000)
            measured.terminal_mode = True
            def terminal_guard(original_work, **facts):
                context.terminal_guard(original_work, **facts)
                current = measured.measure(force=True)
                claimed = strict_json(facts['actual'])
                require(all(current[key] <= claimed[key] for key in ('cpu_millis','read_bytes','output_bytes')),
                    'F4_ONGOING_COORDINATOR_TERMINAL_AUTHENTICATION_INSIDE_INCLUSIVE_DEBIT')
            settled = admission.settle_work(work, actual=actual, growth_bytes=measured.growth_high,
                now_ms=int(time.time()*1000), terminal_guard=terminal_guard)
            exclusive_json(folder/'settlement.json', dict(schema='HMD_F4_ONGOING_ACTUAL_WORK_SETTLEMENT_V1',
                daily_work_token=work.token, cycle=cycle_pin, actual=actual, settlement=settled,
                source_zip_sha256=work.source_sha256, commissioning_certificate_sha256=work.certificate_sha256))
            publication_path = folder.parent/('host-'+cycle_pin)/'cycle-publication.json'
            settlement_path = folder/'settlement.json'
            result = dict(status='F4_ONGOING_CYCLE_SETTLED_REQUIRES_ROOT_FRONTIER_PROMOTION', mode=mode,
                cycle=cycle_pin, container_id=terminal['container_id'], registration_sha256=pin,
                registration_path=str(folder/'registration.json'), daily_work_token=work.token,
                source_zip_sha256=work.source_sha256, commissioning_certificate_sha256=work.certificate_sha256,
                previous_manifest_sha256=frontier['current_manifest_sha256'], manifest_sha256=final_manifest,
                resource_basis='ACTUAL_HOST_AND_WORKER_AND_USERS_PLUS_EXPLICIT_FINALIZATION_UPPER_BOUND',
                finalization_started_ms=finalization_started,
                finalization_upper_bound=daily.costs(cpu_millis=30000,read_bytes=512*MIB,output_bytes=2*MIB),
                publication_path=None if publication is None else str(publication_path),
                publication_sha256=None if publication is None else hashlib.sha256(worker.worker.bounded(publication_path)).hexdigest(),
                settlement_path=str(settlement_path), settlement_sha256=hashlib.sha256(worker.worker.bounded(settlement_path)).hexdigest(),
                root_frontier_promoted=False, actual_archive_idle=mode=='eth-archive')
            if 'mode_rotation' in reg:result['actual_bounded_idle']=bounded_idle
            if anchor.enabled():
                result.update(root_frontier_sha256=reg['root_frontier_sha256'],
                    metadata_anchor_sha256=reg['metadata_anchor_sha256'])
            totals = shared.totals(int(time.time()*1000)//daily.DAY)
            heartbeat_stamp=int(time.time()*1000)
            heartbeat = operations.heartbeat(activation=config['activation_binding'], scope=config['scope_sha256'],
                source_sha256=work.source_sha256, cycle=cycle_pin, mode=mode,
                phase=operations.scheduled_phase(historical_gaps=bool(f4r_context.context()
                    and f4r_context.context()['name'] in f4r_context.GAP_CONTEXTS)),
                manifest_sha256=final_manifest, observed_ms=heartbeat_stamp, last_progress_ms=heartbeat_stamp,
                requests=totals['requests'], response_bytes=totals['response_bytes'], pending_rows=0, paused_series=0)
            exclusive_json(folder/'heartbeat.json', heartbeat)
            # The foreman adds its OWN actual cost to this measured delta and
            # the explicitly separate last-write reserve. No second Work or
            # unpriced post-settlement phase is created by this receipt.
            result['finalization_consumed'] = finalization_consumed(finalization_before,
                measured.measure(force=True))
            result['finalization_completion_reserve'] = dict(COMPLETION_RESERVE)
            result['finalization_root_reserve'] = dict(ROOT_FINALIZATION_RESERVE)
            require(all(result['finalization_consumed'][key]+COMPLETION_RESERVE[key]+ROOT_FINALIZATION_RESERVE[key]
                <=result['finalization_upper_bound'][key]
                for key in ('cpu_millis','read_bytes','output_bytes'))
                and len(encoded(result))<=65536,
                'F4_ONGOING_MEASURED_FINALIZATION_PLUS_LAST_WRITE_INSIDE_DEBIT')
            exclusive_json(folder/'completion.json', result)
            return result
        except BaseException as exc:
            exclusive_json(folder/'coordinator-failure.json', dict(status='F4_ONGOING_FAILED_RETAINED_NO_RETRY',
                error_type=type(exc).__name__, reason=str(exc)[:300], daily_work_token=work.token,
                cycle=cycle_pin, original_reservation_retained=True, commissioned=False))
            raise
