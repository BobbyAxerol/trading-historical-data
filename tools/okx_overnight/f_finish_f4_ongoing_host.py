"""Actual host lifecycle/publication context for one ORIGINAL ongoing Work.

No admission grant, finite DB/lease/deadline, timer activation or synthetic
terminal callback. RootCommission independently verifies the protected accepted
graph; Docker/kernel/unit facts are collected here, never supplied as green
JSON. Failed/unknown starts and original shared reservations remain retained.
"""
from datetime import datetime
import hashlib
import math
import os
from pathlib import Path
import re
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.numeric_archive import atomic_json
from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_ongoing_worker as worker
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import f_finish_f4_supervisor as supervisor
from tools.okx_overnight.f_finish_f4_worker import bounded, pinned
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import n2_services

MIB = 1024**2


def signature(path):
    path = Path(path); node = path.lstat()
    require(path.resolve() == path and not path.is_symlink() and path.is_file(),
        'F4_ONGOING_HOST_PHYSICAL_UNALIASED_FROZEN_FILE')
    return (node.st_dev, node.st_ino, node.st_size, node.st_mtime_ns, node.st_ctime_ns)


def cpu_upper_bound(sample, *, started, now, cpus):
    require(type(cpus) is int and cpus in (1, 2)
        and all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in (started, now))
        and started <= now, 'F4_ONGOING_HOST_EXACT_PROFILE_CPU_CLOCK')
    cpu, at = (0, started) if sample is None else (sample['cpu_seconds'], sample['observed_epoch'])
    require(all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in (cpu, at))
        and started <= at <= now, 'F4_ONGOING_HOST_ACTUAL_CPU_SAMPLE_CLOCK')
    return math.ceil(cpu + cpus*(now-at)) + 1


def watchdog_argv(*, cid, command, source_pin, name, deadline, now):
    """A one-shot exact-CID safety stop; NOT one of the updater schedules."""
    for value in (cid, source_pin): ongoing.daily.identifier(value)
    require(type(name) is str and re.fullmatch(r'primus-hmd-okx-f4-[a-z0-9-]{1,48}', name)
        and type(command) is list and 1 <= len(command) <= 16
        and all(type(v) is str and '\x00' not in v and 0 < len(v) <= 65536 for v in command)
        and sum(map(len, command)) <= 32768
        and all(type(v) in (int, float) and math.isfinite(v) for v in (deadline, now))
        and now < deadline-90 and int(now*1000)//ongoing.daily.DAY
            == int(deadline*1000)//ongoing.daily.DAY,
        'F4_ONGOING_HOST_SAME_DAY_WORK_DEADLINE_NOT_FINITE_F_CLOCK')
    code = ('import json,subprocess;'
        f'cid={cid!r};expected={command!r};'
        'raw=subprocess.check_output(["/usr/bin/docker","inspect",cid],timeout=20);'
        'assert len(raw)<=2097152;v=json.loads(raw);assert len(v)==1;d=v[0];'
        f'assert d["Id"]==cid and d["Image"]=={profile.PINNED_IMAGE!r} and d["RestartCount"]==0;'
        'assert d["Config"]["Entrypoint"]==["python"] and d["Config"]["Cmd"]==expected;'
        'subprocess.run(["/usr/bin/docker","stop","--time","30",cid],check=True,timeout=45) '
        'if d["State"]["Running"] else None')
    return ['sudo', '-n', 'systemd-run', '--unit='+name+'-deadline',
        '--description=Primus HMD ongoing exact-CID stop '+source_pin[:12],
        '--on-active='+str(max(1, math.floor(deadline-now-60)))+'s',
        '--timer-property=AccuracySec=1s', '--timer-property=RandomizedDelaySec=0',
        '--property=User=root', '--property=Group=bobby', '--property=Slice=primus-build.slice',
        '--property=CPUQuota=25%', '--property=MemoryMax=128M', '--property=MemorySwapMax=0',
        '--property=TasksMax=32', '--property=NoNewPrivileges=yes', '--property=PrivateNetwork=yes',
        '--property=RestrictAddressFamilies=AF_UNIX', '--property=ProtectSystem=strict',
        '--property=ProtectHome=yes', '--property=Restart=no', '--property=RuntimeMaxSec=75',
        '/usr/bin/python3', '-I', '-B', '-c', code]


def _properties(unit, names):
    raw = subprocess.check_output(['sudo', '-n', 'systemctl', 'show', unit,
        *['-p'+key for key in names]], timeout=20, text=True)
    require(len(raw.encode()) <= 65536, 'F4_ONGOING_HOST_BOUNDED_ACTUAL_UNIT_PROPERTIES')
    rows = [line.split('=', 1) for line in raw.splitlines()]
    require(all(len(row) == 2 for row in rows) and len({row[0] for row in rows}) == len(rows),
        'F4_ONGOING_HOST_UNAMBIGUOUS_UNIT_PROPERTIES')
    return dict(rows)


def _arm_watchdog(*, cid, command, source_pin, name, deadline, now):
    argv = watchdog_argv(cid=cid, command=command, source_pin=source_pin,
        name=name, deadline=deadline, now=now)
    timer, service = name+'-deadline.timer', name+'-deadline.service'
    require(_properties(timer, ('LoadState',)).get('LoadState') == 'not-found',
        'F4_ONGOING_HOST_ONE_NEW_INDEPENDENT_DEADLINE_TIMER')
    subprocess.run(argv, check=True, timeout=30, capture_output=True)
    tp = _properties(timer, ('LoadState', 'ActiveState', 'SubState', 'Unit', 'Transient',
        'TimersMonotonic', 'FragmentPath'))
    sp = _properties(service, ('LoadState', 'ActiveState', 'User', 'Group', 'Slice',
        'CPUQuotaPerSecUSec', 'MemoryMax', 'MemorySwapMax', 'TasksMax', 'NoNewPrivileges',
        'PrivateNetwork', 'ProtectSystem', 'ProtectHome', 'Restart', 'Transient', 'FragmentPath'))
    require(all(tp.get(k) == v for k, v in dict(LoadState='loaded', ActiveState='active',
        SubState='waiting', Unit=service, Transient='yes').items()) and tp.get('TimersMonotonic'),
        'F4_ONGOING_HOST_ACTUAL_INDEPENDENT_TIMER_WAITING')
    require(all(sp.get(k) == v for k, v in dict(LoadState='loaded', ActiveState='inactive',
        User='root', Group='bobby', Slice='primus-build.slice', CPUQuotaPerSecUSec='250ms',
        MemoryMax=str(128*MIB), MemorySwapMax='0', TasksMax='32', NoNewPrivileges='yes',
        PrivateNetwork='yes', ProtectSystem='strict', ProtectHome='yes', Restart='no',
        Transient='yes').items()), 'F4_ONGOING_HOST_ACTUAL_DEADLINE_SERVICE_PROFILE')
    fragments = {}
    for unit, facts in ((timer, tp), (service, sp)):
        path = Path('/run/systemd/transient')/unit
        require(facts.get('FragmentPath') == str(path), 'F4_ONGOING_HOST_EXACT_DEADLINE_FRAGMENT')
        worker.protected_node(path)
        node = path.stat(); require(0 < node.st_size <= 128*1024 and node.st_mtime >= now-2,
            'F4_ONGOING_HOST_NEW_BOUNDED_DEADLINE_FRAGMENT')
        fragments[unit] = dict(path=str(path), sha256=hashlib.sha256(bounded(path, 128*1024)).hexdigest())
    return dict(status='F4_ONGOING_ACTUAL_INDEPENDENT_WORK_DEADLINE_ARMED',
        container_id=cid, deadline_epoch=deadline, actual_timer_active=True,
        timer=tp, service=sp, fragments=fragments, permanent_updater=False)


class OngoingHost:
    """Typed real host context; no supplied terminal/proof-green callback.

    Caller owns aggregate metering, health/mount guard and original Work debit.
    A source freeze and accepted root graph must ALREADY exist. Construction
    neither reserves work nor creates/reset a ledger or adopts a latest pin.
    """
    def __init__(self, *, admission, work, folder, source, registration_pin, command, guard, charge,
            terminal_cost_guard=None):
        require(type(admission) is ongoing.Admission and type(work) is ongoing.Work
            and callable(guard) and callable(charge), 'F4_ONGOING_HOST_EXACT_ORIGINAL_ADMISSION_AND_WORK')
        self.admission, self.work = admission, work
        self.folder, self.source = Path(folder), Path(source)
        self.registration_pin = ongoing.daily.identifier(registration_pin)
        self.command = list(command); self._external_guard, self.charge = guard, charge
        require(terminal_cost_guard is None or callable(terminal_cost_guard),
            'F4_ONGOING_HOST_INCLUSIVE_TERMINAL_ACCOUNTING_GUARD')
        self._terminal_cost_guard = guard if terminal_cost_guard is None else terminal_cost_guard
        root = Path(profile.CONTROL)
        require(self.folder.resolve() == self.folder and self.folder.is_dir()
            and self.folder == root/'f4-ongoing'/work.cycle
            and self.source == self.folder/'source.zip',
            'F4_ONGOING_HOST_SAME_PHYSICAL_ORIGINAL_CONTROL_WORK_AND_SOURCE')
        self.reg = strict_json(pinned(self.folder/'registration.json', registration_pin, 65536))
        require(worker.registration(self.reg, relative=self.folder.relative_to(root).as_posix(),
            now_ms=int(time.time()*1000)) == work, 'F4_ONGOING_HOST_ORIGINAL_REGISTERED_WORK')
        raw = pinned(self.source, work.source_sha256, 4*MIB); charge('read_bytes', len(raw))
        require(pinned(self.folder/'commissioning.json', work.certificate_sha256,
            ongoing.MAX_CERTIFICATE) == admission.frozen.raw,
            'F4_ONGOING_HOST_SAME_ORIGINAL_COMMISSIONING_CERTIFICATE')
        self.commission = worker.RootCommission(self.reg, admission.frozen)
        self.files = {path: signature(path) for path in (self.source, self.folder/'registration.json',
            self.folder/'commissioning.json', self.folder/'request-plan.json')}
        raw = pinned(self.folder/'request-plan.json', self.reg['request_plan_sha256'], 4*MIB)
        charge('read_bytes', len(raw)); self.guard()

    def guard(self, *, live=True):
        normal_slot()
        (self._external_guard if live else self._terminal_cost_guard)()
        require(all(signature(path) == before for path, before in self.files.items()),
            'F4_ONGOING_HOST_FROZEN_SOURCE_REGISTRATION_PLAN_OR_CERTIFICATE_DRIFT')
        self.commission.verify(self.admission.frozen)
        if not live:
            self.admission._work(self.work, settlement=True)
            require(self.admission.db.execute("SELECT 1 FROM reservations WHERE kind='get' "
                "AND state='PENDING' LIMIT 1").fetchone() is None,
                'F4_ONGOING_HOST_NO_PENDING_GET_FOR_TERMINAL_DEBIT')
            return
        # The native request object lives in the isolated worker, not in this
        # host process. Authenticate its one in-flight original ledger row;
        # never manufacture a host RequestLedger with a guessed series.
        rows = list(self.admission.db.execute("SELECT * FROM reservations WHERE kind='get' "
            "AND state='PENDING' LIMIT 2"))
        require(len(rows) <= 1, 'F4_ONGOING_HOST_NO_MULTIPLE_OR_FOREIGN_PENDING_GET')
        token = None
        if rows:
            row = rows[0]; token = row['id']; ongoing.daily.identifier(row['item'])
            require(row['cycle'] == self.work.cycle and row['day'] == self.work.day
                and self.work.started_ms <= row['started_ms'] < self.work.deadline_ms
                and row['ordinal'] in (0, 1) and row['deadline_ms'] == (self.work.day+1)*ongoing.daily.DAY-60000
                and token == hashlib.sha256(ongoing.encoded([self.admission.shared.binding,
                    'get', self.work.cycle, row['item'], row['ordinal']])).hexdigest()
                and self.admission.db.execute('SELECT 1 FROM f4_finite_links WHERE token=?',
                    (token,)).fetchone() is None,
                'F4_ONGOING_HOST_INFLIGHT_GET_EXACT_ORIGINAL_DAY_WORK_NOT_FINITE')
        self.admission._guard(int(time.time()*1000), phase='actual_host', work=self.work, get_token=token)

    def query_authority(self):
        self.guard()
        from tools.okx_overnight.f_finish_f4_consumer import ONGOING_QUERY
        require(self.reg['mode'] in {'eth-rest', 'venue'}, 'F4_ONGOING_ARCHIVE_IDLE_NOT_PUBLICATION')
        return dict(schema=ONGOING_QUERY, commissioning_certificate_sha256=self.work.certificate_sha256,
            accepted_control_sha256=self.reg['accepted_control_sha256'], daily_work_token=self.work.token,
            source_zip_sha256=self.work.source_sha256, work_started_ms=self.work.started_ms,
            work_deadline_ms=self.work.deadline_ms, service_mode=self.reg['mode'], cycle=self.work.cycle)

    def _sample(self, actual, cid):
        require(supervisor.state(actual, cid=cid) == 'RUNNING_NOT_TERMINAL',
            'F4_ONGOING_HOST_ONLY_OWN_LIVE_CGROUP_SAMPLE')
        raw = Path('/proc', str(actual['State']['Pid']), 'cgroup').read_text().strip()
        require(raw.startswith('0::/'), 'F4_ONGOING_HOST_ACTUAL_UNIFIED_CGROUP')
        path = Path('/sys/fs/cgroup')/raw.split('::', 1)[1].lstrip('/')
        p = worker.execution_profile(self.reg['mode'])
        require(path.resolve() == path and path.name == 'docker-'+cid+'.scope'
            and path.parent.name == 'primus-build.slice'
            and all((path/k).read_text().strip() == v for k, v in {
                'cpu.max':str(p.cpu_count*100000)+' 100000', 'memory.max':str(p.memory_bytes),
                'memory.swap.max':'0', 'pids.max':'128'}.items())
            and dict(line.split() for line in (path/'memory.events').read_text().splitlines())['oom_kill'] == '0',
            'F4_ONGOING_HOST_ACTUAL_EXACT_SERVICE_PROFILE_NO_OOM')
        return dict(cpu_seconds=int(dict(line.split() for line in (path/'cpu.stat').read_text().splitlines())
            ['usage_usec'])/1e6, observed_epoch=time.time())

    def run_worker(self, *, name):
        """One real bounded create/start/ACK/observe; no automatic retry."""
        self.guard(); reg = self.reg; folder = self.folder
        require(os.getuid() == os.geteuid() == 1000, 'F4_ONGOING_HOST_BOBBY_WORKER_FOREMAN')
        require(not any((folder/n).exists() for n in ('launch-intent.json', 'container.json',
            'kernel.json', 'guard.json', 'result.json', 'terminal.json', 'failure.json')),
            'F4_ONGOING_HOST_ONE_START_RETAIN_UNKNOWN_NO_RETRY')
        argv = worker.create_argv(mode=reg['mode'], name=name, source=str(self.source), command=self.command)
        require(not subprocess.check_output(['sudo', '-n', 'docker', 'ps', '-aq', '--no-trunc',
            '--filter', 'name=^/'+name+'$'], timeout=20).strip(), 'F4_ONGOING_HOST_UNUSED_EXACT_CONTAINER_NAME')
        self.charge('output_bytes', 4*MIB)
        exclusive_json(folder/'launch-intent.json', dict(argv=argv, registration_sha256=self.registration_pin,
            source_sha256=self.work.source_sha256, epoch=time.time(), automatic_retry=False))
        cid = None; sample = None; qualified = False; started = time.time()
        worker_deadline=n2_services.worker_deadline(reg['mode'],started=started,
            work_deadline=self.work.deadline_ms/1000)
        try:
            cid = subprocess.check_output(argv, timeout=30).strip().decode('ascii'); ongoing.daily.identifier(cid)
            actual = supervisor.inspect_same(cid, guard=self.guard)
            require(actual.get('Name') == '/'+name and supervisor.state(actual, cid=cid) == 'CREATED_NOT_STARTED',
                'F4_ONGOING_HOST_EXACT_CREATED_NOT_PREEXISTING_CONTAINER')
            exclusive_json(folder/'container.json', dict(container_id=cid, created_epoch=time.time()))
            watchdog = _arm_watchdog(cid=cid, command=self.command, source_pin=self.work.source_sha256,
                name=name, deadline=worker_deadline, now=time.time())
            exclusive_json(folder/'watchdog.json', watchdog); self.guard()
            subprocess.run(['sudo', '-n', 'docker', 'start', cid], check=True, timeout=30, capture_output=True)
            while True:
                self.guard(); now = time.time()
                require(now<worker_deadline,'F4_ONGOING_HOST_INDEPENDENT_WORKER_WALL_STOP')
                require(now*1000 < self.work.deadline_ms-60000, 'F4_ONGOING_HOST_ORIGINAL_WORK_DEADLINE_STOP')
                actual = supervisor.inspect_same(cid, guard=self.guard); state = supervisor.state(actual, cid=cid)
                if (folder/'kernel.json').is_file():
                    kernel = strict_json(bounded(folder/'kernel.json', 128*1024))
                    require(kernel.get('registration_sha256') == self.registration_pin
                        and type(kernel.get('collected_epoch_ns')) is int
                        and started*1e9 <= kernel['collected_epoch_ns'] <= now*1e9,
                        'F4_ONGOING_HOST_FRESH_ACTUAL_KERNEL_FOR_THIS_REGISTRATION')
                    worker.check_execution(actual, kernel, mode=reg['mode'], container_id=cid,
                        command=self.command, source_zip_sha256=self.work.source_sha256, source=str(self.source),
                        host_namespaces=reg['host_namespaces'], terminal=state=='EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT')
                    qualified = True
                require(qualified or now < started+90, 'F4_ONGOING_HOST_BOOTSTRAP_PROFILE_ACK_TIMEOUT')
                if state == 'EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT':
                    require(qualified, 'F4_ONGOING_HOST_TERMINAL_WITHOUT_KERNEL')
                    result = strict_json(bounded(folder/'result.json', 32*MIB))
                    self._result(result, cid)
                    receipt = dict(status='F4_ONGOING_ACTUAL_CLEAN_TERMINAL_REQUIRES_HOST_ACCEPTANCE',
                        container_id=cid, mode=reg['mode'], actual=actual, result=result,
                        registration_sha256=self.registration_pin, finished_epoch=time.time(),
                        commissioning_certificate_sha256=self.work.certificate_sha256,
                        daily_work_token=self.work.token, cycle=self.work.cycle,
                        cpu_seconds_upper_bound=cpu_upper_bound(sample, started=started, now=time.time(),
                            cpus=worker.execution_profile(reg['mode']).cpu_count),
                        daily_work_settlement_required=True, commissioned=False, permanent_updater=False)
                    exclusive_json(folder/'terminal.json', receipt); return receipt
                require(state == 'RUNNING_NOT_TERMINAL', 'F4_ONGOING_HOST_ACTUAL_STARTED_CONTAINER_REQUIRED')
                sample = self._sample(actual, cid)
                require(sample['cpu_seconds']*1000 < strict_json(self.work.limits)['cpu_millis']-60000,
                    'F4_ONGOING_HOST_ORIGINAL_SHARED_WORK_CPU_STOP')
                atomic_json(folder/'guard.json', dict(registration_sha256=self.registration_pin,
                    container_id=cid, manifest_sha256=reg['manifest_sha256'], profile_qualified=qualified,
                    epoch=time.time(), **{key:reg[key] for key in ('commissioning_certificate_sha256',
                        'accepted_control_sha256', 'daily_work_token', 'cycle_sha256',
                        'source_zip_sha256', 'request_plan_sha256', 'mode')}))
                time.sleep(15)
        except BaseException as exc:
            exclusive_json(folder/'failure.json', dict(status='F4_ONGOING_FAILED_OR_UNKNOWN_RETAINED_NO_RETRY',
                error_type=type(exc).__name__, reason=str(exc)[:240], container_id=cid,
                qualified=qualified, original_shared_reservation_retained=True, commissioned=False))
            raise

    def _result(self, value, cid):
        require(type(value) is dict and all(value.get(key) == expected for key, expected in {
            'mode':self.reg['mode'], 'container_id':cid, 'cycle':self.work.cycle,
            'registration_sha256':self.registration_pin, 'source_zip_sha256':self.work.source_sha256}.items())
            and all(value.get(k) is False for k in ('consumer_released', 'accepted_frontier_advanced', 'commissioned')),
            'F4_ONGOING_HOST_EXACT_ORIGINAL_WORKER_RESULT')
        status = ('F4_ONGOING_ARCHIVE_GUARDED_IDLE_NO_APPROVED_DAY_WORK' if self.reg['mode']=='eth-archive'
            else 'F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE')
        if 'mode_rotation' in self.reg:
            from tools.okx_overnight import f4rm_rotation as rotation
            rotation.registered(self.reg['mode_rotation'],mode=self.reg['mode'])
            plan=strict_json(pinned(self.folder/'request-plan.json',self.reg['request_plan_sha256'],4*MIB))
            if rotation.idle_plan(plan):
                status='F4_ONGOING_BOUNDED_IDLE_NO_DUE_WORK'
                require(value.get('provider_requests')==0
                    and value.get('rotation_proposal_sha256')==self.reg['mode_rotation']['proposal_sha256'],
                    'F4RM_ONGOING_IDLE_EXACT_FROZEN_PLAN_NO_PROVIDER_WORK')
        require(value.get('status') == status, 'F4_ONGOING_HOST_DISTINCT_ARCHIVE_IDLE_OR_NATIVE_CYCLE')
        if self.reg['mode'] == 'eth-archive':
            require(value.get('provider_requests') == 0, 'F4_ONGOING_ARCHIVE_IDLE_NOT_FETCH_AUTHORITY')

    def authenticate(self, *, publication=True, write=True):
        """Fresh actual terminal proof; stored green terminal alone never suffices."""
        guard = self.guard if publication else lambda:self.guard(live=False)
        guard(); folder = self.folder; pins = {}
        def read(name, maximum):
            raw = bounded(folder/name, maximum); self.charge('read_bytes', len(raw))
            pins[name] = hashlib.sha256(raw).hexdigest(); return strict_json(raw)
        launch = read('container.json', 65536); cid = launch['container_id']
        terminal = read('terminal.json', 64*MIB); result = read('result.json', 32*MIB)
        kernel = read('kernel.json', 128*1024); self._result(result, cid)
        require(terminal.get('status') == 'F4_ONGOING_ACTUAL_CLEAN_TERMINAL_REQUIRES_HOST_ACCEPTANCE'
            and terminal.get('result') == result and terminal.get('container_id') == cid
            and terminal.get('registration_sha256') == self.registration_pin
            and terminal.get('daily_work_token') == self.work.token
            and terminal.get('commissioning_certificate_sha256') == self.work.certificate_sha256
            and terminal.get('daily_work_settlement_required') is True,
            'F4_ONGOING_HOST_ORIGINAL_TERMINAL_WORK_AND_RESULT_BINDING')
        actual = supervisor.inspect_same(cid, guard=guard)
        require(supervisor.state(actual, cid=cid) == 'EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT',
            'F4_ONGOING_HOST_FRESH_ACTUAL_EXIT_ZERO_NO_OOM_NO_RESTART')
        worker.check_execution(actual, kernel, mode=self.reg['mode'], container_id=cid,
            command=self.command, source_zip_sha256=self.work.source_sha256, source=str(self.source),
            host_namespaces=self.reg['host_namespaces'], terminal=True)
        finished = datetime.fromisoformat(actual['State']['FinishedAt'].removesuffix('Z')+'+00:00').timestamp()
        require(kernel.get('registration_sha256') == self.registration_pin
            and self.work.started_ms <= kernel['collected_epoch_ns']/1e6 <= finished*1000
            <= terminal['finished_epoch']*1000 < self.work.deadline_ms,
            'F4_ONGOING_HOST_ACTUAL_ORIGINAL_WORK_KERNEL_TERMINAL_CLOCK')
        if publication:
            require(self.reg['mode'] in {'eth-rest', 'venue'}, 'F4_ONGOING_ARCHIVE_IDLE_CANNOT_PUBLISH')
            raw = pinned(folder/'cycle/input-proof.json', result['input_proof_sha256'], 16*MIB)
            self.charge('read_bytes', len(raw)); pins['cycle/input-proof.json'] = result['input_proof_sha256']
            raw = pinned(Path(profile.PHYSICAL)/'storage/_primus_metadata/release_manifest.json',
                self.reg['manifest_sha256'], 4*MIB); self.charge('read_bytes', len(raw))
        for name, pin in pins.items():
            raw = pinned(folder/name, pin, 64*MIB); self.charge('read_bytes', len(raw)); guard()
        receipt = dict(status='F4_ONGOING_FRESH_ACTUAL_HOST_CYCLE_AUTHENTICATED_NOT_PUBLICATION',
            container_id=cid, mode=self.reg['mode'], cycle=self.work.cycle, receipt_sha256=pins,
            source_zip_sha256=self.work.source_sha256, actual_terminal=actual,
            commissioning_certificate_sha256=self.work.certificate_sha256, daily_work_token=self.work.token,
            original_shared_work_still_pending=True, actual_users_tested=False,
            consumer_released=False, updater_commissioned=False)
        if write:
            self.charge('output_bytes', 256*1024)
            exclusive_json(folder/'host-terminal-authentication.json', receipt)
        return receipt

    def terminal_guard(self, work, *, actual, growth_bytes, now_ms):
        require(type(work) is ongoing.Work and work == self.work and type(actual) is bytes
            and type(now_ms) is int and type(growth_bytes) is int and growth_bytes >= 0,
            'F4_ONGOING_HOST_SETTLEMENT_SAME_WORK_AND_MEASURED_COSTS')
        checked = ongoing.daily.costs(**strict_json(actual))
        require(ongoing.encoded(checked) == actual and now_ms >= work.started_ms,
            'F4_ONGOING_HOST_EXACT_SETTLEMENT_ENCODING_AND_CLOCK')
        self.authenticate(publication=False, write=False)
        terminal = strict_json(bounded(self.folder/'terminal.json', 64*MIB))
        require(type(terminal.get('cpu_seconds_upper_bound')) in (int, float)
            and math.isfinite(terminal['cpu_seconds_upper_bound'])
            and checked['cpu_millis'] >= math.ceil(terminal['cpu_seconds_upper_bound']*1000),
            'F4_ONGOING_HOST_SETTLEMENT_INCLUDES_REAL_WORKER_CPU_UPPER_BOUND')
