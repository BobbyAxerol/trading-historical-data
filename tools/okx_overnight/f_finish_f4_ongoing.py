"""Post-commissioning admission in the ORIGINAL F4 shared day ledger.

No transport, scheduler, activation, ledger creation, finite lease or F deadline.
Only content/binding checks are implemented here. The mandatory authenticate
callback must verify actual frozen commissioning, qualified releases, kernel
profile, original growth baseline and source against retained physical proof;
hash-shaped caller data is NOT a green host/commissioning attestation.

The certificate covers all six eligible families, not failed A1/nonbook. Series
membership remains explicit: release of a dataset never authorizes arbitrary
instruments/endpoints. Callers still validate native request plans, fsynced wire
receipts, publication/CAS and actual terminal resource measurements. No reader
or existing finite transport silently acquires ongoing authority from this API.
Native trades and Nitro 1D have distinct shared Registry identities and an
exact one-page wire binding below. Actual source/journal/release validation
and whole-job commissioning remain required; this is not an updater grant.
"""
from dataclasses import dataclass
import hashlib
from pathlib import Path
import stat
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_meter as dual, n04_budget as daily
from tools.okx_overnight.f_finish_f4_pauses import Registry, Series

SCHEMA = 'HMD_F4_QUALIFIED_ONGOING_COMMISSION_V1'
ELIGIBLE = frozenset(('okx_core_history_v1', 'okx_ohlcv_1m_v1',
    'okx_futures_metrics_5m_v1', 'okx_daily_universe_v1',
    'okx_rfq_public_executions_v1', 'okx_nitro_market_history_v1'))
PROOFS = frozenset(('release_sha256', 'acceptance_sha256', 'reader_sha256',
    'acl_sha256', 'canary_sha256', 'scheduled_cycle_sha256', 'heartbeat_sha256',
    'alert_sha256'))
LINK_COLUMNS = ('token', 'finite_token', 'before_gets', 'state',
    'response_before', 'response_bytes')
MAX_CERTIFICATE = 256 * 1024


def ledger_identity(shared):
    """Existing main DB metadata only; never open, create or relocate a ledger."""
    require(type(shared) is daily.DailyLedger, 'F4_ONGOING_EXISTING_SHARED_LEDGER_ONLY')
    values = list(shared.db.execute('PRAGMA database_list'))
    names = [row for row in values if row[1] == 'main']
    require(len(names) == 1, 'F4_ONGOING_ONE_ORIGINAL_MAIN_LEDGER')
    path = Path(names[0][2])
    require(path.is_absolute() and path.resolve() == path,
        'F4_ONGOING_ORIGINAL_PHYSICAL_LEDGER_NOT_NEW_DAY_PATH')
    value = path.stat()
    require(stat.S_ISREG(value.st_mode), 'F4_ONGOING_EXISTING_REGULAR_LEDGER')
    return dict(path=str(path), device=value.st_dev, inode=value.st_ino)


@dataclass(frozen=True)
class Certificate:
    raw: bytes
    sha256: str

    def document(self):
        """A fresh copy; mutating it cannot edit the frozen certificate."""
        return strict_json(self.raw)


def certificate(raw, *, expected_sha256, activation, scope, source_sha256):
    """Validate pinned canonical CONTENT, not whether supplied proofs are real."""
    for value in (expected_sha256, activation, scope, source_sha256): daily.identifier(value)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_CERTIFICATE
        and hashlib.sha256(raw).hexdigest() == expected_sha256,
        'F4_ONGOING_FROZEN_COMMISSIONING_BYTES_AND_PIN')
    body = strict_json(raw)
    keys = {'schema', 'activation', 'scope_sha256', 'source_sha256', 'binding',
        'policy_sha256', 'ledger_identity', 'growth_baseline_sha256',
        'commissioning_sha256', 'host_profile_sha256', 'finite_settlement_sha256',
        'finite_worker_tokens', 'qualified_at_ms', 'datasets', 'series'}
    require(type(body) is dict and set(body) == keys and encoded(body) == raw
        and body['schema'] == SCHEMA and body['activation'] == activation
        and body['scope_sha256'] == scope and body['source_sha256'] == source_sha256
        and body['binding'] == dual.binding(activation, scope)
        and body['policy_sha256'] == dual.policy(scope),
        'F4_ONGOING_EXACT_FROZEN_SCOPE_SOURCE_AND_ORIGINAL_DAILY_POLICY')
    for key in ('growth_baseline_sha256', 'commissioning_sha256',
            'host_profile_sha256', 'finite_settlement_sha256'): daily.identifier(body[key])
    identity = body['ledger_identity']
    require(type(identity) is dict and set(identity) == {'path', 'device', 'inode'}
        and type(identity['path']) is str and Path(identity['path']).is_absolute()
        and all(type(identity[key]) is int and identity[key] >= 0 for key in ('device', 'inode')),
        'F4_ONGOING_FROZEN_ORIGINAL_LEDGER_IDENTITY')
    workers = body['finite_worker_tokens']
    require(type(workers) is list and 1 <= len(workers) <= 3 and len(set(workers)) == len(workers),
        'F4_ONGOING_ORIGINAL_COMMISSIONING_WORKERS_NOT_NEW_FINITE_LEASE')
    for value in workers: daily.identifier(value)
    require(type(body['qualified_at_ms']) is int and body['qualified_at_ms'] >= 0,
        'F4_ONGOING_EXACT_QUALIFICATION_CLOCK')
    datasets = body['datasets']
    require(type(datasets) is list and len(datasets) == len(ELIGIBLE)
        and all(type(item) is dict and set(item) == PROOFS | {'dataset_id'} for item in datasets)
        and {item['dataset_id'] for item in datasets} == ELIGIBLE,
        'F4_ONGOING_ALL_SIX_QUALIFIED_DATASETS_NO_FAILED_A1')
    for item in datasets:
        for key in PROOFS: daily.identifier(item[key])
    members = body['series']
    require(type(members) is list and 6 <= len(members) <= 4096
        and all(type(item) is list and len(item) == 4 for item in members),
        'F4_ONGOING_BOUNDED_EXACT_QUALIFIED_SERIES')
    series = [Series(*item) for item in members]
    require({item.dataset for item in series} == ELIGIBLE
        and not any(item.family == 'core' and item.kind in {'bars', 'mark'} for item in series)
        and len({item.key() for item in series}) == len(series),
        'F4_ONGOING_SIX_FAMILY_EXPLICIT_MEMBERSHIP_NO_A1_OR_DUPLICATES')
    return Certificate(raw, expected_sha256)


@dataclass(frozen=True)
class Work:
    certificate_sha256: str
    source_sha256: str
    token: str
    cycle: str
    day: int
    started_ms: int
    deadline_ms: int
    limits: bytes


class Admission:
    """Reuse the SAME DailyLedger/Registry across UTC days, without resetting it.

    authenticate(certificate, *, now_ms, phase) must raise unless actual
    commissioning/profile/release/source/baseline proof and exclusive worker
    coordination are verified externally. It returns None, never a green
    boolean/dict; a return value is NOT evidence of successful commissioning.
    Construction performs reads only and never certifies or starts an updater.
    """
    def __init__(self, shared, registry, *, frozen, authenticate, now_ms, work=None):
        require(type(shared) is daily.DailyLedger and type(registry) is Registry
            and registry.shared is shared and registry.db is shared.db
            and type(frozen) is Certificate and callable(authenticate),
            'F4_ONGOING_ORIGINAL_SHARED_REGISTRY_AND_EXTERNAL_AUTHENTICATOR')
        body = frozen.document()
        self.frozen = certificate(frozen.raw, expected_sha256=frozen.sha256,
            activation=body['activation'], scope=body['scope_sha256'], source_sha256=body['source_sha256'])
        self._certificate_sha256 = frozen.sha256
        self.shared = shared; self.db = shared.db; self.registry = registry
        self.authenticate = authenticate
        # A worker may attach ONLY the original host-reserved Work. This does
        # not reserve/reset it and the default admission still rejects pending
        # work. Unknown GETs cannot be adopted by constructing an Admission.
        require(work is None or type(work) is Work, 'F4_ONGOING_EXACT_HOST_RESERVED_WORK_ATTACHMENT')
        self._guard(now_ms, phase='admission', work=work)

    def _guard(self, now_ms, *, phase, work=None, get_token=None):
        body = self.frozen.document()
        require(type(self.frozen) is Certificate and self.frozen.sha256 == self._certificate_sha256
            and hashlib.sha256(self.frozen.raw).hexdigest() == self.frozen.sha256,
            'F4_ONGOING_UNCHANGED_FROZEN_CERTIFICATE')
        require(type(now_ms) is int and now_ms >= body['qualified_at_ms']
            and self.shared.binding == body['binding'] and self.shared.policy == body['policy_sha256']
            and self.registry.expected_binding == body['binding']
            and self.registry.expected_policy == body['policy_sha256']
            and ledger_identity(self.shared) == body['ledger_identity'],
            'F4_ONGOING_SAME_SCOPE_SOURCE_LEDGER_POLICY_AND_QUALIFIED_CLOCK')
        meta = self.registry._meta(now_ms)
        require(type(meta['growth_highwater']) is int and 0 <= meta['growth_highwater'] <= daily.GROWTH_CAP,
            'F4_ONGOING_ORIGINAL_CUMULATIVE_GROWTH_NOT_RESET_PER_DAY')
        self._finite_barrier(body)
        from tools.okx_overnight import f4r_stop
        retained=f4r_stop.approved.OLD_SHARED if f4r_stop.acknowledged(self.db,meta) else ''
        require(self.db.execute("SELECT 1 FROM reservations WHERE (state NOT IN ('PENDING','SETTLED') "
            "OR kind NOT IN ('work','get')) AND id!=? LIMIT 1",(retained,)).fetchone() is None,
            'F4_ONGOING_UNKNOWN_OR_OVERRUN_RETAINED_NO_NEW_ADMISSION')
        pending = list(self.db.execute("SELECT id,kind FROM reservations WHERE state='PENDING' LIMIT 4"))
        allowed = set()
        if work is not None:
            self._work(work, live_ms=now_ms); allowed.add((work.token, 'work'))
        if get_token is not None: allowed.add((daily.identifier(get_token), 'get'))
        require({(row['id'], row['kind']) for row in pending} <= allowed and len(pending) <= 2,
            'F4_ONGOING_PENDING_OR_FOREIGN_RESERVATION_MUST_BE_RESOLVED')
        require(self.authenticate(self.frozen, now_ms=now_ms, phase=phase) is None,
            'F4_ONGOING_EXTERNAL_PROOF_VALIDATOR_MUST_RAISE_NOT_RETURN_GREEN_BOOLEAN')

    def _finite_barrier(self, body):
        """No finite DB/lease/deadline; require retained dual debits complete."""
        schema = self.db.execute("SELECT type FROM sqlite_schema WHERE name='f4_finite_links'").fetchone()
        columns = list(self.db.execute('PRAGMA table_info(f4_finite_links)'))
        require(schema is not None and schema[0] == 'table'
            and tuple(row['name'] for row in columns) == LINK_COLUMNS
            and tuple(row['name'] for row in columns if row['pk']) == ('token',)
            and not self.db.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' "
                "AND tbl_name='f4_finite_links'").fetchone(),
            'F4_ONGOING_ORIGINAL_FINITE_LINK_SCHEMA_REQUIRED_NO_CREATE_OR_RESET')
        rows = self.db.execute('SELECT l.*,r.kind,r.state AS reservation_state,r.actual '
            'FROM f4_finite_links l LEFT JOIN reservations r ON r.id=l.token LIMIT 4001')
        from tools.okx_overnight import f4r_context as context
        import os
        retained=set();own_count=0
        if os.environ.get(context.KEY) in context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4commission_network import retained_links
            rows=list(rows)
            retained=retained_links(rows,require_renewal=True)
        count = 0
        for row in rows:
            count += 1
            daily.identifier(row['token']); daily.identifier(row['finite_token'])
            own_count+=int(row['finite_token'] in body['finite_worker_tokens'])
            require(count <= 4000 and row['finite_token'] in set(body['finite_worker_tokens'])|retained
                and row['state'] == 'RESPONSE_DEBITED' and row['kind'] == 'get'
                and row['reservation_state'] == 'SETTLED' and row['actual'] is not None
                and all(type(row[key]) is int and row[key] >= 0
                    for key in ('before_gets', 'response_before', 'response_bytes')),
                'F4_ONGOING_PENDING_UNKNOWN_OR_FOREIGN_FINITE_LINK_RETAINED')
            actual = daily.costs(**strict_json(row['actual']))
            require(actual['requests'] == 1 and actual['response_bytes'] == row['response_bytes']
                and all(actual[key] == 0 for key in daily.CAPS if key not in {'requests', 'response_bytes'}),
                'F4_ONGOING_ORIGINAL_FINITE_RESPONSE_AND_DAILY_SETTLEMENT_MUST_MATCH')
        require(count > 0, 'F4_ONGOING_ACTUAL_COMMISSIONING_LINKS_NOT_EMPTY_FIXTURE_CLAIM')
        if retained:require(own_count>0,'F4COMMISSION_CURRENT_CANARY_AND_SCHEDULED_LINKS_REQUIRED')

    def _item(self, cycle, day, limits):
        return hashlib.sha256(encoded([SCHEMA, self.frozen.sha256,
            self.frozen.document()['source_sha256'], cycle, day, strict_json(limits)])).hexdigest()

    def reserve_work(self, *, cycle, limits, now_ms):
        daily.identifier(cycle); checked = daily.costs(**limits)
        self._guard(now_ms, phase='work_admission')
        raw = encoded(checked); day = now_ms // daily.DAY
        result = self.shared.reserve(kind='work', cycle=cycle,
            item=self._item(cycle, day, raw), limits=checked, now_ms=now_ms)
        value = Work(self.frozen.sha256, self.frozen.document()['source_sha256'],
            result['token'], cycle, day, now_ms, result['deadline_ms'], raw)
        self._guard(now_ms, phase='work_reserved', work=value)
        return value

    def _work(self, work, *, live_ms=None, settlement=False):
        require(type(work) is Work and work.certificate_sha256 == self.frozen.sha256
            and work.source_sha256 == self.frozen.document()['source_sha256']
            and type(work.day) is int and type(work.started_ms) is int
            and work.day == work.started_ms // daily.DAY and type(work.deadline_ms) is int
            and type(work.limits) is bytes and encoded(daily.costs(**strict_json(work.limits))) == work.limits,
            'F4_ONGOING_UNMUTATED_CERTIFICATE_SOURCE_DAY_WORK_LEASE')
        daily.identifier(work.token); daily.identifier(work.cycle)
        row = self.db.execute('SELECT * FROM reservations WHERE id=?', (work.token,)).fetchone()
        require(row is not None and row['kind'] == 'work'
            and row['state'] in ({'PENDING', 'SETTLED'} if settlement else {'PENDING'})
            and (row['cycle'], row['day'], row['started_ms'], row['deadline_ms'], row['reserved'], row['item'])
            == (work.cycle, work.day, work.started_ms, work.deadline_ms, work.limits.decode(),
                self._item(work.cycle, work.day, work.limits)),
            'F4_ONGOING_EXACT_ORIGINAL_PENDING_WORK_RESERVATION')
        limits = strict_json(work.limits)
        require(row['ordinal'] == 0 and limits['requests'] == limits['response_bytes'] == 0
            and limits['wall_millis'] > 60000
            and work.deadline_ms == min((work.day + 1) * daily.DAY,
                work.started_ms + limits['wall_millis']) - 60000
            and work.token == hashlib.sha256(encoded([self.shared.binding, 'work',
                work.cycle, row['item'], 0])).hexdigest(),
            'F4_ONGOING_ORIGINAL_DAILY_DERIVED_TOKEN_LIMITS_AND_DEADLINE')
        if live_ms is not None:
            require(work.started_ms <= live_ms < work.deadline_ms and live_ms // daily.DAY == work.day,
                'F4_ONGOING_WORK_DEADLINE_OR_UTC_DAY_CHANGED_NO_FETCH')
        return row

    def request_ledger(self, work, *, series, request_sha256, now_ms):
        require(type(series) is Series and list((series.family, series.dataset, series.kind, series.identity))
            in self.frozen.document()['series'], 'F4_ONGOING_EXACT_QUALIFIED_SERIES_NOT_DATASET_WILDCARD')
        series.key(); daily.identifier(request_sha256)
        self._guard(now_ms, phase='request_binding', work=work)
        self.registry.assert_open(series, now_ms=now_ms)
        return RequestLedger(self, work, series, request_sha256)

    def settle_work(self, work, *, actual, growth_bytes, now_ms, terminal_guard):
        """Debit actual stopped work, including overruns; never refund on failure.

        terminal_guard(work, *, actual, growth_bytes, now_ms) must authenticate
        actual container/process exit and these EXACT accounting values, not a
        generated success receipt. actual is immutable canonical cost bytes;
        pending-work wall includes elapsed time, exactly as DailyLedger debits.
        Expired admission/profile must not erase consumed cost. Pending GETs
        must first retain/settle their original response evidence.
        """
        checked = daily.costs(**actual)
        row = self._work(work, settlement=True)
        require(type(growth_bytes) is int and 0 <= growth_bytes <= 2**63 - 1
            and type(now_ms) is int and now_ms >= work.started_ms,
            'F4_ONGOING_EXACT_MEASURED_GROWTH_AND_TERMINAL_CLOCK')
        if row['state'] == 'PENDING':
            checked['wall_millis'] = max(checked['wall_millis'], now_ms - work.started_ms)
        require(callable(terminal_guard) and self.db.execute(
            "SELECT 1 FROM reservations WHERE kind='get' AND state='PENDING' LIMIT 1").fetchone() is None,
            'F4_ONGOING_ACTUAL_TERMINAL_PROOF_AND_NO_UNKNOWN_GET_BEFORE_WORK_SETTLEMENT')
        require(terminal_guard(work, actual=encoded(checked),
            growth_bytes=growth_bytes, now_ms=now_ms) is None,
            'F4_ONGOING_TERMINAL_VALIDATOR_MUST_RAISE_NOT_RETURN_GREEN_BOOLEAN')
        return self.shared.settle(work.token, actual=checked, growth_bytes=growth_bytes, now_ms=now_ms)


@dataclass(frozen=True)
class RequestLedger:
    """N04 JsonWire accounting protocol for ONE externally validated request.

    No transport authority by itself. CycleLedger supplies an explicit exact
    ongoing dispatcher, never substitution for a finite CommissionLedger.
    """
    admission: Admission
    work: Work
    series: Series
    request_sha256: str

    @property
    def shared(self): return self.admission.shared

    @property
    def db(self): return self.admission.db

    def reserve(self, *, kind, cycle, item, limits, now_ms):
        require(kind == 'get' and cycle == self.work.cycle and item == self.request_sha256,
            'F4_ONGOING_BOUND_NATIVE_REQUEST_AND_ORIGINAL_WORK_CYCLE_ONLY')
        self.admission._guard(now_ms, phase='get_admission', work=self.work)
        self.shared_check(now_ms)
        result = self.shared.reserve(kind=kind, cycle=cycle, item=item, limits=limits, now_ms=now_ms)
        self.admission._guard(now_ms, phase='get_reserved', work=self.work, get_token=result['token'])
        return result

    def shared_check(self, now_ms):
        require(list((self.series.family, self.series.dataset, self.series.kind, self.series.identity))
            in self.admission.frozen.document()['series'], 'F4_ONGOING_REQUEST_SERIES_STILL_QUALIFIED')
        self.admission.registry.assert_open(self.series, now_ms=now_ms)

    def _original(self, token):
        daily.identifier(token); parent = self.admission._work(self.work, settlement=True)
        row = self.db.execute('SELECT * FROM reservations WHERE id=?', (token,)).fetchone()
        require(row is not None and row['kind'] == 'get' and row['cycle'] == self.work.cycle
            and row['item'] == self.request_sha256 and row['day'] == self.work.day
            and self.work.started_ms <= row['started_ms'] < self.work.deadline_ms
            and row['state'] in {'PENDING', 'SETTLED'}
            and (parent['state'] == 'PENDING' or row['state'] == 'SETTLED')
            and not self.db.execute('SELECT 1 FROM f4_finite_links WHERE token=?', (token,)).fetchone(),
            'F4_ONGOING_ORIGINAL_REQUEST_RESERVATION_NOT_FINITE_OR_FOREIGN')
        require(row['ordinal'] in (0, 1) and row['deadline_ms'] == (row['day'] + 1) * daily.DAY - 60000
            and token == hashlib.sha256(encoded([self.shared.binding, 'get', self.work.cycle,
                self.request_sha256, row['ordinal']])).hexdigest(),
            'F4_ONGOING_ORIGINAL_DAILY_GET_TOKEN_AND_DEADLINE')
        return row

    def defer_get(self, token, **kwargs):
        self._original(token)
        return self.shared.defer_get(token, **kwargs)

    def settle(self, token, *, actual, growth_bytes, now_ms):
        # Pause/expiry/authentication failures block NEW admission, not durable
        # debit of an already consumed original response. JsonWire owes its real
        # fsynced receipt verification; accounting alone proves no market data.
        self._original(token)
        return self.shared.settle(token, actual=actual, growth_bytes=growth_bytes, now_ms=now_ms)


class CycleLedger:
    """Explicit ongoing accounting dispatcher for an ORIGINAL VenueWire.

    This is NOT a transport, finite CommissionLedger or native request grant.
    VenueWire binds each exact validated path/params/Series before reserve or
    recovery. Its immutable plan and original journal cursor checks still run.
    Every request keeps its own RequestLedger and shared daily attempt limit.
    """
    __slots__ = ('admission', 'work', 'clock_ms', '_bound', '_work_token', '_certificate')

    def __init__(self, admission, work, *, clock_ms=None):
        require(type(admission) is Admission and type(work) is Work
            and (clock_ms is None or callable(clock_ms)),
            'F4_ONGOING_CYCLE_EXACT_ADMISSION_WORK_AND_CLOCK')
        self.admission, self.work = admission, work
        self.clock_ms = clock_ms if clock_ms is not None else lambda: time.time_ns()//1000000
        self._bound = None; self._work_token = work.token
        self._certificate = admission.frozen.sha256
        self.guard(self.clock_ms(), phase='cycle_attachment')

    @property
    def shared(self): return self.admission.shared

    @property
    def db(self): return self.admission.db

    @property
    def registry(self): return self.admission.registry

    def _pending(self):
        rows = list(self.db.execute("SELECT id,cycle,item FROM reservations "
            "WHERE kind='get' AND state='PENDING' LIMIT 2"))
        require(len(rows) <= 1 and all(row['cycle'] == self.work.cycle for row in rows),
            'F4_ONGOING_NO_FOREIGN_OR_MULTIPLE_PENDING_GET')
        return rows[0] if rows else None

    def guard(self, now_ms=None, *, phase='cycle'):
        require(type(self.admission) is Admission and type(self.work) is Work
            and self.work.token == self._work_token
            and self.admission.frozen.sha256 == self._certificate,
            'F4_ONGOING_CYCLE_UNCHANGED_ORIGINAL_ADMISSION_WORK_AND_CERTIFICATE')
        now_ms = self.clock_ms() if now_ms is None else now_ms
        pending = self._pending()
        if pending is not None:
            require(type(self._bound) is RequestLedger
                and self._bound.request_sha256 == pending['item'],
                'F4_ONGOING_PENDING_GET_MUST_HAVE_EXACT_OWN_BOUND_REQUEST')
            self._bound._original(pending['id'])
        self.admission._guard(now_ms, phase=phase, work=self.work,
            get_token=None if pending is None else pending['id'])

    def bind_request(self, path, params, *, series):
        """Accounting binding AFTER exact VenueWire validation; never an ACL."""
        require(type(path) is str and path.startswith('/api/v5/') and len(path) <= 128
            and type(params) is dict and 0 < len(params) <= 16
            and all(type(k) is type(v) is str and 0 < len(k) <= 64 and 0 < len(v) <= 256
                for k, v in params.items()) and type(series) is Series
            and [series.family, series.dataset, series.kind, series.identity]
                in self.admission.frozen.document()['series'],
            'F4_ONGOING_CYCLE_EXACT_VALIDATED_PUBLIC_REQUEST_AND_QUALIFIED_SERIES')
        series.key()
        request = hashlib.sha256(encoded([path, params])).hexdigest()
        bound = RequestLedger(self.admission, self.work, series, request)
        pending = self._pending()
        if pending is not None:
            require(pending['item'] == request,
                'F4_ONGOING_PENDING_REQUEST_CANNOT_BE_REBOUND_TO_ANOTHER_PAGE')
            bound._original(pending['id'])
        self.admission._guard(self.clock_ms(), phase='cycle_request_binding', work=self.work,
            get_token=None if pending is None else pending['id'])
        self.admission.registry.assert_open(series, now_ms=self.clock_ms())
        self._bound = bound

    def _request(self, *, token=None):
        require(type(self._bound) is RequestLedger
            and self._bound.admission is self.admission and self._bound.work is self.work,
            'F4_ONGOING_EXACT_VALIDATED_REQUEST_REQUIRED_BEFORE_ACCOUNTING')
        if token is not None: self._bound._original(token)
        return self._bound

    def reserve(self, *, kind, cycle, item, limits, now_ms):
        self.guard(now_ms, phase='cycle_get_admission')
        return self._request().reserve(kind=kind, cycle=cycle, item=item, limits=limits, now_ms=now_ms)

    def defer_get(self, token, **kwargs):
        return self._request(token=token).defer_get(token, **kwargs)

    def settle(self, token, *, actual, growth_bytes, now_ms):
        # Original durable response debit is owed even after a pause/expiry;
        # RequestLedger independently verifies original reservation ownership.
        return self._request(token=token).settle(token, actual=actual,
            growth_bytes=growth_bytes, now_ms=now_ms)

    def response_proof(self, token, *, response_bytes):
        require(type(response_bytes) is int and response_bytes >= 0,
            'F4_ONGOING_EXACT_ORIGINAL_RESPONSE_BYTE_COUNT')
        row = self._request(token=token)._original(token)
        require(row['state'] == 'SETTLED' and row['actual'] is not None
            and daily.costs(**strict_json(row['actual'])) == daily.costs(requests=1,response_bytes=response_bytes),
            'F4_ONGOING_ORIGINAL_SETTLED_SHARED_RESPONSE_REQUIRED')
        return dict(original_accounting_mode='ongoing', original_shared_state='SETTLED',
            original_work_token=self.work.token, commissioning_certificate_sha256=self._certificate)


def native_page_wire(admission, work, page, *, root, clock_ms, guard, growth,
        authenticate_request, transport):
    """Bind ONE reviewed native request to original ongoing accounting/wire.

    authenticate_request(page, *, certificate, work) must prove the exact
    immutable published scope/frontier and ORIGINAL next journal cursor;
    hashing params or a green boolean is not evidence. No default transport
    or callback, no new ledger, and no finite CommissionLedger substitution.
    The original event/UTC-bar normalizers, Parquet and release gates remain
    separate; in particular the old N04 stage still cannot process trades.
    """
    from tools.okx_overnight.f_finish_f4_native_page import NativePage
    from tools.okx_overnight.f_finish_f4_venue import VenueWire
    require(type(admission) is Admission and type(page) is NativePage
        and callable(authenticate_request), 'F4_ONGOING_NATIVE_EXACT_REVIEWED_PAGE_REQUIRED')
    spreads=(page.identity,) if page.kind in {'candles_1m','candles_1Dutc'} else ()
    series=page.admit(now_ms=clock_ms(),spreads=spreads)
    require(authenticate_request(page,certificate=admission.frozen,work=work) is None,
        'F4_ONGOING_NATIVE_REQUEST_VALIDATOR_MUST_RAISE_NOT_GREEN_BOOLEAN')
    ledger=admission.request_ledger(work,series=series,request_sha256=page.item(),now_ms=clock_ms())
    def revalidate(candidate):
        require(candidate==page,'F4_ONGOING_NATIVE_UNCHANGED_ONE_PAGE_PLAN')
        return authenticate_request(candidate,certificate=admission.frozen,work=work)
    return VenueWire(venue_windows=(),native_pages=(page,),pauses=admission.registry,
        ledger=ledger,root=root,cycle=work.cycle,clock_ms=clock_ms,
        guard=guard,growth=growth,spreads=spreads,transport=transport,native_authenticate=revalidate)
