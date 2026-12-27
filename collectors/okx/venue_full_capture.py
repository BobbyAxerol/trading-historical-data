"""Finite V06 native history capture, independent of the frozen S1/T1 worker.

This module supplies no runtime authority, launcher, canonical writer or timer.
The caller owns the immutable authority, kernel/resource/volume/health guards,
all-output/read/CPU/deadline accounting, and admission under the approved IO
exception. Every public attempt is reserved durably before IO. Raw delivery is
retained until the exact journal page is committed, including across a crash.
"""
from __future__ import annotations

from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request as HttpRequest, build_opener

from .catalog import QualificationError
from .client import NoRedirect, SourceError, decode_envelope, retry_after_seconds
from .history_ingest import exclusive_file
from .numeric_archive import atomic_json, sha, sync_dir
from .venue_bars import Instrument, METRIC_ROUTES, MINUTE, RATIO_FIELDS, require
from .venue_journal import Request, VenueJournal, encoded
from .venue_native_rest import CORE5, MinuteRequest, NativeMinuteJournal

MIB, GIB = 1024**2, 1024**3
TRANSPORT_CAPS = dict(attempts=150000, response_bytes=16*GIB, page_response_bytes=2*MIB)
METRIC_KINDS = ('open_interest', *RATIO_FIELDS)
CORE_IDS = {base+'-USDT-SWAP' for base in CORE5}
MINUTE_IDS = CORE_IDS | {'BTC-USDT', 'ETH-USDT'}
TERMINAL = {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}


def _hash(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def _safe_code(exc):
    value = str(exc)
    return value if isinstance(exc, QualificationError) and re.fullmatch('[A-Z0-9_]{1,160}', value) else type(exc).__name__


def validate_request(path, params):
    """Only new V06 native candles, core5 native metrics and current registry."""
    require(isinstance(params, dict) and all(isinstance(key, str) and isinstance(value, str)
        and len(value) <= 256 and not any(ord(c) < 32 for c in value)
        for key, value in params.items()), 'V06_PUBLIC_PARAMETERS')
    if path == '/api/v5/public/instruments':
        require(set(params) == {'instType'} and params['instType'] in {'SPOT', 'SWAP', 'FUTURES'},
            'V06_CURRENT_REGISTRY_SCOPE')
        return
    if path == '/api/v5/market/history-candles':
        require(set(params) == {'instId', 'bar', 'limit', 'after', 'before'}
            and params['bar'] == '1m' and params['limit'] == '300', 'V06_MINUTE_PARAMETERS')
        symbol = params['instId']
        require(symbol in MINUTE_IDS or re.fullmatch(r'(BTC|ETH)-USD-[0-9]{6}', symbol),
            'V06_MINUTE_EXPLICIT_SYMBOL')
        if symbol not in MINUTE_IDS:
            import datetime as dt
            try:
                dt.datetime.strptime(symbol.rsplit('-', 1)[1], '%y%m%d')
            except ValueError:
                raise QualificationError('V06_INVALID_DELIVERY_DATE') from None
        require(params['after'].isdigit() and params['before'].isdigit()
            and 0 < int(params['before']) < int(params['after'])
            and int(params['after']) % MINUTE == 0
            and (int(params['before'])+1) % MINUTE == 0, 'V06_MINUTE_CURSOR_GRID')
        return
    require(path in {METRIC_ROUTES[kind] for kind in METRIC_KINDS}
        and set(params) == {'instId', 'period', 'limit', 'end'}
        and params['instId'] in CORE_IDS and params['period'] == '5m'
        and params['limit'] == '100' and params['end'].isdigit()
        and int(params['end']) > 0 and int(params['end']) % (5*MINUTE) == 0,
        'V06_NATIVE_CORE5_METRIC_ROUTE')


class FullCaptureTransport:
    """Persistent one-writer GET budget and an unacknowledged delivery bridge.

    A completely received 429/5xx is charged and retained, then may be retried
    at most twice within the SAME clock/caps. Unknown network reservations are
    never refunded or automatically retried. No redirects, proxies or auth.
    Caller guards enforce aggregate disk/read/CPU/deadline, not just HTTP bytes.
    """
    def __init__(self, root, guard, *, authority_sha256, caps=None, opener=None,
                 clock=time.monotonic, sleep=time.sleep, wallclock=time.time):
        require(isinstance(authority_sha256, str) and re.fullmatch('[a-f0-9]{64}', authority_sha256),
            'V06_TRANSPORT_AUTHORITY_PIN')
        supplied = {} if caps is None else caps
        require(isinstance(supplied, dict) and not set(supplied)-set(TRANSPORT_CAPS), 'V06_CAP_KEYS')
        self.caps = TRANSPORT_CAPS | supplied
        require(all(type(v) is int and 0 < v <= TRANSPORT_CAPS[k] for k, v in self.caps.items())
            and self.caps['page_response_bytes'] > 1, 'V06_FINITE_TRANSPORT_CAPS')
        self.root = Path(root).absolute()
        require(self.root.resolve() == self.root and not self.root.is_symlink(), 'V06_TRANSPORT_PHYSICAL_ROOT')
        self.guard, self.clock, self.sleep, self.wallclock = guard, clock, sleep, wallclock
        self.opener = opener if opener is not None else build_opener(ProxyHandler({}), NoRedirect())
        guard()
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = os.fdopen(os.open(self.root/'writer.lock', os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW, 0o640), 'r+')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
            require(not (self.root/'responses').is_symlink(), 'V06_RESPONSE_DIRECTORY_SYMLINK')
            (self.root/'responses').mkdir(exist_ok=True)
            self.budget = self.root/'budget.json'
            require(not self.budget.is_symlink(), 'V06_BUDGET_SYMLINK')
            if self.budget.exists():
                require(self.budget.stat().st_size <= 65536, 'V06_BUDGET_BYTE_CAP')
                self._state = json.loads(self.budget.read_bytes())
                require(self._state.get('contract') == 'hmd-v06-transport-v1'
                    and self._state.get('authority_sha256') == authority_sha256
                    and self._state.get('caps') == self.caps, 'V06_BUDGET_IMMUTABLE_BINDING')
            else:
                self._state = dict(contract='hmd-v06-transport-v1', authority_sha256=authority_sha256,
                    caps=self.caps, attempts=0, response_bytes=0, reserved_bytes=0,
                    last_started=None, metric_last_started=None, route_last={}, pending=None, delivery=None)
                self._save()
            self._validate()
            accounting_path = self.root/'capture-accounting.sqlite'
            require(not accounting_path.is_symlink(), 'V06_ACCOUNTING_SQLITE_SYMLINK')
            self.accounting = sqlite3.connect(accounting_path)
            self.accounting.execute('PRAGMA journal_mode=DELETE')
            self.accounting.execute('PRAGMA synchronous=FULL')
            self.accounting.execute('PRAGMA cache_size=-1024')
            self.accounting.executescript('''CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY,charged INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS totals(id INTEGER PRIMARY KEY,output_bytes INTEGER NOT NULL,decoded_bytes INTEGER NOT NULL);
                INSERT OR IGNORE INTO totals VALUES(1,0,0);''')
            self.accounting.commit()
        except BaseException:
            self.lock.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if hasattr(self, 'accounting'):
            self.accounting.close()
        self.lock.close()

    @property
    def state(self):
        return json.loads(json.dumps(self._state))

    @property
    def delivery(self):
        return self.state['delivery']

    def resources(self):
        """O(1) conservative retained known-file accounting; no allocation walk.

        Fixed journal SQLite/WAL/SHM and all outer launcher/source/log bytes
        remain in the caller's accounting. Unknown HTTP reservations stay fully
        charged. A metadata allocation allowance covers each HTTP receipt/body.
        """
        output, decoded = self.accounting.execute('SELECT output_bytes,decoded_bytes FROM totals WHERE id=1').fetchone()
        own_db = 0
        for suffix in ('', '-journal', '-wal', '-shm'):
            path = self.root/('capture-accounting.sqlite'+suffix)
            if path.exists():
                info = path.stat(); own_db += max(info.st_size, info.st_blocks*512)
        return dict(output_bytes=self._state['response_bytes']+self._state['reserved_bytes']
            +self._state['attempts']*8192+output+own_db, decoded_bytes=decoded)

    def account_journal_page(self, journal, raw_path, *, decode_bytes=0):
        """Charge new/raw/partial files even when normalisation or commit fails."""
        paths = (raw_path, raw_path.with_suffix('.parquet'), raw_path.with_suffix('.parquet.partial'))
        with self.accounting:
            for path in paths:
                if not path.exists():
                    continue
                require(not path.is_symlink(), 'V06_ACCOUNTED_PAGE_SYMLINK')
                info = path.stat(); size = max(info.st_size, info.st_blocks*512)+4096
                key = str(path.absolute())
                old = self.accounting.execute('SELECT charged FROM files WHERE path=?', (key,)).fetchone()
                delta = max(0, size-(old[0] if old else 0))
                self.accounting.execute('INSERT OR REPLACE INTO files VALUES(?,?)', (key, max(size, old[0] if old else 0)))
                self.accounting.execute('UPDATE totals SET output_bytes=output_bytes+? WHERE id=1', (delta,))
            require(type(decode_bytes) is int and decode_bytes >= 0, 'V06_DECODE_ACCOUNTING')
            self.accounting.execute('UPDATE totals SET decoded_bytes=decoded_bytes+? WHERE id=1', (decode_bytes,))

    def _validate(self):
        require(self._state['caps'] == self.caps and all(type(self._state[k]) is int and self._state[k] >= 0
            for k in ('attempts', 'response_bytes', 'reserved_bytes'))
            and self._state['attempts'] <= self.caps['attempts']
            and self._state['response_bytes']+self._state['reserved_bytes'] <= self.caps['response_bytes'],
            'V06_CUMULATIVE_TRANSPORT_COUNTERS')
        require((self._state['pending'] is None) == (self._state['reserved_bytes'] == 0),
            'V06_RESERVATION_STATE')
        require(isinstance(self._state['route_last'], dict) and len(self._state['route_last']) <= 6,
            'V06_ROUTE_CLOCK_COUNT')
        clocks = [self._state['last_started'], self._state['metric_last_started'], *self._state['route_last'].values()]
        require(all(v is None or type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in clocks),
            'V06_SAVED_MONOTONIC_CLOCKS')

    def _save(self):
        require(not self.budget.is_symlink() and not self.budget.with_name('budget.json.tmp').is_symlink(),
            'V06_SAFE_BUDGET_REPLACEMENT')
        atomic_json(self.budget, self._state)

    def _guard(self):
        self.guard()
        require(self.root.resolve() == self.root and not self.root.is_symlink()
            and not (self.root/'responses').is_symlink(), 'V06_TRANSPORT_ROOT_CHANGED')
        self._validate()

    def _wait(self, seconds):
        require(math.isfinite(seconds) and 0 <= seconds <= 120, 'V06_BOUNDED_BACKOFF')
        stop = self.clock()+seconds
        loops = 0
        while True:
            self._guard()
            # Guard/accounting can cross the deadline after an earlier clock
            # read. Calculate once after the guard, never sleep a negative
            # duration when sub-millisecond scheduling advances the clock.
            remaining = stop-self.clock()
            if remaining <= 0:
                break
            self.sleep(min(0.5, remaining))
            loops += 1
            require(loops <= 1000, 'V06_WAIT_CLOCK_NOT_ADVANCING')
        self._guard()

    def _reserve(self, path, params, checkpoint):
        self._guard()
        require(self._state['pending'] is None, 'V06_UNKNOWN_RESERVATION_RETAINED')
        require(self._state['delivery'] is None, 'V06_UNACKNOWLEDGED_RESPONSE_NO_NEW_GET')
        reserve = self.caps['page_response_bytes']
        require(self._state['attempts'] < self.caps['attempts']
            and self._state['response_bytes']+reserve <= self.caps['response_bytes'], 'V06_GET_OR_RESPONSE_CAP')
        now = self.clock()
        require(type(now) in (int, float) and math.isfinite(now) and now >= 0, 'V06_MONOTONIC_CLOCK')
        metric = path in METRIC_ROUTES.values()
        clocks = [(self._state['last_started'], 0.25), (self._state['route_last'].get(path), 0.5 if metric else 0.25)]
        if metric:
            clocks.append((self._state['metric_last_started'], 0.5))
        if path == '/api/v5/public/instruments':
            clocks.append((self._state['route_last'].get(path), 1.01))
        for old, _ in clocks:
            require(old is None or now >= old, 'V06_MONOTONIC_DOMAIN_CHANGED')
        wait = max([0.0]+[old+step-now for old, step in clocks if old is not None])
        if wait:
            self._wait(wait)
        self._guard()
        attempt = self._state['attempts']+1
        event = dict(attempt=attempt, path=path, params=dict(params), checkpoint=checkpoint,
            reserved_bytes=reserve, status='RESERVED_BEFORE_GET')
        self._state.update(attempts=attempt, reserved_bytes=reserve, pending=event, last_started=self.clock())
        self._state['route_last'][path] = self._state['last_started']
        if metric:
            self._state['metric_last_started'] = self._state['last_started']
        self._save()
        receipt = self.root/'responses'/f'{attempt:06d}.json'
        exclusive_file(receipt, encoded(event))
        return event, receipt

    def _retained_delivery(self, path, params, checkpoint):
        saved = self._state['delivery']
        require(saved['path'] == path and saved['params'] == params and saved['checkpoint'] == checkpoint,
            'V06_UNACKNOWLEDGED_DELIVERY_CONTEXT')
        relative = saved['body_path']
        require(re.fullmatch(r'responses/[0-9]{6}\.body\.json', relative), 'V06_DELIVERY_RELATIVE_PATH')
        body = self.root/relative
        require(not body.is_symlink() and body.is_file() and body.stat().st_size == saved['bytes']
            and body.stat().st_size < self.caps['page_response_bytes'], 'V06_DELIVERY_RETAINED_SIZE')
        raw = body.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == saved['sha256'], 'V06_DELIVERY_RETAINED_HASH')
        decode_envelope(raw)
        return raw, saved['observed_ms']

    def acknowledge(self, response_sha256):
        """Call only AFTER caller has fsynced/committed the exact raw response."""
        self._guard()
        require(self._state['delivery'] is not None
            and self._state['delivery']['sha256'] == response_sha256, 'V06_ACK_EXACT_RESPONSE')
        self._state['delivery'] = None
        self._save()

    def json(self, path, params, *, checkpoint=None):
        validate_request(path, params)
        require(checkpoint is None or isinstance(checkpoint, dict) and set(checkpoint) == {'journal', 'binding', 'page'}
            and checkpoint['journal'] in {'minute', 'metrics'}
            and isinstance(checkpoint['binding'], str) and re.fullmatch('[a-f0-9]{64}', checkpoint['binding'])
            and type(checkpoint['page']) is int and checkpoint['page'] >= 0, 'V06_DELIVERY_CHECKPOINT')
        self._guard()
        if self._state['delivery'] is not None:
            return self._retained_delivery(path, params, checkpoint)
        for retry in range(3):
            event, receipt = self._reserve(path, params, checkpoint)
            partial = self.root/'responses'/f'{event["attempt"]:06d}.partial'
            body = partial.with_suffix('.body.json')
            reserve, count, digest = event['reserved_bytes'], 0, hashlib.sha256()
            try:
                url = 'https://www.okx.com'+path+'?'+urlencode(sorted(params.items()))
                request = HttpRequest(url, headers={'Accept': 'application/json', 'Accept-Encoding': 'identity',
                    'User-Agent': 'primus-hmd-v06/1'}, method='GET')
                try:
                    response = self.opener.open(request, timeout=20)
                except HTTPError as exc:
                    response = exc
                with response:
                    self._guard()
                    status = getattr(response, 'status', getattr(response, 'code', None))
                    headers = response.headers
                    require(not hasattr(response, 'geturl') or response.geturl() == url, 'V06_REDIRECT_FORBIDDEN')
                    require(headers.get('Content-Encoding', 'identity').lower() == 'identity'
                        and not headers.get('Content-Range'), 'V06_ENCODING_OR_RANGE')
                    length = headers.get('Content-Length')
                    if length is not None:
                        require(re.fullmatch('[0-9]{1,12}', length) and int(length) < reserve, 'V06_DECLARED_RESPONSE_CAP')
                        length = int(length)
                    with partial.open('xb') as stream:
                        try:
                            while True:
                                self._guard()
                                asked = min(65536, reserve-count)
                                require(asked > 0, 'V06_RESPONSE_BYTE_CAP')
                                block = response.read(asked)
                                require(isinstance(block, bytes) and len(block) <= asked, 'V06_BOUNDED_HTTP_READ')
                                if not block:
                                    break
                                stream.write(block); digest.update(block); count += len(block)
                                require(count < reserve, 'V06_RESPONSE_BYTE_CAP')
                        finally:
                            stream.flush(); os.fsync(stream.fileno())
                    require(length is None or length == count, 'V06_TRUNCATED_BODY')
                    os.rename(partial, body); sync_dir(body.parent)
                    raw = body.read_bytes()
                    event.update(http_status=status, bytes=count, sha256=digest.hexdigest(),
                        body_path=str(body.relative_to(self.root)), observed_ms=int(self.wallclock()*1000),
                        content_type=headers.get_content_type(), status='RECEIVED_COMPLETE_RETAINED')
                    retry_after = retry_after_seconds(headers.get('Retry-After'))
                    retryable = status == 429 or type(status) is int and 500 <= status <= 599
                    source_error = None
                    if status == 200:
                        require(headers.get_content_type() == 'application/json', 'V06_JSON_MIME')
                        try:
                            decode_envelope(raw)
                        except SourceError as exc:
                            source_error, retryable = exc, exc.retryable
                    # Fully read HTTP errors are known bytes, not unknown refunds.
                    self._state.update(response_bytes=self._state['response_bytes']+count,
                        reserved_bytes=0, pending=None)
                    success = status == 200 and source_error is None
                    if success:
                        self._state['delivery'] = dict(event)
                    event['status'] = 'DELIVERY_AWAITING_DURABLE_CURSOR' if success else 'SOURCE_ERROR_RETAINED'
                    atomic_json(receipt, event); self._save()
                if success:
                    return raw, event['observed_ms']
                require(retryable and retry < 2, 'V06_SOURCE_ERROR_RETRIES_EXHAUSTED')
                self._wait(max(retry_after, 2**retry))
            except BaseException as exc:
                if self._state['pending'] is not None:
                    event.update(status='FAILED_UNKNOWN_RESERVATION_RETAINED', retained_partial_bytes=count,
                        failure_code=_safe_code(exc))
                    atomic_json(receipt, event)
                raise QualificationError('V06_TRANSPORT_STOP_'+_safe_code(exc)) from None
        raise QualificationError('V06_UNREACHABLE_RETRY_LIMIT')


def bind_capture_plan(root, plan):
    """Freeze exact task requests/accepted-receipt pins before any journal/GET."""
    require(isinstance(plan, dict) and set(plan) == {'minute', 'metrics', 'authority_sha256'}
        and isinstance(plan['authority_sha256'], str) and re.fullmatch('[a-f0-9]{64}', plan['authority_sha256']),
        'V06_EXACT_PLAN_ENVELOPE')
    minute, metrics = plan['minute'], plan['metrics']
    require(isinstance(minute, dict) and isinstance(metrics, dict)
        and isinstance(minute.get('tasks'), list) and len(minute['tasks']) <= 16000
        and isinstance(metrics.get('tasks'), list) and len(metrics['tasks']) <= 20,
        'V06_FINITE_FROZEN_TASK_COUNT')
    seen, spans, futures, ids = set(), {}, set(), set()
    for task in minute['tasks']:
        req = MinuteRequest(**task['request']); req.params()
        inst = Instrument(**req.instrument).validate()
        require(task['symbol'] == inst.inst_id and task['start_ms'] == req.start_ms and task['end_ms'] == req.end_ms
            and req.start_ms >= minute['requested_start_ms'] and req.end_ms <= minute['closed_end_exclusive_ms'],
            'V06_TASK_REQUEST_RANGE_BINDING')
        require(req.end_ms-req.start_ms <= 31*86400000, 'V06_UTC_MONTH_WINDOW_CAP')
        require(_hash(asdict(req)) not in seen, 'V06_DUPLICATE_FROZEN_TASK')
        seen.add(_hash(asdict(req))); ids.add(inst.inst_id)
        spans.setdefault(inst.inst_id, []).append((req.start_ms, req.end_ms))
        if inst.inst_type == 'FUTURES':
            futures.add(inst.inst_id)
    require(len(ids) <= 39 and len(futures) <= 32, 'V06_APPROVED_ID_CAP')
    for ranges in spans.values():
        ordered = sorted(ranges)
        require(all(a[1] <= b[0] for a, b in zip(ordered, ordered[1:])), 'V06_DISJOINT_FROZEN_INTERVALS')
    metric_ids, metric_requests = set(), set()
    for task in metrics['tasks']:
        req = Request(**task); req.params()
        require(req.kind in METRIC_KINDS and req.instrument['inst_id'] in CORE_IDS
            and req.end_ms-req.start_ms <= 1440*5*MINUTE
            and req.start_ms % (5*MINUTE) == req.end_ms % (5*MINUTE) == 0,
            'V06_NATIVE_METRIC_HORIZON_ONLY')
        require(_hash(task) not in metric_requests, 'V06_DUPLICATE_METRIC_TASK')
        metric_requests.add(_hash(task)); metric_ids.add(req.instrument['inst_id'])
    require(len(metric_ids) <= 5, 'V06_METRIC_CORE5_CAP')
    root = Path(root)
    require(not root.is_symlink() and root.absolute().resolve() == root.absolute(), 'V06_CAPTURE_PHYSICAL_ROOT')
    root.mkdir(parents=True, exist_ok=True)
    target = root/'plan.json'
    require(not target.is_symlink(), 'V06_PLAN_SYMLINK')
    raw = encoded(plan)
    require(len(raw) <= 16*MIB, 'V06_PLAN_METADATA_CAP')
    exclusive_file(target, raw)
    return hashlib.sha256(raw).hexdigest()


def _ack_journal_delivery(transport, journal, binding, journal_kind):
    """After a crash, bind an HTTP delivery to its durable raw/cursor page."""
    delivery = transport.delivery
    if delivery is None:
        return
    point = delivery.get('checkpoint')
    require(isinstance(point, dict) and point['binding'] == binding and point['journal'] == journal_kind,
        'V06_PENDING_DELIVERY_TASK_BINDING')
    state = journal.state(binding)
    if state['pages'] <= point['page']:
        return  # Delivery still needs journal.ingest; do not discard it.
    require(state['pages'] == point['page']+1, 'V06_DELIVERY_CURSOR_EXACT_NEXT_PAGE')
    page = journal.db.execute('SELECT raw_path,raw_sha FROM pages WHERE binding=? AND ordinal=?',
        (binding, point['page'])).fetchone()
    require(page is not None, 'V06_COMMITTED_DELIVERY_PAGE_MISSING')
    path = journal.root/page['raw_path']
    require(not path.is_symlink() and path.stat().st_size <= 4*MIB and sha(path) == page['raw_sha'],
        'V06_COMMITTED_DELIVERY_RAW_HASH')
    doc = json.loads(path.read_bytes())
    require(hashlib.sha256(doc['response'].encode()).hexdigest() == delivery['sha256']
        and doc['observed_at_ms'] == delivery['observed_ms'], 'V06_COMMITTED_DELIVERY_SOURCE_MATCH')
    transport.acknowledge(delivery['sha256'])


def run_capture(root, plan, *, transport, guard, progress=lambda value: None,
                journal_factories=None, max_pages=None, recover_settled_sources=False):
    """Capture metrics first, then newest native months across all approved IDs.

    A boundary/empty window is not earliest available history certification.
    Precision/schema/lifecycle/no-progress errors stop, retaining pending data;
    quota/health stops are likewise never translated to empty/EOF. Re-entry
    needs caller's separately granted start and SAME immutable plan/clock/caps.
    Opt-in settled-source isolation validates retained exact-ID50047 evidence;
    it never grants a new start or changes any failed market-data cursor.
    """
    guard(); root = Path(root); plan_sha = bind_capture_plan(root, plan)
    require(transport.state['authority_sha256'] == plan['authority_sha256'], 'V06_PLAN_TRANSPORT_AUTHORITY')
    require(max_pages is None or type(max_pages) is int and max_pages > 0, 'V06_OPTIONAL_CALLER_PAGE_CAP')
    require(type(recover_settled_sources) is bool, 'V06_EXPLICIT_SOURCE_RECOVERY_OPTION')
    recovery = None
    if recover_settled_sources:
        from .venue_source_recovery import SettledSourceRecovery
        recovery = SettledSourceRecovery(root, plan, transport, guard)
    factories = {'minute': NativeMinuteJournal, 'metrics': VenueJournal} if journal_factories is None else journal_factories
    require(set(factories) == {'minute', 'metrics'}, 'V06_JOURNAL_FACTORY_KEYS')
    minute_tasks = sorted(plan['minute']['tasks'], key=lambda t: (-t['end_ms'], -t['start_ms'], t['symbol']))
    ordered = [('metrics', Request(**task)) for task in plan['metrics']['tasks']]
    ordered += [('minute', MinuteRequest(**task['request'])) for task in minute_tasks]
    delivered = transport.delivery
    if delivered is not None:
        point = delivered.get('checkpoint')
        require(isinstance(point, dict), 'V06_REGISTRY_DELIVERY_REQUIRES_CALLER_DURABILITY')
        # Resume the unacknowledged task first even if earlier tasks are terminal.
        matches = [(kind, req) for kind, req in ordered if kind == point['journal'] and _hash(asdict(req)) == point['binding']]
        require(len(matches) == 1, 'V06_DELIVERY_WITHIN_FROZEN_PLAN')
        selected = matches[0]
        ordered = [selected]+[(kind, req) for kind, req in ordered if (kind, req) != selected]
    pages, rows, unchanged, revisions, completed, unresolved = 0, 0, 0, 0, 0, 0
    unavailable_tasks = 0
    quarantine_path = root/'quarantines.json'
    require(not quarantine_path.is_symlink(), 'V06_QUARANTINE_SYMLINK')
    quarantines = json.loads(quarantine_path.read_bytes()) if quarantine_path.exists() else {}
    require(isinstance(quarantines, dict) and len(quarantines) <= 16039, 'V06_QUARANTINE_RECORD_CAP')
    planned_bindings = {_hash(asdict(request)): (kind, request) for kind, request in ordered}
    for key, witness in quarantines.items():
        guard()
        require(isinstance(witness, dict) and witness.get('plan_sha256') == plan_sha
            and witness.get('binding') in planned_bindings, 'V06_QUARANTINE_PLAN_BINDING')
        expected_kind, expected_request = planned_bindings[witness['binding']]
        reason = witness.get('reason')
        expected_key = ('symbol:'+expected_request.instrument['inst_id']
            if reason in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW'} else 'binding:'+witness['binding'])
        require(reason in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW', 'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS'}
            and key == expected_key and witness.get('journal') == expected_kind
            and witness.get('symbol') == expected_request.instrument['inst_id'], 'V06_QUARANTINE_IDENTITY')
        relative = witness.get('retained_raw_path')
        require(isinstance(relative, str) and re.fullmatch(r'(minute|metrics)/[a-f0-9]{64}/page-[0-9]{6}\.json', relative),
            'V06_QUARANTINE_RELATIVE_PATH')
        retained = root/relative
        require(not retained.is_symlink() and retained.resolve() == retained.absolute()
            and retained.is_file() and retained.stat().st_size <= 4*MIB
            and sha(retained) == witness['retained_raw_sha256'], 'V06_QUARANTINE_RETAINED_HASH')
    def status(state='CAPTURING', **extra):
        return dict(status=state, plan_sha256=plan_sha, pages_committed_this_start=pages,
            rows_written_this_start=rows, unchanged_this_start=unchanged, revisions_this_start=revisions,
            tasks_boundary_reached=completed, tasks_empty_unresolved=unresolved, tasks_total=len(ordered),
            source_history_complete=False, consumer_released=False,
            tasks_source_unavailable_this_start=unavailable_tasks,
            source_recovery=recovery.summary() if recovery is not None else None,
            quarantine_records=len(quarantines), resources=transport.resources(), **extra)
    def ingest_page(journal, binding, kind, raw=None, observed=None):
        path = journal.pending_path(binding)
        try:
            return journal.recover(binding) if raw is None else journal.ingest(binding, raw, observed_ms=observed)
        except QualificationError as exc:
            reason = str(exc)
            if reason not in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW', 'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS'}:
                raise
            state = journal.state(binding)
            request = json.loads(state['request'])
            identity = request['instrument']['inst_id']
            key = 'symbol:'+identity if reason in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW'} else 'binding:'+binding
            require(path.exists() and not path.is_symlink() and path.stat().st_size <= 4*MIB,
                'V06_QUARANTINE_DURABLE_RAW_REQUIRED')
            delivery = transport.delivery
            witness = dict(reason=reason, symbol=identity, binding=binding, journal=kind, plan_sha256=plan_sha,
                cursor_not_advanced=state['cursor'], page_not_advanced=state['pages'],
                retained_raw_path=str(path.relative_to(root)), retained_raw_sha256=sha(path),
                source_history_complete=False)
            if delivery is not None:
                require(delivery['checkpoint'] == dict(journal=kind, binding=binding, page=state['pages']),
                    'V06_QUARANTINE_RESPONSE_BINDING')
                witness['response_sha256'] = delivery['sha256']
            if key in quarantines:
                require(quarantines[key] == witness, 'V06_IMMUTABLE_QUARANTINE_CONFLICT')
            else:
                quarantines[key] = witness
                atomic_json(quarantine_path, quarantines)
            if delivery is not None:
                transport.acknowledge(delivery['sha256'])  # Raw is durable but NOT an accepted market cursor.
            return None
        finally:
            # Orphan partials on failure remain counted. Charge raw decoding
            # each time it is actually retried, never refund a failed attempt.
            source_bytes = len(raw) if raw is not None else path.stat().st_size if path.exists() else 0
            transport.account_journal_page(journal, path, decode_bytes=source_bytes*4)
    with ExitStack() as stack:
        journals = {kind: stack.enter_context(factory(root/kind, guard=guard)) for kind, factory in factories.items()}
        if recovery is not None:
            recovery.restore(journals)
        progress(status())
        for kind, request in ordered:
            guard(); journal = journals[kind]
            binding_hint = _hash(asdict(request))
            if recovery is not None and recovery.excluded(request):
                old = journal.db.execute('SELECT status FROM windows WHERE binding=?', (binding_hint,)).fetchone()
                if old is None or old['status'] not in TERMINAL:
                    unavailable_tasks += 1
                    progress(status(active_journal=kind, active_symbol=request.instrument['inst_id'],
                        active_kind=request.kind, active_source_status='SOURCE_UNAVAILABLE_FOR_EXACT_ID'))
                    continue
            existing_quarantine = quarantines.get('symbol:'+request.instrument['inst_id']) or quarantines.get('binding:'+binding_hint)
            if existing_quarantine is not None:
                delivery = transport.delivery
                if delivery is not None and delivery.get('checkpoint') == dict(journal=kind, binding=binding_hint,
                        page=existing_quarantine['page_not_advanced']):
                    saved_binding = journal.window(request)
                    saved_state = journal.state(saved_binding)
                    require(existing_quarantine['binding'] == saved_binding
                        and saved_state['pages'] == existing_quarantine['page_not_advanced']
                        and saved_state['cursor'] == existing_quarantine['cursor_not_advanced']
                        and delivery['sha256'] == existing_quarantine.get('response_sha256'),
                        'V06_RETAINED_QUARANTINE_ACK_CONTEXT')
                    transport.acknowledge(delivery['sha256'])
                continue
            binding = journal.window(request)
            if journal.pending_path(binding).exists():
                recovered = ingest_page(journal, binding, kind)
                if recovered is None:
                    continue
                rows += recovered['written']; unchanged += recovered['unchanged']; revisions += recovered['revisions']; pages += 1
            _ack_journal_delivery(transport, journal, binding, kind)
            while journal.state(binding)['status'] not in TERMINAL:
                guard()
                if max_pages is not None and pages >= max_pages:
                    report = status('CALLER_PAGE_CAP_RETAINED_NOT_EOF')
                    progress(report); return report
                state = journal.state(binding); params = journal.next_params(binding)
                point = dict(journal=kind, binding=binding, page=state['pages'])
                try:
                    raw, observed = transport.json(request.path, params, checkpoint=point)
                except QualificationError as exc:
                    if recovery is None:
                        raise
                    recovery.handle(exc, kind=kind, request=request, binding=binding, journals=journals)
                    unavailable_tasks += 1
                    progress(status(active_journal=kind, active_symbol=request.instrument['inst_id'],
                        active_kind=request.kind, active_source_status='SOURCE_UNAVAILABLE_FOR_EXACT_ID'))
                    break
                guard()
                result = ingest_page(journal, binding, kind, raw, observed)
                if result is None:
                    progress(status(active_journal=kind, active_symbol=request.instrument['inst_id'],
                        active_kind=request.kind, active_source_status='QUARANTINED_RETAINED_NOT_EOF'))
                    break
                _ack_journal_delivery(transport, journal, binding, kind)
                pages += 1; rows += result['written']; unchanged += result['unchanged']; revisions += result['revisions']
                progress(status(active_journal=kind, active_symbol=request.instrument['inst_id'],
                    active_kind=request.kind, active_cursor=result['cursor'], active_source_status=result['status']))
            final = journal.state(binding)
            completed += final['status'] == 'REQUEST_BOUNDARY_REACHED'
            unresolved += final['status'] == 'SOURCE_EMPTY_UNRESOLVED'
        report = status('CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE')
        report.update(journal_summaries={kind: journal.summary() for kind, journal in journals.items()},
            accepted_minutes_redownloaded=0, reused_receipt_sha256=plan['minute'].get('reused_receipt_sha256', []),
            quarantines=quarantines)
        progress(report)
        return report
