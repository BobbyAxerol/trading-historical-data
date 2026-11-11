"""One finite, private H06/H07 reference packet. No publish/resume/delete API.

Reuse exact-decimal history pages, but add a global durable transport budget,
fixed source intervals, and independent index continuity/causality evidence.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
import resource
import time

from .catalog import QualificationError
from .client import BudgetExceeded, RequestBudget, public_get
from .core_history import HistoryRequest, collect, public_client
from .history_storage import materialize
from .numeric_archive import atomic_json, sha
from .option_prefilter import OptionPrefilter, confirmed_minute_close

MIB = 1024**2
LIMITS = dict(attempts=600, wall_seconds=900, cpu_seconds=240,
              response_bytes=128*MIB, output_bytes=256*MIB)


def millis(value):
    return int(dt.datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()*1000)


def plan(end_ms):
    """Freeze end once in registration. Max592 successful pages; retry headroom8."""
    return [
        ('index-release30', HistoryRequest('index', 'ETH-USD',
            millis('2026-10-04T23:59:00Z'), millis('2026-11-04T00:00:00Z')), 433),
        ('index-first2025', HistoryRequest('index', 'ETH-USD',
            millis('2024-12-31T23:59:00Z'), millis('2025-01-08T00:00:00Z')), 101),
        *[(f'funding-{name}', HistoryRequest('funding', name, end_ms-90*86400000, end_ms), 1)
          for name in ('ETH-USD-SWAP', 'ETH-USDT-SWAP')],
        *[(f'borrow-{ccy}', HistoryRequest('borrow', ccy,
            millis('2021-12-14T00:00:00Z'), end_ms), 16) for ccy in ('ETH', 'USDT')],
        *[(f'trades-{name}', HistoryRequest('trades', name, end_ms-3600000, end_ms), 8)
          for name in ('ETH-USDT', 'ETH-USD-SWAP', 'ETH-USDT-SWAP')],
    ]


def validate_scope(path, params):
    from .core_history import validate_request, PATHS
    validate_request(path, params)
    kind = next((k for k, v in PATHS.items() if v == path), None)
    allowed = {'index': {'ETH-USD'}, 'funding': {'ETH-USD-SWAP', 'ETH-USDT-SWAP'},
               'borrow': {'ETH', 'USDT'}, 'trades': {'ETH-USDT', 'ETH-USD-SWAP', 'ETH-USDT-SWAP'}}
    key = 'ccy' if kind == 'borrow' else 'instId'
    if kind not in allowed or params.get(key) not in allowed[kind]:
        raise QualificationError('outside finite ETH reference Q scope')
    if kind == 'index' and params.get('bar') != '1m':
        raise QualificationError('Q only confirmed native index1m')


class WireLedger:
    """Reserve BEFORE GET; failed/oversize reads conservatively keep reservation.

    A max+1 body read stays inside the reservation. No process restart is
    supported; a consumed directory cannot be launched a second time.
    """
    def __init__(self, output, guard, transport=public_get, clock=time.monotonic, sleep=time.sleep):
        self.output, self.guard, self.transport, self.clock = Path(output), guard, transport, clock
        self.sleep = sleep
        self.attempts = self.charged = self.actual = 0
        self.last = None
        self.events = []

    def persist(self):
        atomic_json(self.output/'network-ledger.json', dict(attempts=self.attempts,
            response_charged_bytes=self.charged, actual_returned_bytes=self.actual,
            last_started=self.last, events=self.events))

    def get(self, url, timeout, max_bytes):
        self.guard()
        now = self.clock()
        if self.attempts >= LIMITS['attempts']:
            raise BudgetExceeded('Q HTTP count cap')
        reserve = min(max_bytes+1, LIMITS['response_bytes']-self.charged, 256*1024)
        if reserve < 2:
            raise BudgetExceeded('Q aggregate wire bytes')
        self.attempts += 1
        self.charged += reserve
        event = dict(attempt=self.attempts, reserved_at_monotonic=now,
                     reserved_bytes=reserve, status='RESERVED')
        self.events.append(event)
        self.persist()
        try:
            self.guard()
            # Client timestamps precede guard/fsync, whose cost varies. Rate
            # limit the ACTUAL transport here rather than reject benign jitter
            # between two independent clocks. Reserve before sleeping/sending.
            if self.last is not None:
                self.sleep(max(0, self.last+1.01-self.clock()))
            self.last = self.clock()
            event['sent_at_monotonic'] = self.last
            event['observed_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
            raw, headers = self.transport(url, timeout, reserve-1)
            if len(raw) >= reserve:
                raise BudgetExceeded('Q transport overflow')
        except BaseException:
            event['status'] = 'FAILED_RESERVATION_RETAINED'
            self.persist()
            raise
        self.charged -= reserve-len(raw)
        self.actual += len(raw)
        event.update(status='RECEIVED', bytes=len(raw))
        self.persist()
        return raw, headers


def audit_index(source, numeric, request):
    """Page-bounded exact reference audit; at most53k scalar references, no book."""
    state = json.loads((Path(source)/'checkpoint.json').read_text())
    refs, stamps = [], []
    for page in state['pages']:
        path = Path(source)/page['path']
        if sha(path) != page['sha256']:
            raise QualificationError('index source changed')
        doc = json.loads(path.read_text())
        for row in doc['rows']:
            raw = json.loads(row['raw_json'])
            ref = confirmed_minute_close(raw, publication_lag_ms=0)
            if (ref.known_ms != row['known_from_ms'] or ref.event_ms != row['event_ts_ms']+59999
                    or ref.price != row['close']):
                raise QualificationError('index causal binding mismatch')
            stamps.append(row['event_ts_ms'])
            refs.append(ref)
    stamps.sort(); refs.sort(key=lambda r: r.known_ms)
    if numeric['rows'] != len(stamps) or sum(p['rows'] for p in numeric['parts']) != len(stamps):
        raise QualificationError('numeric reference evidence missing or count mismatch')
    expected = (request.end_ms-request.start_ms)//60000
    duplicates = sum(a == b for a, b in zip(stamps, stamps[1:]))
    missing = expected-len(set(stamps))
    continuous = (len(stamps) == expected and duplicates == 0 and missing == 0
        and stamps[0] == request.start_ms and stamps[-1] == request.end_ms-60000
        and all(b-a == 60000 for a, b in zip(stamps, stamps[1:])))
    selection = 'BLOCKED_INCOMPLETE_REFERENCE'
    if continuous:
        selector = OptionPrefilter(refs, max_reference_age_ms=60001)
        # Actual native prices; full requested simulation interval after preroll.
        windows = selector.windows(refs[0].price, start_ms=request.start_ms+60000,
            end_ms=request.end_ms, listed_ms=request.start_ms, expiry_ms=request.end_ms)
        selection = dict(status='ACTUAL_REFERENCE_CAUSAL_INTERVALS_PASS', intervals=len(windows))
    # Independent bounded numeric scan, never materialize history in pandas.
    query = None
    if numeric['parts']:
        import duckdb
        with duckdb.connect() as con:
            con.execute("SET threads=1")
            con.execute("SET memory_limit='128MB'")
            query = con.execute('SELECT count(*), count(DISTINCT event_ts_ms), '
                'min(event_ts_ms), max(event_ts_ms), count(*) FILTER '
                '(WHERE known_from_ms != event_ts_ms+60000) FROM read_parquet(?)',
                [[p['path'] for p in numeric['parts']]]).fetchone()
        if query != (len(stamps), len(set(stamps)), min(stamps), max(stamps), 0):
            raise QualificationError('independent index numeric audit mismatch')
    return dict(status='REFERENCE_CANDIDATE_PASS_NOT_RELEASED' if continuous else 'REFERENCE_INCOMPLETE',
        expected_minutes=expected, actual_minutes=len(stamps), missing_minutes=missing,
        duplicate_minutes=duplicates, first_ms=min(stamps) if stamps else None,
        last_ms=max(stamps) if stamps else None, acquisition_status=state['status'],
        all_pages_exact_numeric_readback=True, numeric_query=query, selection=selection,
        availability='MODELED_CONFIRMED_BAR_CLOSE_PLUS_0MS_NOT_OBSERVED_PUBLICATION',
        historical_rule_vintages_proven=False, held_replay_coverage_proven=False,
        consumer_released=False)


def run(output, registration, guard):
    output = Path(output)
    wire = WireLedger(output, guard)
    started = time.monotonic()
    histories, errors = [], []
    last_progress = 0
    def checked():
        nonlocal last_progress
        guard()
        if time.monotonic()-last_progress >= 10:
            atomic_json(output/'progress.json', dict(status='RUNNING_Q_PRIVATE_CAPTURE',
                updated_at=dt.datetime.now(dt.timezone.utc).isoformat(), attempts=wire.attempts,
                response_charged_bytes=wire.charged, completed_series=len(histories),
                elapsed_seconds=time.monotonic()-started))
            last_progress = time.monotonic()
    def record(event, raw):
        # Evidence writes allowed after a source error; no cursor moves before disk.
        folder = output/'responses'; folder.mkdir(exist_ok=True)
        if raw is not None:
            path = folder/f'{event["attempt"]:04d}.json'
            with path.open('xb') as f:
                f.write(raw); f.flush()
                import os
                os.fsync(f.fileno())
        atomic_json(folder/f'{event["attempt"]:04d}.receipt.json', event)
    client = public_client(budget=RequestBudget(attempts_max=600, wall_seconds=850,
        interval_seconds=1.01, response_bytes_max=256*1024-1, total_bytes_max=128*MIB),
        transport=wire.get, recorder=record)
    client.validator = validate_scope
    status = 'FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS'
    try:
        for name, request, pages in plan(registration['end_ms']):
            checked()
            atomic_json(output/'active-series.json', dict(name=name, request=request.__dict__, max_pages=pages))
            source, parts = output/'series'/name/'source', output/'series'/name/'numeric'
            state = collect(client, request, source, observed_clock=lambda: int(time.time()*1000),
                            guard=checked, max_pages=pages)
            numeric = materialize(source, parts, guard=checked)
            entry = dict(name=name, request=request.__dict__, status=state['status'],
                         pages=len(state['pages']), rows=numeric['rows'], bytes=numeric['bytes'],
                         checkpoint_sha256=sha(source/'checkpoint.json'),
                         numeric_result_sha256=sha(parts/'result.json'))
            if request.kind == 'index':
                entry['reference_audit'] = audit_index(source, numeric, request)
            histories.append(entry)
            atomic_json(output/'completed-series.json', histories)
            print(json.dumps(entry, sort_keys=True), flush=True)
    except Exception as exc:
        status = 'STOPPED_RETAINED_NO_AUTOMATIC_RETRY'
        errors.append(dict(type=type(exc).__name__, reason=str(exc)[:512]))
    result = dict(status=status, histories=histories, errors=errors, attempts=wire.attempts,
        response_charged_bytes=wire.charged, actual_returned_bytes=wire.actual,
        wall_seconds=time.monotonic()-started, cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+
        resource.getrusage(resource.RUSAGE_SELF).ru_stime,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        rows=sum(h['rows'] for h in histories), consumer_released=False,
        fullest_history=False, raw_deleted=0, orderbook_requests=0, prior_budgets_reset=False)
    atomic_json(output/'result.json', result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return result
