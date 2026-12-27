"""Native REST history planning independent of the S1/T1 trades acceptance.

Pure metadata: no transport, writes, runtime authority or manifest mutation.
Use verified AcceptedInterval receipts to avoid fetching released minutes.
Keep current-listing conflicts visible rather than trimming historical scope.
"""
from dataclasses import asdict
import datetime as dt
import math

from .venue_bars import MINUTE, RATIO_FIELDS, require
from .venue_journal import Request
from .venue_native_rest import MinuteRequest
from .venue_minute_plan import AcceptedInterval, minute_scope, subtract_intervals

PAGE_ROWS = 300
METRIC_POINTS = 1440
METRIC_STEP = 5 * MINUTE


def _months(start, end):
    """Non-overlapping UTC month-sized windows, newest first."""
    windows = []
    while start < end:
        day = dt.datetime.fromtimestamp(start / 1000, dt.timezone.utc)
        next_month = day.replace(day=1, hour=0, minute=0, second=0,
            microsecond=0, year=day.year + (day.month == 12), month=day.month % 12 + 1)
        stop = min(end, int(next_month.timestamp()) * 1000)
        windows.append((start, stop))
        start = stop
    return list(reversed(windows))


def native_history_plan(instruments, *, start_ms, end_ms, accepted=(), request_cap=150000):
    """Request floor is a target, NOT proof the instrument existed then.

    Empty/no-progress responses remain unresolved. This deliberately does not
    translate current registry listTime into certified historical membership.
    Whole native bars must retain base/quote quantities; no archive splicing.
    """
    require(type(start_ms) is int and type(end_ms) is int and 0 < start_ms < end_ms
        and start_ms % MINUTE == end_ms % MINUTE == 0, 'FULL_NATIVE_UTC_MINUTE_WINDOW')
    require(end_ms - start_ms <= 15 * 366 * 86400000, 'FULL_NATIVE_FINITE_DATE_RANGE')
    require(type(request_cap) is int and 0 < request_cap <= 150000,
        'FULL_NATIVE_FINITE_PROPOSED_REQUEST_CAP')
    require(isinstance(instruments, (list, tuple)) and 0 < len(instruments) <= 64,
        'FULL_NATIVE_EXPLICIT_BOUNDED_IDS')
    require(isinstance(accepted, (list, tuple)) and len(accepted) <= 20000,
        'FULL_NATIVE_BOUNDED_ACCEPTED_RECEIPTS')
    scope = {}
    for item in minute_scope(instruments):
        item.validate()
        require(item.inst_id not in scope, 'FULL_NATIVE_DUPLICATE_ID')
        MinuteRequest('minute', asdict(item), start_ms, end_ms).params()
        scope[item.inst_id] = item
    covered, pins = {}, []
    for receipt in accepted:
        require(isinstance(receipt, AcceptedInterval), 'FULL_NATIVE_VERIFIED_RECEIPT_REQUIRED')
        receipt.validate()
        require(receipt.symbol in scope and receipt.inst_type == scope[receipt.symbol].inst_type,
            'FULL_NATIVE_ACCEPTED_ID_PRODUCT_MISMATCH')
        covered.setdefault(receipt.symbol, []).append((receipt.start_ms, receipt.end_ms))
        pins.append(receipt.receipt_sha256)
    tasks, minutes = [], 0
    for identity, item in scope.items():
        stop = min(end_ms, item.expiry_ms // MINUTE * MINUTE) if item.expiry_ms else end_ms
        if stop <= start_ms:
            continue
        for lo, hi in reversed(subtract_intervals(start_ms, stop, covered.get(identity, ()))):
            for first, last in _months(lo, hi):
                rows = (last - first) // MINUTE
                minutes += rows
                tasks.append(dict(symbol=identity, start_ms=first, end_ms=last,
                    request=asdict(MinuteRequest('minute', asdict(item), first, last)),
                    optimistic_pages=math.ceil(rows / PAGE_ROWS)))
    pages = sum(task['optimistic_pages'] for task in tasks)
    return dict(status='SOURCE_PLAN_ONLY_NOT_RUNTIME_AUTHORITY', tasks=tasks,
        requested_start_ms=start_ms, closed_end_exclusive_ms=end_ms,
        maximum_requested_missing_minutes=minutes, optimistic_full_page_requests=pages,
        boundary_request_allowance=len(tasks), proposed_request_cap=request_cap,
        optimistic_plan_fits=pages + len(tasks) <= request_cap,
        reused_receipt_sha256=sorted(set(pins)), accepted_minutes_redownloaded=0,
        requires_s1_t1_acceptance=False, provider='OKX_NATIVE_HISTORY_CANDLES',
        source_history_complete=False, empty_means_eof=False,
        current_registry_is_historical_listing_proof=False,
        network_requests=0, consumer_released=False, runtime_writes=0)


def metric_recent_plan(instruments, *, closed_end_ms):
    """Documented native endpoint horizon, not a many-year metric promise.

    OKX's four instrument-level metric APIs advertise latest 1,440 points.
    Different intervals/archives are NOT silently substituted for native 5m.
    """
    require(type(closed_end_ms) is int and closed_end_ms > METRIC_POINTS * METRIC_STEP
        and closed_end_ms % METRIC_STEP == 0, 'FULL_NATIVE_CLOSED_METRIC_GRID')
    require(isinstance(instruments, (list, tuple)) and 0 < len(instruments) <= 5,
        'FULL_NATIVE_CORE5_METRIC_SCOPE')
    tasks, seen = [], set()
    allowed = {base + '-USDT-SWAP' for base in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE')}
    for item in instruments:
        item.validate()
        require(item.inst_id in allowed and item.inst_type == 'SWAP' and item.inst_id not in seen,
            'FULL_NATIVE_EXPLICIT_CORE5_METRICS')
        seen.add(item.inst_id)
        for kind in ('open_interest', *RATIO_FIELDS):
            req = Request(kind, asdict(item), closed_end_ms - METRIC_POINTS * METRIC_STEP,
                closed_end_ms)
            req.params()
            tasks.append(asdict(req))
    return dict(status='RECENT_NATIVE_5M_PLAN_NOT_FULL_HISTORY', tasks=tasks,
        documented_max_points_per_feature=METRIC_POINTS, interval='5m',
        optimistic_requests_per_feature=math.ceil(METRIC_POINTS / 100),
        older_native_history_qualified=False, network_requests=0, runtime_writes=0)
