"""Finite H10 cycle primitives; NOT a daemon or transport authorization.

No scheduler, HTTP client, sleep, publication or deletion. The approved caller
owns source/rate/aggregate guards and supplies budgeted fetch + alert callbacks.
Persist reservations before fetch; recover pending pages before any new GET.
"""
from dataclasses import asdict, dataclass
import hashlib
import json
import time

from .core_history import HistoryRequest, normalize
from .history_ingest import encoded, MAX_PAGE_BYTES
from .history_snapshot import require
from .supplement_plan import archive_buckets

MINUTE = 60000
DAY = 86400000


def incremental_window(kind, instrument, *, complete_through_ms, now_ms, retention_start_ms,
                       overlap_ms=5*MINUTE, lag_ms=2*MINUTE, max_span_ms=6*60*MINUTE):
    """Overlap a certified boundary, NOT max(event time). Stop at closed minutes."""
    require(kind in {'bars', 'mark', 'index'} and all(type(x) is int and x >= 0 for x in
        (complete_through_ms, now_ms, retention_start_ms, overlap_ms, lag_ms, max_span_ms))
        and max_span_ms >= MINUTE and retention_start_ms <= complete_through_ms
        and all(x % MINUTE == 0 for x in (complete_through_ms, retention_start_ms, overlap_ms, max_span_ms)),
        'INCREMENTAL_EXPLICIT_CERTIFIED_WINDOW')
    start = max(retention_start_ms, complete_through_ms-overlap_ms)
    end = min((max(0, now_ms-lag_ms)//MINUTE)*MINUTE, start+max_span_ms)
    if end <= start:
        return None
    request = HistoryRequest(kind, instrument, start, end, '1m')
    request.params()
    return request


def archive_tail(complete_through_ms, now_ms, *, module, overlap_days=1):
    """Pure daily archive work plan; no fetching open UTC+8 files or cursor jump."""
    require(module in {'1', '2'} and type(overlap_days) is int and 0 <= overlap_days <= 2
        and type(complete_through_ms) is int and type(now_ms) is int
        and 0 <= complete_through_ms <= now_ms, 'ARCHIVE_TAIL_BOUNDS')
    end = ((now_ms+8*60*MINUTE)//DAY)*DAY-8*60*MINUTE
    start = max(0, complete_through_ms-overlap_days*DAY)
    require(end-start <= 32*DAY, 'ARCHIVE_TAIL_BOUNDED_CATCHUP_REQUIRED')
    return archive_buckets(start, end, module=module) if start < end else []


@dataclass(frozen=True)
class CycleLimits:
    max_attempts: int
    response_bytes: int
    deadline_ms: int

    def validate(self):
        require(all(type(x) is int and x > 0 for x in asdict(self).values())
            and self.max_attempts <= 4096 and self.response_bytes <= 8*1024**3,
            'FINITE_CYCLE_LIMITS_REQUIRED')


def gap_windows(request, ordered_stamps, *, max_windows=64, max_span_ms=6*60*MINUTE):
    """Bounded explicit 1m repair proposals, never trades or synthetic fills.

    Consume a streaming ordered coverage audit. Validate all proposals before
    returning any; a cap/ordering error cannot partially activate a repair.
    """
    require(request.kind in {'bars', 'mark', 'index'} and request.bar == '1m'
        and request.start_ms % MINUTE == request.end_ms % MINUTE == 0
        and type(max_windows) is int and 1 <= max_windows <= 256
        and type(max_span_ms) is int and max_span_ms >= MINUTE and max_span_ms % MINUTE == 0,
        'GAP_PLANNER_NATIVE_BOUNDS')
    result, cursor = [], request.start_ms
    def append(a, b):
        while a < b:
            end = min(b, a+max_span_ms)
            require(len(result) < max_windows, 'GAP_PLANNER_CAP')
            result.append(HistoryRequest(request.kind, request.identity, a, end, request.bar))
            a = end
    for stamp in ordered_stamps:
        require(type(stamp) is int and cursor <= stamp < request.end_ms and stamp % MINUTE == 0,
                'GAP_PLANNER_ORDER_OR_GRID')
        append(cursor, stamp);cursor = stamp+MINUTE
    append(cursor, request.end_ms)
    return tuple(result)


def capture_cycle(journal, request, *, cycle_id, limits, fetch, guard, emit=lambda value: None,
                  now_ms=lambda: int(time.time()*1000)):
    """One finite caller-approved window; same ID resumes but cannot reset quotas.

    A timeout reserves its full response ceiling; defer instead of retrying in
    this call. Callers must still honor external attempt/rate/CPU/disk authority.
    Dense 1m coverage is checked before offering a completed-through watermark.
    Snapshot/publication remain separate existing mechanisms.
    """
    limits.validate();guard()
    require(request.kind in {'bars', 'mark', 'index'} and request.bar == '1m'
        and request.start_ms % MINUTE == request.end_ms % MINUTE == 0, 'CYCLE_NATIVE_1M_ONLY')
    require(now_ms() < limits.deadline_ms, 'CYCLE_DEADLINE')
    binding = journal.window(request, capture_id=cycle_id)
    policy = hashlib.sha256(encoded([request.__dict__, asdict(limits)])).hexdigest()
    journal.db.execute('''CREATE TABLE IF NOT EXISTS operation_cycles(
        cycle_id TEXT PRIMARY KEY,binding TEXT,policy TEXT,attempts INTEGER,reserved INTEGER,retry_ms INTEGER)''')
    with journal.db:
        journal.db.execute('INSERT OR IGNORE INTO operation_cycles VALUES (?,?,?,0,0,0)', (cycle_id, binding, policy))
    record = journal.db.execute('SELECT * FROM operation_cycles WHERE cycle_id=?', (cycle_id,)).fetchone()
    require(record['binding'] == binding and record['policy'] == policy, 'CYCLE_POLICY_CHANGED_NO_RESET')

    def result(status, *, alert=None, watermark=None, missing=None):
        budget = journal.db.execute('SELECT attempts,reserved FROM operation_cycles WHERE cycle_id=?', (cycle_id,)).fetchone()
        counts = journal.db.execute('SELECT coalesce(sum(written),0),coalesce(sum(unchanged),0),'
            'coalesce(sum(revisions),0) FROM pages WHERE binding=?', (binding,)).fetchone()
        value = dict(cycle_id=cycle_id, status=status, attempts=budget[0], reserved_response_bytes=budget[1],
            pages=journal.state(binding)['pages'], written=counts[0], unchanged=counts[1], revisions=counts[2],
            heartbeat_ms=now_ms(), complete_through_ms=watermark, missing_buckets=missing,
            consumer_released=False, source_history_complete=False, permanent_updater=False, raw_deleted=0)
        if alert:
            value['alert_code'] = alert
        emit(value)  # allowlisted fields only; never exception text, URL, secret or raw payload
        return value

    if journal.pending_path(binding).exists():
        journal.recover(binding)
        result('DURABLE_PENDING_RECOVERED_BEFORE_GET')
    if now_ms() < record['retry_ms']:
        return result('RETRY_DEFERRED_NO_AUTOMATIC_RETRY')
    while journal.next_params(binding) is not None:
        guard();require(now_ms() < limits.deadline_ms, 'CYCLE_DEADLINE')
        with journal.db:
            charged = journal.db.execute('UPDATE operation_cycles SET attempts=attempts+1,reserved=reserved+? '
                'WHERE cycle_id=? AND attempts<? AND reserved+?<=?',
                (MAX_PAGE_BYTES, cycle_id, limits.max_attempts, MAX_PAGE_BYTES, limits.response_bytes)).rowcount
        if not charged:
            return result('FINITE_BUDGET_STOP_NOT_COMPLETE', alert='CAPTURE_BUDGET_REACHED')
        try:
            data = fetch(journal.next_params(binding))
        except (TimeoutError, ConnectionError):
            attempts = journal.db.execute('SELECT attempts FROM operation_cycles WHERE cycle_id=?', (cycle_id,)).fetchone()[0]
            with journal.db:
                journal.db.execute('UPDATE operation_cycles SET retry_ms=? WHERE cycle_id=?',
                    (now_ms()+min(300000, 1000*2**min(attempts, 8)), cycle_id))
            return result('RETRY_DEFERRED_NO_AUTOMATIC_RETRY', alert='SOURCE_TRANSPORT_FAILURE')
        guard();require(now_ms() < limits.deadline_ms, 'CYCLE_DEADLINE')
        journal.ingest(binding, data, observed_ms=now_ms())
        result('PAGE_DURABLE', alert='SOURCE_REVISION_RECORDED' if
            journal.db.execute('SELECT revisions FROM pages WHERE binding=? ORDER BY ordinal DESC LIMIT 1',
                               (binding,)).fetchone()[0] else None)
    if journal.state(binding)['status'] != 'REQUEST_BOUNDARY_REACHED':
        return result('SOURCE_EMPTY_UNRESOLVED', alert='SOURCE_COVERAGE_UNRESOLVED')
    journal.audit(binding)
    # Reuse journal's exact raw/part audit, then inspect only this finite window's
    # bounded raw pages. Page boundaries are exclusive, so unchanged overlap rows
    # count once without following other captures' mutable current locators.
    own = offgrid = 0
    for page in journal.db.execute('SELECT raw_path FROM pages WHERE binding=? ORDER BY ordinal', (binding,)):
        guard()
        document = json.loads((journal.root/page['raw_path']).read_bytes())
        source_sha = hashlib.sha256(encoded(document['data'])).hexdigest()
        for original in document['data']:
            value = normalize(original, request, observed_ms=document['observed_at_ms'], source_sha256=source_sha)
            if value is not None and request.start_ms <= value['event_ts_ms'] < request.end_ms:
                own += 1;offgrid += int(value['event_ts_ms'] % MINUTE != 0)
    expected = (request.end_ms-request.start_ms)//MINUTE
    if own != expected or offgrid:
        return result('GAPS_BLOCK_WATERMARK', missing=max(0, expected-own), alert='MISSING_MINUTE_BUCKETS')
    return result('COMPLETE_FINITE_WINDOW', watermark=request.end_ms, missing=0)
