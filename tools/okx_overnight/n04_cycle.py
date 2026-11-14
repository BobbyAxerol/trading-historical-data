"""Finite PRIVATE N04 HistoryJournal adapter; no grant, daemon or publication.

Reuse the existing closed-minute capture/audit. A native value revision pauses
the affected series durably, including after recovery; it can never become an
automatic overwrite of a published snapshot. Funding/borrow are event histories,
not fabricated minute grids. Only a later accepted immutable snapshot may
advance the caller's certified public frontier.
"""
import hashlib
import time

from collectors.okx.core_history import PATHS
from collectors.okx.client import SourceError
from collectors.okx.history_ingest import encoded,MAX_PAGE_BYTES
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.history_operations import capture_cycle
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.n04_budget import identifier,SharedBackoff
from tools.okx_overnight.n04_plan import REST_SCOPE,DAY,MINUTE


class RevisionQuarantined(RuntimeError):pass


def series_id(request):
    require((request.kind,request.identity) in REST_SCOPE and request.bar=='1m'
        and type(request.start_ms) is int and type(request.end_ms) is int
        and 0<=request.start_ms<request.end_ms<=request.start_ms+14*DAY
        and request.start_ms%MINUTE==request.end_ms%MINUTE==0,'N04_FINITE_ETH_INCREMENTAL_REQUEST')
    request.params()
    return hashlib.sha256(encoded([request.kind,request.identity,request.bar])).hexdigest()


def pause(journal,key,cycle_id,observed_ms):
    """First anomaly survives process restart/new cycles; no auto-unpause API."""
    with journal.db:
        journal.db.execute('INSERT OR IGNORE INTO n04_paused_series VALUES(?,?,?,?)',
            (key,cycle_id,'SOURCE_VALUE_REVISION_QUARANTINED',observed_ms))
    raise RevisionQuarantined('N04_SOURCE_VALUE_REVISION_QUARANTINED:'+key)


def stage(journal,request,*,cycle_id,limits,wire,guard,emit,now_ms,sleep=time.sleep):
    """One caller-approved bounded window; no current-time frontier shortcut.

    This adapter does not itself prove canonical overlap equality or publish.
    The caller must compare the candidate with the retained public snapshot
    before a CAS; a fresh private journal alone cannot prove that boundary.
    """
    key=series_id(request);identifier(cycle_id);limits.validate();guard()
    require(request.kind not in {'bars','mark'}
        or getattr(journal,'numeric_profile',None)==NONBOOK_NUMERIC_PROFILE,
        'N04_NONBOOK_REQUIRES_ALREADY_DECLARED_AMOUNT24_PROFILE')
    require(wire.cycle==cycle_id,'N04_SAME_ACCOUNTED_WIRE_CYCLE')
    require(now_ms()<limits.deadline_ms,'N04_STAGE_ORIGINAL_DEADLINE')
    with journal.db:
        journal.db.execute('CREATE TABLE IF NOT EXISTS n04_paused_series('
            'series TEXT PRIMARY KEY,cycle TEXT,reason TEXT,observed_ms INTEGER)')
    require(journal.db.execute('SELECT 1 FROM n04_paused_series WHERE series=?',(key,)).fetchone() is None,
        'N04_PAUSED_SERIES_NO_AUTOMATIC_RETRY')
    deferred=[]

    def observe(value):
        # Revision counts include recovered pending pages, not just this call's
        # latest page. Pause BEFORE forwarding a positive watermark or GET.
        if value.get('revisions',0):pause(journal,key,cycle_id,now_ms())
        emit(value)

    def fetch(params):
        guard();require(now_ms()<limits.deadline_ms,'N04_STAGE_ORIGINAL_DEADLINE')
        require(params.get('ccy' if request.kind=='borrow' else 'instId')==request.identity
            and params.get('bar','1m')=='1m' and int(params['after'])<=request.end_ms,
            'N04_JOURNAL_PAGE_REQUEST_SCOPE')
        last=wire.ledger.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()[0]
        delay=max(0,last+1010-now_ms())
        require(delay<=1010 and now_ms()+delay<limits.deadline_ms,'N04_BOUNDED_PACING_AND_DEADLINE')
        if delay:sleep(delay/1000)
        guard()
        try:return wire.get(PATHS[request.kind],params)['rows']
        except Exception as exc:
            # Unknown transport retains a PENDING network reservation and must
            # STOP, not become a clean routine next-cycle retry.
            pending=wire.ledger.db.execute('SELECT count(*) FROM reservations WHERE kind=? AND state=?',
                ('get','PENDING')).fetchone()[0]
            require(pending==0,'N04_UNKNOWN_RESPONSE_RETAINED_ACCOUNTING_STOP')
            if isinstance(exc,SharedBackoff):
                deferred.append(max(1000,exc.until_ms-now_ms()))
                raise TimeoutError('N04_DURABLE_SHARED_BACKOFF_DEFERRED_NO_GET') from None
            if not isinstance(exc,SourceError) or not exc.retryable:raise
            deferred.append(max(1000,int(exc.retry_after*1000)))
            raise TimeoutError('N04_KNOWN_CHARGED_SOURCE_BACKOFF') from None

    if request.kind in {'bars','mark','index'}:
        result=capture_cycle(journal,request,cycle_id=cycle_id,limits=limits,fetch=fetch,
            guard=guard,emit=observe,now_ms=now_ms)
        if deferred:
            with journal.db:
                journal.db.execute('UPDATE operation_cycles SET retry_ms=max(retry_ms,?) WHERE cycle_id=?',
                    (now_ms()+max(deferred),cycle_id))
        return dict(result,series_id=key,canonical_overlap_comparison_required=True,
            public_frontier_advanced=False,accepted_snapshot_required=True)
    return event_stage(journal,request,key=key,cycle_id=cycle_id,limits=limits,
        fetch=fetch,guard=guard,emit=observe,now_ms=now_ms,deferred=deferred)


def event_stage(journal,request,*,key,cycle_id,limits,fetch,guard,emit,now_ms,deferred):
    require(request.kind in {'funding','borrow'},'N04_EVENT_HISTORY_NOT_MINUTE_GRID')
    binding=journal.window(request,capture_id=cycle_id)
    policy=hashlib.sha256(encoded([request.__dict__,limits.__dict__])).hexdigest()
    with journal.db:
        journal.db.execute('CREATE TABLE IF NOT EXISTS n04_event_cycles('
            'cycle TEXT PRIMARY KEY,binding TEXT,policy TEXT,attempts INTEGER,reserved INTEGER,retry_ms INTEGER)')
        journal.db.execute('INSERT OR IGNORE INTO n04_event_cycles VALUES(?,?,?,0,0,0)',(cycle_id,binding,policy))
    record=journal.db.execute('SELECT * FROM n04_event_cycles WHERE cycle=?',(cycle_id,)).fetchone()
    require(record['binding']==binding and record['policy']==policy,'N04_EVENT_CYCLE_POLICY_NOT_RESET')

    def report(status):
        counts=journal.db.execute('SELECT coalesce(sum(written),0),coalesce(sum(unchanged),0),'
            'coalesce(sum(revisions),0) FROM pages WHERE binding=?',(binding,)).fetchone()
        budget=journal.db.execute('SELECT attempts,reserved FROM n04_event_cycles WHERE cycle=?',(cycle_id,)).fetchone()
        value=dict(status=status,cycle_id=cycle_id,series_id=key,written=counts[0],unchanged=counts[1],
            revisions=counts[2],attempts=budget[0],reserved_response_bytes=budget[1],heartbeat_ms=now_ms(),
            continuity='EVENT_HISTORY_NOT_MINUTE_GRID',source_history_complete=False,
            request_boundary_reached=journal.state(binding)['status']=='REQUEST_BOUNDARY_REACHED',
            complete_through_ms=None,public_frontier_advanced=False,consumer_released=False,
            canonical_overlap_comparison_required=True,accepted_snapshot_required=True,raw_deleted=0)
        emit(value);return value

    if journal.pending_path(binding).exists():
        journal.recover(binding);report('DURABLE_EVENT_PENDING_RECOVERED_BEFORE_GET')
    if now_ms()<record['retry_ms']:return report('EVENT_RETRY_DEFERRED')
    while journal.next_params(binding) is not None:
        guard();require(now_ms()<limits.deadline_ms,'N04_STAGE_ORIGINAL_DEADLINE')
        with journal.db:
            changed=journal.db.execute('UPDATE n04_event_cycles SET attempts=attempts+1,reserved=reserved+? '
                'WHERE cycle=? AND attempts<? AND reserved+?<=?',
                (MAX_PAGE_BYTES,cycle_id,limits.max_attempts,MAX_PAGE_BYTES,limits.response_bytes)).rowcount
        if not changed:return report('EVENT_FINITE_BUDGET_STOP_NOT_EOF')
        try:data=fetch(journal.next_params(binding))
        except (TimeoutError,ConnectionError):
            # Known HTTP/business backoff is already charged in the wire.
            # Unknown native transport MUST leave a PENDING network stop.
            delay=max([1000,*deferred])
            with journal.db:journal.db.execute('UPDATE n04_event_cycles SET retry_ms=? WHERE cycle=?',
                (now_ms()+delay,cycle_id))
            return report('EVENT_RETRY_DEFERRED')
        guard();require(now_ms()<limits.deadline_ms,'N04_STAGE_ORIGINAL_DEADLINE')
        journal.ingest(binding,data,observed_ms=now_ms());report('EVENT_PAGE_DURABLE')
    if journal.state(binding)['status']!='REQUEST_BOUNDARY_REACHED':return report('EVENT_SOURCE_EMPTY_UNRESOLVED_NOT_EOF')
    journal.audit(binding)
    return report('EVENT_REQUEST_BOUNDARY_AUDITED_NOT_CALENDAR_CONTINUITY')
