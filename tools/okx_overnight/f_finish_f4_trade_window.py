"""Private request sizing, NEVER coverage/checkpoint/public frontier authority.

Start always remains the last actual public event, including ALL same-ms IDs.
A previous fully audited quiet capture may enlarge only the request END. Even
an incorrect size hint cannot skip overlap or waive the original strict older
timestamp witness, three native pages, exact source and public reconciliation.
"""
import hashlib

from collectors.okx.core_history import HistoryRequest
from collectors.okx.venue_bars import MINUTE,require
from collectors.okx.venue_journal import encoded

STATUS='F4_PRIVATE_TRADE_SIZE_HINT_NOT_COVERAGE'
KEYS={'status','profile_sha256','checked_end_ms','next_step_ms','source_audit_sha256',
      'accepted_frontier_advanced','consumer_released'}


def profile_sha(profile):return hashlib.sha256(encoded(profile)).hexdigest()


def _sha(value):
    return type(value) is str and len(value)==64 and all(c in '0123456789abcdef' for c in value)


def sizing_hint(profile,request,audit):
    """Call only AFTER original source and public overlap audits, no delta.

    Host must authenticate the actual terminal candidate/audit before using
    this receipt. It is only a sizing hint, never accepted historical coverage.
    """
    require(request.kind=='trades' and request.identity==profile['identity']
        and request.start_ms==profile['last_event_ms']
        and profile['end_ms']<request.end_ms<=request.start_ms+300*MINUTE,
        'F4_TRADE_SIZE_HINT_EXACT_NATIVE_REQUEST')
    return dict(status=STATUS,profile_sha256=profile_sha(profile),checked_end_ms=request.end_ms,
        next_step_ms=min(MINUTE,2*(request.end_ms-profile['end_ms'])),
        source_audit_sha256=hashlib.sha256(encoded(audit)).hexdigest(),
        accepted_frontier_advanced=False,consumer_released=False)


def request(profile,*,closed_ms,hint=None):
    """Conservative ~64-event target from the latest authenticated shard.

    Shard metadata/quiet receipts affect sizing only. Native actual capture
    still proves every row and stops on cap, empty, missing overlap or revision.
    """
    last=profile['last_event_ms'];old_end=profile['end_ms'];checked=old_end
    refs=[p for p in profile['parts'] if p['max_ms']==last]
    require(refs,'F4_TRADE_DENSITY_ORIGINAL_LATEST_PART_REQUIRED')
    steps=[]
    for ref in refs:
        require(type(ref['rows']) is int and ref['rows']>0
            and type(ref['min_ms']) is int and ref['min_ms']<=last,
            'F4_TRADE_DENSITY_ORIGINAL_PART_SHAPE')
        steps.append(max(1,min(MINUTE,(last-ref['min_ms'])*64//(ref['rows']-1)))
            if ref['rows']>1 else 1000)
    step=min(steps)
    if hint is not None:
        require(type(hint) is dict and set(hint)==KEYS and hint['status']==STATUS
            and hint['profile_sha256']==profile_sha(profile) and _sha(hint['source_audit_sha256'])
            and hint['accepted_frontier_advanced'] is False and hint['consumer_released'] is False
            and type(hint['checked_end_ms']) is int
            and old_end<hint['checked_end_ms']<=last+300*MINUTE
            and type(hint['next_step_ms']) is int and 0<hint['next_step_ms']<=MINUTE,
            'F4_TRADE_SIZE_HINT_BOUND_TO_EXACT_PUBLIC_PROFILE_NOT_AUTHORITY')
        checked=hint['checked_end_ms'];step=hint['next_step_ms']
    end=min(closed_ms,last+300*MINUTE,checked+step)
    require(last<old_end<end,'F4_TRADE_BOUNDED_NATIVE_OVERLAP_CANNOT_JUMP_STALE_TAIL')
    value=HistoryRequest('trades',profile['identity'],last,end);value.params();return value
