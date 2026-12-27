"""H08/H09/H10 finite planning/observability. Never starts jobs or prunes raw."""
from __future__ import annotations

from decimal import Decimal
import datetime as dt
from pathlib import Path

from .catalog import QualificationError


def capacity_plan(*, free_bytes, reserve_bytes, measured_days, canonical_bytes, raw_bytes,
                  target_days, temporary_bytes, retain_raw=True, approved_new_bytes=40*1024**3):
    values = (free_bytes, reserve_bytes, measured_days, canonical_bytes, raw_bytes,
              target_days, temporary_bytes, approved_new_bytes)
    if any(type(v) is not int or v < 0 for v in values) or measured_days < 1 or target_days < measured_days:
        raise QualificationError('invalid measured capacity inputs')
    # This is extrapolation of these measured products ONLY, not options/delivery.
    extra = target_days-measured_days
    canonical_growth = (canonical_bytes*extra + measured_days-1)//measured_days
    raw_growth = (raw_bytes*extra + measured_days-1)//measured_days if retain_raw else 0
    needed = canonical_growth+raw_growth+temporary_bytes
    available = max(0, free_bytes-reserve_bytes)
    per_day = (canonical_bytes+(raw_bytes if retain_raw else 0)+measured_days-1)//measured_days
    budget = max(0, min(available, approved_new_bytes)-temporary_bytes)
    return dict(status='FIT' if needed <= min(available, approved_new_bytes) else 'BLOCKED_CAPACITY',
                basis='MEASURED_CORE30_LINEAR_EXTRAPOLATION_NOT_FULL_UNIVERSE_PROOF',
                measured_days=measured_days, target_days=target_days,
                additional_canonical_bytes=canonical_growth, additional_raw_bytes=raw_growth,
                temporary_bytes=temporary_bytes, required_growth_bytes=needed,
                available_after_reserve_bytes=available, max_next_days=budget//per_day if per_day else 0,
                raw_prune_authorized=False, automatic_fetch=False,
                pre_2025='DEFERRED_OWNER_REQUEST_ONLY', btc_books='DEFERRED_OWNER_REQUEST_ONLY')


def retirement_plan(raws, *, released_source_hashes, pinned_hashes, accepted_hashes):
    """Exact dry-run allowlist only; a candidate is NOT permission to unlink."""
    result = []
    seen = set()
    for item in raws:
        identity = item['sha256']
        if identity in seen:
            continue
        seen.add(identity)
        reasons = []
        if identity not in released_source_hashes:
            reasons.append('NO_SOURCE_COMPLETE_ACCEPTED_CANONICAL_REPLACEMENT')
        if identity not in accepted_hashes:
            reasons.append('MISSING_ALL_MESSAGE_READBACK_AND_REPLAY_ACCEPTANCE')
        if identity in pinned_hashes:
            reasons.append('SHARED_EVIDENCE_OR_RUN_PIN')
        path = Path(item['path'])
        if path.is_symlink() or not path.is_absolute():
            reasons.append('UNSAFE_OR_UNRESOLVED_EXACT_TARGET')
        result.append(dict(path=str(path), sha256=identity, bytes=item['bytes'],
                           eligible=not reasons, reasons=reasons))
    return dict(mode='DRY_RUN_NO_DELETION', files=result,
                eligible_bytes=sum(r['bytes'] for r in result if r['eligible']), deleted_bytes=0)


def two_leg_report(coverage, frames):
    """Finite streaming acceptance aggregate, never hold the complete joint tape."""
    required = {'BETH-ETH', 'ETH-USDT'}
    if set(coverage) != required or any(not r.get('book_replay') or not r.get('native_quantity') for r in coverage.values()):
        raise QualificationError('accepted native authority required for both exact legs')
    counts, first, last = {}, None, None
    valid = total = 0
    for frame in frames:
        total += 1
        valid += int(frame.valid)
        first = frame.event.known_ms if first is None else first
        last = frame.event.known_ms
        for issue in frame.issues:
            counts[issue] = counts.get(issue, 0)+1
        if any(book.known_ms > frame.event.known_ms for book in frame.books):
            raise QualificationError('future leak in actual two-leg view')
    return dict(status='NATIVE_TWO_LEG_MARKET_DATA_ONLY', events=total, eligible_views=valid,
                invalid_views=total-valid, issues=counts, first_ms=first, last_ms=last,
                engine_integration=False, economic_conversion=False, queue_observed=False,
                staking='NOT_APPLICABLE_TWO_LEG_SCOPE', triangle='NOT_APPLICABLE_NO_THIRD_LEG')
