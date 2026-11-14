"""Bounded original-source/current-pointer reconciliation; not full acceptance.

Reuse the writer's EXACT sparse-row digest. Arrow's full physical schema adds
NULL columns, so hashing a decoded Parquet dict instead changes its meaning.
The caller must use the admitted physical page auditor and read-only pinned
inventory; a callback/fixture by itself is not actual runtime qualification.
"""
import re

from .venue_bars import require
from .venue_journal import digest, encoded
from .venue_page_acceptance import header

CURRENT_COLUMNS = frozenset(('series', 'event_key', 'digest', 'binding', 'page', 'row_no'))


def reconcile_page_current(page, request, proof, *, lookup):
    """One lookup of <=300/100 keys, including unchanged source overlaps.

    Every written row must still own its exact (binding,page,row_no). An
    unchanged overlap must point elsewhere (earlier within the same window).
    Revisions block this clean-candidate path; never accept last-write-wins.
    Global extra/missing-event count, revisions, lifecycle/coverage and reader
    acceptance remain the controller's responsibility after ALL page proofs.
    """
    binding, limit = header(page, request)
    require(callable(lookup) and isinstance(proof, dict)
        and proof.get('status') == 'EXACT_PAGE_PROJECTION_PASS_NOT_GLOBAL_ACCEPTANCE'
        and proof.get('binding') == binding
        and all(type(proof.get(k)) is int for k in ('ordinal', 'written_rows',
                'unchanged_rows_require_global_reconciliation', 'revision_rows'))
        and proof['ordinal'] == page['ordinal']
        and proof.get('written_rows') == page['written']
        and proof.get('unchanged_rows_require_global_reconciliation') == page['unchanged']
        and proof.get('revision_rows') == page['revisions'], 'V06_CURRENT_EXACT_PAGE_PROOF')
    require(page['revisions'] == 0 and proof.get('revision_blocks_clean_candidate') is False,
        'V06_CURRENT_REVISION_BLOCKS_CLEAN_CANDIDATE')
    rows, written = proof.get('normalized_source_rows'), proof.get('written_source_times')
    require(isinstance(rows, list) and len(rows) == page['selected'] <= limit
        and all(isinstance(row, dict) and type(row.get('time')) is int
                and request.start_ms <= row['time'] < request.end_ms for row in rows)
        and isinstance(written, list) and len(written) == page['written']
        and all(type(t) is int for t in written), 'V06_CURRENT_BOUNDED_PAGE_ROWS')
    times = [row['time'] for row in rows]
    require(times == sorted(set(times)) and written == sorted(set(written))
        and set(written).issubset(times), 'V06_CURRENT_EXACT_SOURCE_WRITTEN_KEYS')
    current = lookup(times)  # once per page; never once per source row
    require(isinstance(current, dict) and len(current) == len(times)
        and all(type(t) is int for t in current) and set(current) == set(times),
        'V06_CURRENT_MISSING_OR_EXTRA_SOURCE_KEY')
    series = encoded([request.kind, request.instrument['inst_id']]).decode()
    written_ordinals = {t: i for i, t in enumerate(written)}
    for row in rows:
        stamp = row['time']; value = current[stamp]
        require(isinstance(value, dict) and set(value) == CURRENT_COLUMNS
            and value['series'] == series and value['event_key'] == str(stamp)
            and value['digest'] == digest(row)
            and isinstance(value['binding'], str) and re.fullmatch('[a-f0-9]{64}', value['binding'])
            and type(value['page']) is int and 0 <= value['page'] < 150000
            and type(value['row_no']) is int and 0 <= value['row_no'] < limit,
            'V06_CURRENT_NATIVE_DIGEST_OR_POINTER')
        if stamp in written_ordinals:
            require((value['binding'], value['page'], value['row_no']) ==
                (binding, page['ordinal'], written_ordinals[stamp]),
                'V06_CURRENT_WRITTEN_ROW_LOCATOR_MISMATCH')
        else:
            require(value['binding'] != binding or value['page'] < page['ordinal'],
                'V06_CURRENT_UNCHANGED_MUST_PREEXIST_PAGE')
    return dict(status='PAGE_CURRENT_RECONCILED_NOT_GLOBAL_ACCEPTANCE',
        binding=binding, ordinal=page['ordinal'], selected_source_rows_checked=len(rows),
        written_locators_checked=len(written), unchanged_rows_checked=page['unchanged'],
        page_current_events_reconciled=True, global_cardinality_verified=False,
        current_events_reconciled=False, data_accepted=False, source_history_complete=False,
        consumer_released=False, runtime_writes=0, raw_deleted=0)
