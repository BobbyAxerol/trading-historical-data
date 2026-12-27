"""Bounded retained-metadata worklist, never a V06 release certificate.

Reuse the original frozen-plan and native-grid validators. The caller must
authenticate its input metadata independently. Even matching old aggregates
does NOT authenticate a windows.jsonl omitted from the old receipt's hashes.
No file, database, provider, writer, cursor or publisher is opened here.
"""
from collections import Counter

from .venue_bars import require
from .venue_capture_acceptance import planned_requests, retained_windows
from .venue_journal import encoded
from .venue_window_acceptance import _DescendingGrid

COUNTS = ('pages_audited', 'selected_source_rows', 'written_rows',
          'unchanged_rows', 'revision_rows')
GRID_COUNTS = ('expected_grid_points', 'selected_rows_seen', 'unique_grid_points',
               'adjacent_page_overlap_rows', 'missing_grid_points', 'gap_runs')


def _count(value):
    return type(value) is int and value >= 0


def _window(request, saved, report):
    require(isinstance(report, dict) and report.get('binding') == saved['binding']
        and report.get('series') == saved['series']
        and all(_count(report.get(key)) for key in COUNTS),
        'V06_HANDOFF_EXACT_REPORT_IDENTITY_COUNTS')
    require(report['pages_audited'] == saved['pages']
        and report['written_rows'] == (saved['rows'] or 0)
        and report['unchanged_rows'] == (saved['unchanged'] or 0)
        and report['revision_rows'] == (saved['revisions'] or 0)
        and report['selected_source_rows'] == report['written_rows']+report['unchanged_rows']
        and report.get('final_cursor') == saved['cursor']
        and report.get('source_disposition') == saved['status'],
        'V06_HANDOFF_RETAINED_CAPTURE_DRIFT')
    require(report.get('status') == ('WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE'
            if saved['pages'] else 'EMPTY_WINDOW_STATE_NOT_ACCEPTED')
        and report.get('cursor_chain_verified') is (saved['pages'] > 0)
        and report.get('request_boundary_reached') is (saved['status'] == 'REQUEST_BOUNDARY_REACHED')
        and report.get('revision_blocks_clean_candidate') is (report['revision_rows'] > 0)
        and all(report.get(key) is False for key in
            ('source_history_complete', 'data_accepted', 'consumer_released')),
        'V06_HANDOFF_UNACCEPTED_ORIGINAL_REPORT_REQUIRED')
    grid = report.get('grid_coverage')
    expected = _DescendingGrid(request).finish('SOURCE_EMPTY_UNRESOLVED')
    require(isinstance(grid, dict) and all(_count(grid.get(key)) for key in GRID_COUNTS)
        and all(type(grid.get(key)) is int and grid[key] == expected[key] for key in
            ('requested_start_ms', 'requested_end_ms', 'audited_end_exclusive_ms',
             'step_ms', 'expected_grid_points'))
        and grid['unique_grid_points']+grid['missing_grid_points'] == grid['expected_grid_points']
        and grid['unique_grid_points']+grid['adjacent_page_overlap_rows'] == grid['selected_rows_seen']
        and grid['selected_rows_seen'] == report['selected_source_rows'],
        'V06_HANDOFF_NATIVE_GRID_IDENTITY_CARDINALITY')
    complete = (saved['status'] == 'REQUEST_BOUNDARY_REACHED'
                and grid['unique_grid_points'] > 0 and grid['missing_grid_points'] == 0)
    require(grid.get('effective_grid_complete') is complete
        and grid.get('requested_grid_complete') is (complete and
            grid['audited_end_exclusive_ms'] == request.end_ms)
        and all(grid.get(key) is False for key in ('historical_listing_proof_verified',
            'source_history_complete', 'data_accepted', 'consumer_released')),
        'V06_HANDOFF_NO_COMPLETENESS_OR_LIFECYCLE_PROMOTION')
    return grid


def review_retained_coverage(plan, capture, audit, reports, *, emit=lambda row: None):
    """Stream a per-window review worklist and bounded per-series totals.

    Whole-series quarantine is retained, even for a later complete window.
    A clean grid may only nominate canonical PREPARATION; it cannot release
    data, prove historical lifecycle, drain pending or advance an updater.
    No concatenation/min-max interval union hides a missing requested window.
    """
    require(callable(emit), 'V06_HANDOFF_EXPLICIT_SINK')
    requests = planned_requests(plan)
    saved = retained_windows(capture, requests)
    require(capture.get('status') == 'CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE'
        and type(capture.get('tasks_total')) is int and capture['tasks_total'] == len(requests)
        and capture.get('consumer_released') is capture.get('source_history_complete') is False,
        'V06_HANDOFF_UNACCEPTED_STOPPED_CAPTURE')
    require(isinstance(audit, dict) and audit.get('status') ==
        'V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE'
        and all(_count(audit.get(key)) for key in ('planned_tasks', 'initialized_windows',
            'uninitialized_tasks', 'pages_audited', 'unresolved_pending_rows'))
        and all(audit.get(key) is False for key in
            ('data_accepted', 'consumer_released', 'source_history_complete',
             'compaction_performed', 'reader_benchmark_performed')),
        'V06_HANDOFF_SOURCE_AUDIT_NOT_RELEASE')
    quarantines = capture.get('quarantines', {})
    require(isinstance(quarantines, dict) and len(quarantines) <= len(requests),
        'V06_HANDOFF_BOUNDED_RETAINED_QUARANTINES')
    symbols, bindings = set(), set()
    for key, witness in quarantines.items():
        require(isinstance(witness, dict) and witness.get('binding') in saved,
            'V06_HANDOFF_QUARANTINE_KNOWN_BINDING')
        binding = witness['binding']; kind, request = requests[binding]
        symbol = request.instrument['inst_id']; reason = witness.get('reason')
        whole = reason in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW'}
        require(reason in {'OKX_PRE_LISTING_ROW', 'OKX_POST_EXPIRY_ROW',
                          'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS'}
            and key == ('symbol:'+symbol if whole else 'binding:'+binding)
            and witness.get('symbol') == symbol and witness.get('journal') == kind,
            'V06_HANDOFF_RETAINED_QUARANTINE_IDENTITY')
        (symbols if whole else bindings).add(symbol if whole else binding)

    groups, totals = {}, {kind: Counter() for kind in ('minute', 'metrics')}
    seen = set()

    def group(request):
        series = encoded([request.kind, request.instrument['inst_id']]).decode()
        if series not in groups:
            require(len(groups) < 256, 'V06_HANDOFF_BOUNDED_NATIVE_SERIES')
            groups[series] = dict(series=series, symbol=request.instrument['inst_id'],
                market=request.instrument['inst_type'], kind=request.kind,
                planned_windows=0, initialized_windows=0, canonical_preparation_windows=0,
                complete_requested_grid_windows=0, retained_rows=0,
                unresolved_windows=0, reasons=Counter())
        return groups[series]

    def disposition(binding, request, grid):
        out = group(request); reasons = []
        if grid is None:
            reasons.append('NOT_INITIALIZED_NOT_EOF')
        elif not grid['requested_grid_complete']:
            reasons.append('ORIGINAL_REQUEST_NOT_COMPLETE')
        if request.instrument['inst_id'] in symbols or binding in bindings:
            reasons.append('RETAINED_QUARANTINE_NO_MASK_REMOVAL')
        if request.instrument['inst_type'] == 'FUTURES' and request.instrument['listed_ms'] is None:
            reasons.append('DATED_CONTRACT_LISTING_UNKNOWN')
        if binding in saved and saved[binding]['status'] not in {
                'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}:
            reasons.append('NONTERMINAL_CHECKPOINT_PENDING_RECOVERY_REQUIRED')
        if binding in saved and (saved[binding]['revisions'] or 0):
            reasons.append('SOURCE_REVISION_UNRESOLVED')
        out['planned_windows'] += 1
        out['unresolved_windows'] += bool(reasons)
        out['canonical_preparation_windows'] += not reasons
        out['reasons'].update(reasons)
        emit(dict(binding=binding, series=out['series'], start_ms=request.start_ms,
            end_exclusive_ms=request.end_ms, blockers=reasons,
            status='BLOCKED_RETAINED' if reasons else 'CANONICAL_PREPARATION_REVIEW_ONLY',
            source_history_complete=False, data_accepted=False, consumer_released=False,
            runtime_authorized=False))

    for report in reports:
        require(isinstance(report, dict) and report.get('binding') in saved
            and report['binding'] not in seen, 'V06_HANDOFF_FOREIGN_OR_DUPLICATE_WINDOW')
        binding = report['binding']; kind, request = requests[binding]
        require(report.get('kind') == kind, 'V06_HANDOFF_EXACT_JOURNAL_KIND')
        grid = _window(request, saved[binding], report)
        seen.add(binding); out = group(request)
        out['initialized_windows'] += 1; out['retained_rows'] += report['written_rows']
        out['complete_requested_grid_windows'] += grid['requested_grid_complete']
        for key in COUNTS: totals[kind][key] += report[key]
        for key in ('unique_grid_points', 'missing_grid_points'):
            totals[kind][key] += grid[key]
        disposition(binding, request, grid)
    require(seen == set(saved), 'V06_HANDOFF_MISSING_INITIALIZED_REPORT')
    missing = sorted(set(requests)-seen)
    require(audit.get('planned_tasks') == len(requests)
        and audit.get('initialized_windows') == len(seen)
        and audit.get('uninitialized_tasks') == len(missing)
        and audit.get('uninitialized_bindings') == missing
        and audit.get('pages_audited') == sum(t['pages_audited'] for t in totals.values()),
        'V06_HANDOFF_FROZEN_PLAN_AUDIT_TOTALS')
    for kind, total in totals.items():
        old = audit['journals'][kind]
        require(all(_count(old.get(key)) for key in ('windows', 'pages', 'written_rows',
            'selected_source_rows', 'revision_rows', 'requested_window_unique_grid_points',
            'requested_window_missing_grid_points'))
            and old['global_current_cardinality_verified'] is True
            and old['current_events_reconciled'] is True
            and old['global_revision_table_empty'] is True
            and old['windows'] == sum(requests[b][0] == kind for b in seen)
            and old['pages'] == total['pages_audited']
            and old['written_rows'] == total['written_rows']
            and old['selected_source_rows'] == total['selected_source_rows']
            and old['revision_rows'] == total['revision_rows']
            and old['revision_rows'] == 0
            and old['requested_window_unique_grid_points'] == total['unique_grid_points']
            and old['requested_window_missing_grid_points'] == total['missing_grid_points'],
            'V06_HANDOFF_SOURCE_CURRENT_GRID_AGGREGATES')
    for binding in missing:
        disposition(binding, requests[binding][1], None)
    return dict(status='RETAINED_METADATA_REVIEW_NOT_CANONICAL_ACCEPTANCE',
        planned_windows=len(requests), initialized_windows=len(seen),
        uninitialized_windows=len(missing), series=sorted(groups.values(), key=lambda g:g['series']),
        unresolved_pending_rows=audit['unresolved_pending_rows'],
        quarantine_masks_preserved=len(quarantines), physical_source_proof_verified=False,
        remaining_gates=['INDEPENDENT_LIFECYCLE_AND_PENDING_SOURCE_DISPOSITION',
            'FINITE_CANONICAL_HASH_READBACK_AND_PUBLIC_OVERLAP',
            'INSTALLED_READER_CURSOR_RAM_BENCHMARK', 'REAL_USERS_AND_ADDITIVE_PUBLICATION'],
        source_history_complete=False, data_accepted=False, consumer_released=False,
        runtime_authorized=False, provider_gets=0, runtime_writes=0, raw_deleted=0)
