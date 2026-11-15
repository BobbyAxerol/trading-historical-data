"""Bounded V06 window/page-chain reconciliation, not an acceptance launcher.

The caller admits a stopped immutable journal and supplies its read-only page
auditor and private reconciliation sink. This module opens no database/file,
keeps no history-sized collection and never acquires the writer lock. A clean
cursor chain is NOT proof of minute continuity, current_events, source history,
reader equivalence or permission to publish.
"""
from dataclasses import asdict

from .venue_bars import MINUTE, Instrument, require
from .venue_journal import encoded
from .venue_page_acceptance import header, request_binding

TERMINAL = frozenset(('REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'))
PAGE_STATUSES = TERMINAL | {'PAGE_COMMITTED_NOT_COMPLETE'}
STATE_COLUMNS = frozenset(('binding', 'request', 'series', 'cursor', 'pages', 'status'))
GAP_SHAPES = ('whole_window', 'leading', 'internal', 'trailing')


class _DescendingGrid:
    """Count gaps during the existing newest-first page scan, without sorting.

    Values/provenance and equality of repeated keys belong to the original
    page/current auditors. This counts time-grid coverage only, not economic
    reconciliation, listing proof, whole-plan completeness or release.
    Four shape counters remain exact after the eight-witness cap; they describe
    positions relative to the effective requested window, never gap causes.
    """
    def __init__(self, request):
        _, self.limit = request_binding(request)
        self.step = MINUTE if request.kind == 'minute' else 5*MINUTE
        self.start, self.requested_end = request.start_ms, request.end_ms
        expiry = Instrument(**request.instrument).expiry_ms
        self.end = max(self.start, min(self.requested_end, expiry or self.requested_end)
                       // self.step*self.step)
        require(self.start % self.step == self.requested_end % self.step == 0,
            'V06_WINDOW_COVERAGE_ALIGNED_REQUEST')
        self.frontier, self.previous = self.end, None
        self.rows = self.unique = self.overlaps = self.missing = self.gap_runs = 0
        self.gaps = []
        self.gap_shape_points = dict.fromkeys(GAP_SHAPES, 0)
        self.gap_shape_runs = dict.fromkeys(GAP_SHAPES, 0)

    def _gap(self, lo, hi):
        if lo < hi:
            points = (hi-lo)//self.step
            shape = ('whole_window' if lo == self.start and hi == self.end else
                'leading' if lo == self.start else 'trailing' if hi == self.end else
                'internal')
            self.missing += points
            self.gap_runs += 1
            self.gap_shape_points[shape] += points
            self.gap_shape_runs[shape] += 1
            if len(self.gaps) < 8:
                self.gaps.append(dict(start_ms=lo, end_ms=hi))

    def feed(self, rows):
        require(isinstance(rows, list) and len(rows) <= self.limit,
            'V06_WINDOW_COVERAGE_BOUNDED_PAGE')
        stamps = [row.get('time') if isinstance(row, dict) else None for row in rows]
        require(all(type(t) is int and self.start <= t < self.end
                    and t % self.step == 0 for t in stamps)
                and stamps == sorted(set(stamps)), 'V06_WINDOW_COVERAGE_EXACT_GRID')
        for stamp in reversed(stamps):
            self.rows += 1
            require(self.previous is None or stamp <= self.previous,
                'V06_WINDOW_COVERAGE_NEWEST_FIRST_PAGE_ORDER')
            if stamp == self.previous:
                self.overlaps += 1
                continue
            self._gap(stamp+self.step, self.frontier)
            self.frontier, self.previous = stamp, stamp
            self.unique += 1

    def finish(self, disposition):
        self._gap(self.start, self.frontier)
        expected = (self.end-self.start)//self.step
        require(self.unique+self.missing == expected,
            'V06_WINDOW_COVERAGE_GRID_CARDINALITY')
        require(sum(self.gap_shape_points.values()) == self.missing
            and sum(self.gap_shape_runs.values()) == self.gap_runs,
            'V06_WINDOW_COVERAGE_GAP_SHAPE_CARDINALITY')
        complete = (disposition == 'REQUEST_BOUNDARY_REACHED' and self.unique > 0
                    and self.missing == 0)
        return dict(status='REQUEST_GRID_COUNTED_NOT_SOURCE_OR_READER_ACCEPTANCE',
            requested_start_ms=self.start, requested_end_ms=self.requested_end,
            audited_end_exclusive_ms=self.end, step_ms=self.step,
            expected_grid_points=expected, selected_rows_seen=self.rows,
            unique_grid_points=self.unique, adjacent_page_overlap_rows=self.overlaps,
            missing_grid_points=self.missing, gap_runs=self.gap_runs,
            gap_witnesses=self.gaps, gap_witnesses_capped=self.gap_runs > len(self.gaps),
            gap_shape_points=dict(self.gap_shape_points),
            gap_shape_runs=dict(self.gap_shape_runs),
            effective_grid_complete=complete,
            requested_grid_complete=complete and self.end == self.requested_end,
            historical_listing_proof_verified=False, source_history_complete=False,
            data_accepted=False, consumer_released=False)


def audit_window(state, request, pages, *, audit, consume, reconcile_grid=False):
    """Stream (and forward) every original overlap exactly once per page.

    pages must be an ordinal-ordered iterable of committed page records, not
    an array materializing the journal. audit(page, request) must use the exact
    admitted read_and_audit_page implementation in an actual scan. consume
    receives ALL normalized source rows, including unchanged overlaps; it must
    not release a candidate before final checkpoint/global reconciliation.
    Neither an injected callback nor a source fixture is runtime authority.
    """
    binding, limit = request_binding(request)
    require(type(reconcile_grid) is bool, 'V06_WINDOW_COVERAGE_EXPLICIT_OPTION')
    require(isinstance(state, dict) and set(state) == STATE_COLUMNS
        and state['binding'] == binding
        and state['request'] == encoded(asdict(request)).decode()
        and state['series'] == encoded([request.kind, request.instrument['inst_id']]).decode(),
        'V06_WINDOW_EXACT_REQUEST_SERIES_BINDING')
    require(type(state['pages']) is int and 0 <= state['pages'] <= 150000
        and state['status'] in PAGE_STATUSES | {'IN_PROGRESS'}
        and (state['cursor'] is None or isinstance(state['cursor'], str)
            and state['cursor'].isdigit()), 'V06_WINDOW_EXPLICIT_CHECKPOINT_STATE')
    require(callable(audit) and callable(consume), 'V06_WINDOW_EXPLICIT_AUDITOR_AND_SINK')
    grid = _DescendingGrid(request) if reconcile_grid else None
    cursor = None
    status = 'IN_PROGRESS'
    count = source_rows = selected = written = unchanged = revisions = 0
    for page in pages:
        require(count < state['pages'] and status not in TERMINAL,
            'V06_WINDOW_NO_EXTRA_OR_POST_TERMINAL_PAGE')
        header(page, request)
        require(page['ordinal'] == count, 'V06_WINDOW_CONTIGUOUS_PAGE_ORDINALS')
        proof = audit(page, request)
        require(isinstance(proof, dict)
            and proof.get('status') == 'EXACT_PAGE_PROJECTION_PASS_NOT_GLOBAL_ACCEPTANCE'
            and proof.get('binding') == binding and proof.get('ordinal') == count
            and proof.get('source_cursor') == cursor,
            'V06_WINDOW_RAW_CURSOR_CHAIN_MISMATCH')
        next_cursor = proof.get('next_cursor')
        page_status = proof.get('source_disposition')
        require(type(proof.get('source_rows')) is int and 0 <= proof['source_rows'] <= limit
            and page_status in PAGE_STATUSES, 'V06_WINDOW_EXACT_PAGE_RESULT')
        if proof['source_rows']:
            upper = request.end_ms if cursor is None else int(cursor)
            require(type(next_cursor) is int and next_cursor == page['min_ms'] < upper,
                'V06_WINDOW_STRICT_OLDER_SOURCE_CURSOR')
            expected = ('REQUEST_BOUNDARY_REACHED' if next_cursor <= request.start_ms
                else 'PAGE_COMMITTED_NOT_COMPLETE')
            require(page_status == expected, 'V06_WINDOW_EXACT_BOUNDARY_DISPOSITION')
            cursor = str(next_cursor)
        else:
            require(next_cursor == cursor and page_status == 'SOURCE_EMPTY_UNRESOLVED',
                'V06_WINDOW_EMPTY_IS_UNRESOLVED_NOT_PROGRESS')
        rows = proof.get('normalized_source_rows')
        require(isinstance(rows, list) and len(rows) == page['selected'] <= limit
            and proof.get('written_rows') == page['written']
            and proof.get('unchanged_rows_require_global_reconciliation') == page['unchanged']
            and proof.get('revision_rows') == page['revisions'],
            'V06_WINDOW_PAGE_COUNTS_AND_SOURCE_FORWARDING')
        if grid is not None:
            grid.feed(rows)
        consume(rows)
        count += 1
        source_rows += proof['source_rows']
        selected += page['selected']; written += page['written']
        unchanged += page['unchanged']; revisions += page['revisions']
        status = page_status
    require(count == state['pages'] and cursor == state['cursor'] and status == state['status'],
        'V06_WINDOW_FINAL_CHECKPOINT_OR_MISSING_PAGE')
    result = dict(status='WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE' if count
        else 'EMPTY_WINDOW_STATE_NOT_ACCEPTED', binding=binding, series=state['series'],
        pages_audited=count, cursor_chain_verified=count > 0, source_rows=source_rows,
        selected_source_rows=selected, written_rows=written, unchanged_rows=unchanged,
        revision_rows=revisions, revision_blocks_clean_candidate=revisions > 0,
        final_cursor=cursor, source_disposition=status,
        request_boundary_reached=status == 'REQUEST_BOUNDARY_REACHED',
        current_events_reconciled=False, cross_file_coverage_verified=False,
        source_history_complete=False, data_accepted=False, consumer_released=False,
        direct_io=False, caller_owned_auditor_and_sink=True)
    if grid is not None:
        result['grid_coverage'] = grid.finish(status)
        require(result['grid_coverage']['selected_rows_seen'] == selected,
            'V06_WINDOW_COVERAGE_SELECTED_COUNT')
    return result
