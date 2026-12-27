"""Bounded minute-page coalescing for a future admitted canonical writer.

No Arrow import, IO, lifecycle admission, transport or publication. A private
sink may see batches BEFORE the final window is checked; never expose them
until the caller's physical/global/reader/release gates have all passed.
"""
from copy import deepcopy

from .venue_bars import require
from .venue_current_acceptance import reconcile_page_current
from .venue_journal import encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import request_binding
from .venue_window_acceptance import _DescendingGrid


class MinuteBatches:
    """One window, <=4096rows/8MiB encoded buffer plus one <=300-row page.

    Only original written locators are emitted. Unchanged overlaps are STILL
    reconciled against current_events, not silently dropped before checking.
    The original page auditor owns raw/Parquet normalization and actual hash
    checks; the caller supplies that proof and its admitted indexed lookup.
    Batch callbacks are synchronous and must not retain an unbounded history.
    """
    def __init__(self, request, *, emit, max_rows=4096, max_bytes=8*1024**2):
        require(type(request) is MinuteRequest and callable(emit)
            and type(max_rows) is int and 1 <= max_rows <= 4096
            and type(max_bytes) is int and 1024 <= max_bytes <= 8*1024**2,
            'V06_BATCH_EXPLICIT_MINUTE_SINK_AND_BOUNDS')
        self.binding, _ = request_binding(request)
        self.request, self.emit = deepcopy(request), emit
        self.max_rows, self.max_bytes = max_rows, max_bytes
        self.grid = _DescendingGrid(request)
        self.rows, self.bytes = [], 0
        self.pages = self.written = self.selected = self.unchanged = 0
        self.batches = self.emitted = self.peak_rows = self.peak_bytes = 0
        self.last_written = None
        self.source_cursor = None
        self.disposition = 'IN_PROGRESS'
        self.failed = self.finished = False

    def _live(self):
        require(not self.failed and not self.finished, 'V06_BATCH_CLOSED_OR_STICKY_FAILURE')

    def _flush(self):
        if not self.rows:
            return
        # Pages arrive newest-first but every owned Parquet shard is sorted.
        batch = sorted(self.rows, key=lambda row: row['time'])
        self.emit(dict(binding=self.binding, ordinal=self.batches,
            first_ms=batch[0]['time'], last_ms=batch[-1]['time'],
            rows=batch, encoded_row_bytes=self.bytes,
            status='PRIVATE_BATCH_NOT_CANONICAL_ACCEPTANCE',
            consumer_released=False))
        self.emitted += len(batch); self.batches += 1
        self.rows, self.bytes = [], 0

    def add(self, page, proof, *, lookup):
        """Check the complete original page before forwarding owned rows."""
        self._live()
        try:
            require(self.disposition not in {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}
                and type(page.get('ordinal')) is int and page['ordinal'] == self.pages
                and proof.get('source_cursor') == self.source_cursor,
                'V06_BATCH_EXACT_ORDINAL_CURSOR_CHAIN')
            checked = reconcile_page_current(page, self.request, proof, lookup=lookup)
            rows, written = proof['normalized_source_rows'], proof['written_source_times']
            self.grid.feed(rows)
            next_cursor = proof.get('next_cursor')
            status = proof.get('source_disposition')
            require(type(proof.get('source_rows')) is int and len(rows) <= proof['source_rows'] <= 300,
                'V06_BATCH_NATIVE_SOURCE_COUNT')
            if proof['source_rows']:
                upper = self.request.end_ms if self.source_cursor is None else int(self.source_cursor)
                require(type(next_cursor) is int and next_cursor == page['min_ms'] < upper
                    and status == ('REQUEST_BOUNDARY_REACHED' if next_cursor <= self.request.start_ms
                                   else 'PAGE_COMMITTED_NOT_COMPLETE'),
                    'V06_BATCH_NATIVE_CURSOR_PROGRESS')
                self.source_cursor = str(next_cursor)
            else:
                require(next_cursor == self.source_cursor and status == 'SOURCE_EMPTY_UNRESOLVED',
                    'V06_BATCH_EMPTY_NOT_EOF')
            owned = {row['time']: row for row in rows}
            # Reverse the <=300-row page only. Never sort/hold the whole window.
            pending = []
            previous = self.last_written
            for stamp in reversed(written):
                require(previous is None or stamp < previous,
                    'V06_BATCH_WRITTEN_KEYS_MUST_BE_STRICTLY_OLDER')
                item = deepcopy(owned[stamp])
                weight = len(encoded(item))
                require(weight <= self.max_bytes, 'V06_BATCH_SINGLE_ROW_BYTE_CAP')
                pending.append((item, weight)); previous = stamp
            for item, weight in pending:
                if len(self.rows) == self.max_rows or self.bytes+weight > self.max_bytes:
                    self._flush()
                self.rows.append(item); self.bytes += weight
                self.peak_rows = max(self.peak_rows, len(self.rows))
                self.peak_bytes = max(self.peak_bytes, self.bytes)
            self.last_written = previous
            self.pages += 1; self.written += page['written']
            self.selected += checked['selected_source_rows_checked']
            self.unchanged += page['unchanged']; self.disposition = status
        except BaseException:
            self.failed = True
            raise

    def finish(self, window):
        """Close only against the matching complete original grid result.

        This checks one source window, not quarantine/lifecycle/other windows,
        codec precision, public overlap or release. A caller cannot turn this
        private result into a full-series certificate by concatenating ranges.
        """
        self._live()
        try:
            require(isinstance(window, dict) and window.get('binding') == self.binding
                and window.get('status') == 'WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE'
                and all(type(window.get(key)) is int and window[key] == expected for key, expected in
                    (('pages_audited', self.pages), ('selected_source_rows', self.selected),
                     ('written_rows', self.written), ('unchanged_rows', self.unchanged),
                     ('revision_rows', 0)))
                and window.get('cursor_chain_verified') is True
                and window.get('request_boundary_reached') is True
                and window.get('revision_blocks_clean_candidate') is False
                and window.get('source_disposition') == self.disposition == 'REQUEST_BOUNDARY_REACHED'
                and window.get('final_cursor') == self.source_cursor
                and all(window.get(key) is False for key in
                    ('data_accepted', 'consumer_released', 'source_history_complete')),
                'V06_BATCH_MATCHING_COMPLETE_ORIGINAL_WINDOW')
            measured = self.grid.finish(self.disposition)
            require(measured == window.get('grid_coverage')
                and measured['requested_grid_complete'] is True
                and self.written == measured['unique_grid_points'],
                'V06_BATCH_EXACT_NATIVE_GRID_NO_SYNTHETIC_FILL')
            self._flush()
            require(self.emitted == self.written, 'V06_BATCH_WRITTEN_ROW_CONSERVATION')
            self.finished = True
            return dict(status='PRIVATE_MINUTE_BATCHES_CLOSED_NOT_CANONICAL_ACCEPTANCE',
                binding=self.binding, pages=self.pages, written_rows=self.written,
                selected_rows_reconciled=self.selected, unchanged_rows_reconciled=self.unchanged,
                emitted_rows=self.emitted, batches=self.batches,
                peak_retained_rows=self.peak_rows, peak_encoded_row_bytes=self.peak_bytes,
                native_codec_validated=False, physical_source_proof_verified=False,
                data_accepted=False, consumer_released=False, source_history_complete=False,
                provider_gets=0, raw_deleted=0)
        except BaseException:
            self.failed = True
            raise
