"""Finish ONE complete ranking day across accepted daily bar rotations.

No transport, publication, persistent row cache or alternate reader. The
candidate owns an authenticated copy of the old index. Metadata may DEFER a
day, never certify it: every old cell is subsequently read by the unchanged
public SDK; new cells come only from TailIndex's original audited append.
"""
from collectors.okx.venue_bars import DAY, Instrument, require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_views import DAILY_PRESETS
from tools.okx_overnight.f_finish_f4_membership import DailyMembership, MAX_BYTES


class DailyRotation:
    def __init__(self, db, *, guard, charge):
        self.guard, self.charge = guard, charge
        guard()
        series = db.execute('SELECT market,instrument,kind,interval,base,quote,expiry_ms '
            'FROM series ORDER BY id LIMIT 1001').fetchall()
        latest = db.execute('SELECT preset,MAX(effective_from_ms) FROM universe '
            'GROUP BY preset LIMIT 7').fetchall()
        charge('read_bytes', len(encoded([series, latest])))
        require(len(latest) == 6 and {r[0] for r in latest} == set(DAILY_PRESETS)
            and len({r[1] for r in latest}) == 1,
            'F4_DAILY_ROTATION_ALL_SIX_PRIOR_PRESETS_SHARE_ONE_FRONTIER')
        day = latest[0][1]
        self.membership = DailyMembership(day, series)
        self.expected = tuple(v for v in series if self.membership.eligible(v))
        self.day = day
        # Validate the entire immediately preceding membership, not just MAX.
        for preset in DAILY_PRESETS:
            rows = db.execute('SELECT effective_to_ms,instrument,ranking_day_ms,proof_verified '
                'FROM universe WHERE preset=? AND effective_from_ms=? LIMIT 1001',
                (preset, day)).fetchall()
            charge('read_bytes', len(encoded(rows)))
            require(0 < len(rows) <= 1000 and len({r[1] for r in rows}) == len(rows)
                and all(r[0] == day + DAY and r[2] == day - DAY
                    and type(r[3]) is int and r[3] in (0, 1) for r in rows),
                'F4_DAILY_ROTATION_PREVIOUS_DAY_EXACT_NO_DUPLICATE_OR_GAP')
        self.new = set()
        self.attempted = False

    def capture(self, series, rows):
        """Only TailIndex calls AFTER original typed append and physical SHA."""
        require(not self.attempted, 'F4_DAILY_ROTATION_CAPTURE_BEFORE_FINALIZATION')
        if not self.membership.eligible(series):
            return
        for row in rows:
            if row['time'] == self.day:
                self.membership.accept(row, series=series)
                self.new.add(series)

    def complete(self, candidate, context, *, now_ms):
        from tools.okx_overnight import f_finish_f4_public as public
        require(not self.attempted and type(now_ms) is int and now_ms >= 0,
            'F4_DAILY_ROTATION_ONE_FIXED_CLOCK_FINALIZATION')
        self.attempted = True
        self.guard()
        missing = []
        for series in self.expected:
            # These are rejection/scheduling checks, NOT financial proof.
            native = series[:4]
            ids = candidate.db.execute('SELECT id FROM series WHERE market=? AND instrument=? '
                'AND kind=? AND interval=? LIMIT 2', native).fetchall()
            require(len(ids) == 1, 'F4_DAILY_ROTATION_EXACT_PRIOR_SERIES')
            sid = ids[0][0]
            parts = candidate.db.execute('SELECT path FROM parts WHERE series_id=? '
                'AND first_ms<=? AND last_ms>=? LIMIT 2', (sid, self.day, self.day)).fetchall()
            coverage = candidate.db.execute('SELECT expected,observed,missing FROM coverage '
                'WHERE series_id=? AND start_ms<=? AND end_ms>=? LIMIT 2',
                (sid, self.day, self.day + DAY)).fetchall()
            self.charge('read_bytes', len(encoded([ids, parts, coverage])))
            require(len(parts) <= 1 and len(coverage) <= 1,
                'F4_DAILY_ROTATION_AMBIGUOUS_PART_OR_COVERAGE_NOT_DEFERRED')
            if not parts or not coverage or coverage[0][2] != 0 or coverage[0][0] != coverage[0][1]:
                missing.append(series[1])
        report = dict(status='F4_PRIVATE_DAILY_ROTATION_DEFERRED_NOT_RELEASE',
            ranking_day_ms=self.day, expected_series=len(self.expected), missing=missing,
            new_cells=len(self.new), old_sdk_cells=0, consumer_released=False,
            historical_universe_proof_verified=False, provider_gets=0)
        require(len(encoded(report)) <= MAX_BYTES, 'F4_DAILY_ROTATION_REPORT_BYTE_CAP')
        # Closed-day causality and completeness precede ALL old payload IO.
        if now_ms < self.day + DAY or missing:
            report['reason'] = 'PREVIOUS_DAY_NOT_CLOSED' if now_ms < self.day + DAY else 'INCOMPLETE_DAY'
            return None, report
        require(type(context) is public.CycleReaders and context.root == candidate.storage
            and context.guard == candidate.guard and context.charge == candidate.charge,
            'F4_DAILY_ROTATION_ORIGINAL_PINNED_CYCLE_READER_AND_METERS')
        context.check()
        for series in self.expected:
            self.guard()
            if series in self.new:
                continue
            market, symbol, _, _, base, quote, expiry = series
            reader = context.reader('daily', Instrument(symbol, market, base, quote, expiry))
            require(reader.snapshot_id == candidate.snapshot and reader.release['index'] == candidate.old_index,
                'F4_DAILY_ROTATION_EXACT_PRIOR_SNAPSHOT_AND_INDEX_NO_LATEST')
            rows, _ = public._rows(reader, symbol, self.day, self.day + DAY,
                guard=self.guard, charge=self.charge)
            require(len(rows) == 1 and rows[0]['time'] == self.day,
                'F4_DAILY_ROTATION_ONE_EXACT_ORIGINAL_SDK_CELL')
            self.membership.accept(rows[0], series=series)
            report['old_sdk_cells'] += 1
            context.check()
        built = self.membership.build()
        require(report['old_sdk_cells'] + report['new_cells'] == built['expected_series'],
            'F4_DAILY_ROTATION_ALL_ELIGIBLE_CELLS_PHYSICALLY_ACCOUNTED')
        report.update(status='F4_PRIVATE_COMPLETE_ROTATED_DAY_NOT_RELEASE', reason='ALL_CELLS_VERIFIED')
        self.guard()
        return self.membership, report
