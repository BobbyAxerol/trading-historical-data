"""PRIVATE one-day membership assembly after actual qualified tail append.

Pure bounded metadata; no IO, native codec, discovery, transport or release.
The caller must authenticate ALL prior series from the immutable released
index, and the physical hash/native/source/overlap evidence before accept().
A tuple supplied here is not proof that this was the complete original index.
The caller also owns atomic insertion of all six presets without overwriting
old membership or bridging an unqualified ranking-day gap.

Reuse the original daily_universe availability, exact quote-volume ordering
and quality flags. Current released coverage remains NOT historical PIT.
Only one ranking-day cell per eligible series is retained as immutable bytes;
previous days are never cached, padded or silently substituted.
"""
from decimal import Decimal

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import DAY, Instrument, require
from collectors.okx.venue_canonical_writer import canonical_encoded
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_views import DAILY_PRESETS, ViewLimits, _bar, daily_universe

MAX_SERIES = 1000
MAX_BYTES = 2 * 1024**2
BASIS = 'CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT'


def _series(value):
    """Exact old-index tuple, not current ticker/request metadata."""
    require(type(value) is tuple and len(value) == 7
        and all(type(item) is str and 0 < len(item) <= 128 for item in value[:6])
        and (value[6] is None or type(value[6]) is int and 0 < value[6] <= 2**63 - 1),
        'F4_MEMBERSHIP_EXACT_BOUNDED_OLD_SERIES_METADATA')
    market, symbol, kind, interval, base, quote, expiry = value
    Instrument(symbol, market, base, quote, expiry).validate()
    require(kind == 'bars' and interval in {'1m', '1Dutc'}
        or kind == 'metrics' and interval == '5m',
        'F4_MEMBERSHIP_KNOWN_RELEASED_VENUE_SERIES_KIND_AND_INTERVAL')
    return value


def _eligible(value):
    market, _, kind, interval, _, quote, _ = value
    return market in {'SPOT', 'SWAP'} and quote == 'USDT' and kind == 'bars' and interval == '1Dutc'


def _freeze(row):
    require(type(row) is dict and 0 < len(row) <= 128,
        'F4_MEMBERSHIP_BOUNDED_ORIGINAL_ROW_MAPPING')
    # Bound transient encoding too, before canonical_encoded's 16KiB hard cap.
    for key, value in row.items():
        require(type(key) is str and 0 < len(key) <= 128,
            'F4_MEMBERSHIP_BOUNDED_ORIGINAL_FIELD')
        if type(value) is str:
            require(len(value) <= 16384, 'F4_MEMBERSHIP_BOUNDED_ORIGINAL_TEXT')
        elif isinstance(value, list):
            require(len(value) <= 128 and all(type(item) is str and len(item) <= 256 for item in value),
                'F4_MEMBERSHIP_BOUNDED_ORIGINAL_QUALITY_FLAGS')
        elif isinstance(value, Decimal):
            require(value.is_finite() and len(value.as_tuple().digits) <= 38,
                'F4_MEMBERSHIP_FINITE_UNROUNDED_DECIMAL_PROFILE')
    return canonical_encoded(row)


def _thaw(raw):
    """Fresh Decimal/list values from our own typed immutable encoding."""
    return {key: Decimal(value['decimal']) if type(value) is dict else value
        for key, value in strict_json(raw).items()}


class DailyMembership:
    """One immutable prior-index scope and ONE aligned ranking day.

    series MUST be the complete old index's seven-column series projection:
    (market,instrument,kind,interval,base,quote,expiry_ms). No preset argument
    exists: eligibility is derived from ALL this metadata before any row is
    accepted. Its provenance/completeness is a mandatory external gate.
    """
    def __init__(self, ranking_day_ms, series):
        require(type(ranking_day_ms) is int and 0 <= ranking_day_ms <= 2**63 - 1 - 2 * DAY
            and ranking_day_ms % DAY == 0, 'F4_MEMBERSHIP_ONE_EXACT_ALIGNED_RANKING_DAY')
        scope = {}; identities = {}
        for count, value in enumerate(series, 1):
            require(count <= MAX_SERIES, 'F4_MEMBERSHIP_ALL_PRIOR_SERIES_CAP')
            value = _series(value); key = value[:4]
            require(key not in scope, 'F4_MEMBERSHIP_DUPLICATE_OR_CONFLICTING_OLD_SERIES')
            native, dimensions = value[:2], value[4:]
            require(native not in identities or identities[native] == dimensions,
                'F4_MEMBERSHIP_IMMUTABLE_OLD_NATIVE_DIMENSIONS')
            scope[key] = value; identities[native] = dimensions
        require(scope, 'F4_MEMBERSHIP_COMPLETE_NONEMPTY_PRIOR_INDEX_SERIES_REQUIRED')
        self._all = frozenset(scope.values())
        self._expected = tuple(sorted(value for value in self._all if _eligible(value)))
        require(self._expected, 'F4_MEMBERSHIP_NO_ELIGIBLE_USDT_SERIES_FAIL_CLOSED')
        require(len({value[1] for value in self._expected}) == len(self._expected),
            'F4_MEMBERSHIP_ONE_ELIGIBLE_NATIVE_IDENTITY')
        self._scope_bytes = len(encoded(sorted(self._all)))
        require(self._scope_bytes <= MAX_BYTES, 'F4_MEMBERSHIP_SCOPE_METADATA_BYTE_CAP')
        self._used = self._scope_bytes; self._rows = {}
        self._ranking_day_ms = ranking_day_ms

    @property
    def ranking_day_ms(self): return self._ranking_day_ms

    @property
    def effective_from_ms(self): return self._ranking_day_ms + DAY

    def eligible(self, series):
        value = _series(series)
        require(value in self._all, 'F4_MEMBERSHIP_UNKNOWN_OR_MUTATED_PRIOR_SERIES')
        return _eligible(value)

    def accept(self, row, *, series):
        """Call only AFTER actual native append/hash/source gates; no attestation.

        Older valid cells are ignored without caching; future cells are errors.
        Late ingested_at on a historical backfill is retained, not claimed as
        point-in-time publication. known_from must still be causal at close.
        """
        require(self.eligible(series), 'F4_MEMBERSHIP_ONLY_QUALIFIED_USDT_DAILY_SERIES')
        raw = _freeze(row); frozen = _thaw(raw); instrument = _bar(frozen, '1Dutc')
        require((instrument.inst_type, instrument.inst_id, 'bars', frozen['interval'],
                instrument.base, instrument.quote, instrument.expiry_ms) == series
            and frozen.get('base_currency') == series[4],
            'F4_MEMBERSHIP_EXACT_ORIGINAL_PRODUCT_AND_UNITS')
        require(frozen['time'] <= self.ranking_day_ms
            and frozen['known_from_ms'] <= self.effective_from_ms,
            'F4_MEMBERSHIP_NO_FUTURE_DAY_OR_NONCAUSAL_PREVIOUS_CLOSE')
        if frozen['time'] < self.ranking_day_ms:
            return None
        require(series not in self._rows, 'F4_MEMBERSHIP_DUPLICATE_RANKING_DAY_CELL')
        require(self._used + len(raw) <= MAX_BYTES, 'F4_MEMBERSHIP_ONE_DAY_METADATA_BYTE_CAP')
        self._rows[series] = raw; self._used += len(raw)
        return None

    def build(self):
        """Full-scope all-six private records; missing ANY cell stops ranking."""
        require(set(self._rows) == set(self._expected),
            'F4_MEMBERSHIP_MISSING_ELIGIBLE_SERIES_NO_SUBSET_RANKING')
        previous = [_thaw(self._rows[value]) for value in self._expected]
        limits = ViewLimits(max_rows=MAX_SERIES, max_bytes=MAX_BYTES, max_symbols=MAX_SERIES)
        selections = tuple(daily_universe(previous, preset=preset,
            effective_ms=self.effective_from_ms, membership_basis=BASIS,
            strict_pit=False, limits=limits) for preset in DAILY_PRESETS)
        records = tuple((selection['preset'], self.effective_from_ms,
            self.effective_from_ms + DAY, symbol, self.ranking_day_ms, 0)
            for selection in selections for symbol in selection['symbols'])
        result = dict(status='F4_PRIVATE_COMPLETE_ONE_DAY_MEMBERSHIPS_NOT_RELEASE',
            memberships=records, selections=selections, expected_series=len(self._expected),
            ranking_day_ms=self.ranking_day_ms, effective_from_ms=self.effective_from_ms,
            effective_to_ms=self.effective_from_ms + DAY, captured_metadata_bytes=self._used,
            source_membership_basis=BASIS,
            source_quality_flags=tuple((row['market'], row['symbol'], tuple(row['quality_flags']))
                for row in previous),
            immutable_prior_scope_authentication_required=True,
            actual_append_source_and_native_authentication_required=True,
            strict_pit=False, historical_universe_proof_verified=False,
            consumer_released=False, provider_gets=0)
        require(len(encoded(result)) <= MAX_BYTES, 'F4_MEMBERSHIP_OUTPUT_METADATA_BYTE_CAP')
        return result
