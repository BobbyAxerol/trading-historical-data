"""Private, pure and bounded OKX views; no I/O, transport or release authority.

Input is an already reconciled native snapshot, not arbitrary current ticker
metadata. Canonical numerics remain Decimal. The eventual reader must prune
symbols/time and own its bounded batches before using these materializations.
No helper here establishes historical listing/delisting membership or upgrades
observed coverage to a complete-history/PIT certificate.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Context, Decimal, localcontext
import re

from .venue_bars import DAY, MINUTE, FEATURES, RATIO_FIELDS, Instrument, require
from .venue_journal import encoded

CORE5 = tuple(f'{coin}-USDT-SWAP' for coin in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))
DAILY_PRESETS = (
    'core5_usdt_swap', 'all_crypto_usdt_swap', 'all_crypto_usdt_spot',
    'top25_usdt_swap_previous_close', 'top100_usdt_swap_previous_close',
    'top400_usdt_swap_previous_close',
)
MEMBERSHIP_BASES = {
    'SUPPLIED_BAR_COVERAGE_ONLY',
    'CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT',
}
OI_FIELDS = ('sum_open_interest', 'sum_open_interest_value', 'open_interest_contracts')
NATIVE_METRIC_FIELDS = (*OI_FIELDS, *RATIO_FIELDS.values())
UNAVAILABLE_TAKER = 'sum_taker_long_short_vol_ratio'


@dataclass(frozen=True)
class ViewLimits:
    """Hard materialization ceilings, reducible per request; never unlimited."""
    max_rows: int = 100_000
    max_bytes: int = 64 * 1024**2
    max_symbols: int = 1000
    max_matrix_cells: int = 250_000

    def validate(self):
        ceilings = (100_000, 64 * 1024**2, 1000, 250_000)
        for value, ceiling in zip((self.max_rows, self.max_bytes,
                                   self.max_symbols, self.max_matrix_cells), ceilings):
            require(type(value) is int and 0 < value <= ceiling, 'OKX_VIEW_LIMITS')
        return self


def _rows(rows, limits):
    limits.validate()
    used = 0
    for count, row in enumerate(rows, 1):
        require(count <= limits.max_rows and isinstance(row, dict), 'OKX_VIEW_INPUT_ROW_CAP')
        used += len(encoded(row))
        require(used <= limits.max_bytes, 'OKX_VIEW_INPUT_BYTE_CAP')
        yield row


def _decimal(value, *, positive=False):
    require(isinstance(value, Decimal) and value.is_finite(), 'OKX_VIEW_EXACT_DECIMAL_REQUIRED')
    digits, exponent = value.as_tuple().digits, value.as_tuple().exponent
    require(len(digits) <= 38 and exponent >= -24 and
            max(0, len(digits) + exponent) <= 38, 'OKX_VIEW_DECIMAL_PROFILE_CAP')
    require(value > 0 if positive else value >= 0, 'OKX_VIEW_INVALID_NUMERIC_SIGN')
    return value


def _sum(values):
    # Do not inherit a notebook's Decimal context (normally only 28 digits).
    # At most 100k Decimal128 operands/24 fractional digits fit this accumulator.
    with localcontext(Context(prec=96)):
        value = sum(values, Decimal(0))
    return _decimal(value)  # An overflowing result is rejected, never rounded.


def _identity(row):
    require(row.get('venue') == 'OKX' and isinstance(row.get('symbol'), str), 'OKX_VIEW_VENUE_ID')
    parts = row['symbol'].split('-')
    require(len(parts) in (2, 3), 'OKX_VIEW_NATIVE_ID')
    return Instrument(row['symbol'], row.get('market'), parts[0], parts[1],
                      row.get('expiry_ms')).validate()


def _source_context(row, *, duration=0):
    stamp, known, observed = (row.get(name) for name in ('time', 'known_from_ms', 'ingested_at'))
    require(all(type(value) is int and value >= 0 for value in (stamp, known, observed))
            and stamp + duration <= known <= observed, 'OKX_VIEW_SOURCE_TIME_CONTEXT')
    require(isinstance(row.get('source_sha256'), str) and
            re.fullmatch('[a-f0-9]{64}', row['source_sha256']) and
            isinstance(row.get('source'), str) and bool(row['source']), 'OKX_VIEW_SOURCE_PROVENANCE')
    require(isinstance(row.get('quality_flags'), list) and
            all(isinstance(flag, str) for flag in row['quality_flags']), 'OKX_VIEW_QUALITY_FLAGS')


def _bar(row, interval):
    instrument = _identity(row)
    duration = DAY if interval == '1Dutc' else MINUTE
    require(row.get('interval') == interval and type(row.get('time')) is int
            and row['time'] % duration == 0, 'OKX_VIEW_BAR_UTC_ALIGNMENT')
    _source_context(row, duration=duration)
    for feature in FEATURES:
        _decimal(row.get(feature), positive=feature in ('open', 'high', 'low', 'close'))
    for field in ('volume_native', 'volume_ccy'):
        _decimal(row.get(field))
    require(row['low'] <= min(row['open'], row['close']) <=
            max(row['open'], row['close']) <= row['high'], 'OKX_VIEW_INVALID_OHLC')
    require(row.get('contract_type') == ('PERPETUAL' if instrument.inst_type == 'SWAP'
            else 'DELIVERY' if instrument.inst_type == 'FUTURES' else 'SPOT'),
            'OKX_VIEW_CONTRACT_TYPE_MISMATCH')
    require(row.get('volume_unit') == instrument.base and
            row.get('quote_currency') == instrument.quote and
            row.get('quote_volume_unit') == instrument.quote and
            row.get('volume_native_unit') == (instrument.base if instrument.inst_type == 'SPOT'
                                              else 'CONTRACTS'), 'OKX_VIEW_NATIVE_VOLUME_UNITS')
    require(row['volume'] == (row['volume_native'] if instrument.inst_type == 'SPOT'
                             else row['volume_ccy']), 'OKX_VIEW_BASE_VOLUME_NOT_CONTRACTS')
    if instrument.expiry_ms is not None:
        require(row['time'] < instrument.expiry_ms, 'OKX_VIEW_POST_EXPIRY_BAR')
    require(all(row.get(field) is None for field in
                ('number_of_trades', 'taker_buy_base_volume', 'taker_buy_quote_volume')),
            'OKX_VIEW_UNQUALIFIED_BINANCE_FIELDS')
    return instrument


def _select(previous, *, preset, effective_ms, membership_basis, strict_pit, limits):
    require(preset in DAILY_PRESETS and type(effective_ms) is int and
            effective_ms >= DAY and effective_ms % DAY == 0, 'OKX_VIEW_DAILY_PRESET_CONTEXT')
    require(membership_basis in MEMBERSHIP_BASES and type(strict_pit) is bool,
            'OKX_VIEW_MEMBERSHIP_BASIS')
    # A current registry, a caller boolean or a closed-day ranking is NOT
    # independently audited historical listing AND delisting evidence.
    require(not strict_pit, 'OKX_HISTORICAL_PIT_UNIVERSE_NOT_QUALIFIED')
    market = 'SPOT' if preset == 'all_crypto_usdt_spot' else 'SWAP'
    eligible = []
    seen = set()
    for row in previous:
        require(row['time'] == effective_ms - DAY and row['known_from_ms'] <= effective_ms,
                'OKX_VIEW_PREVIOUS_CLOSED_DAY_ONLY')
        require(row['symbol'] not in seen, 'OKX_VIEW_DUPLICATE_DAILY_SYMBOL')
        seen.add(row['symbol'])
        if row['market'] == market and row['quote_currency'] == 'USDT':
            eligible.append(row)
    require(len(seen) <= limits.max_symbols, 'OKX_VIEW_SYMBOL_CAP')
    eligible.sort(key=lambda row: row['symbol'])
    if preset == 'core5_usdt_swap':
        available = {row['symbol'] for row in eligible}
        symbols = [symbol for symbol in CORE5 if symbol in available]
    elif preset.startswith('top'):
        # Stable sorting preserves native-ID tie order. Unary minus on a
        # Decimal would round under the ambient context, corrupting ties.
        eligible.sort(key=lambda row: row['quote_volume'], reverse=True)
        count = int(preset.split('_', 1)[0][3:])
        symbols = [row['symbol'] for row in eligible[:count]]
    else:
        symbols = [row['symbol'] for row in eligible]
    return dict(preset=preset, effective_from_ms=effective_ms,
        ranking_source_day_ms=effective_ms-DAY, symbols=symbols,
        rank_by='CLOSED_PREVIOUS_UTC_DAY_QUOTE_VOLUME' if preset.startswith('top') else None,
        historical_universe_proof_verified=False, source_membership_basis=membership_basis,
        missing_core_symbols=[symbol for symbol in CORE5 if symbol not in symbols]
            if preset == 'core5_usdt_swap' else [],
        quality_flags=['OBSERVED_BAR_COVERAGE_NOT_COMPLETE_MEMBERSHIP',
                       'NO_HISTORICAL_LISTING_DELISTING_PROOF',
                       'CURRENT_REGISTRY_SELECTION_CAN_HAVE_SURVIVORSHIP_BIAS']
            if membership_basis.startswith('CURRENT_REGISTRY') else
                      ['OBSERVED_BAR_COVERAGE_NOT_COMPLETE_MEMBERSHIP',
                       'NO_HISTORICAL_LISTING_DELISTING_PROOF'])


def daily_universe(rows, *, preset, effective_ms,
                   membership_basis='SUPPLIED_BAR_COVERAGE_ONLY', strict_pit=False,
                   limits=ViewLimits()):
    """Select from ONE previous closed UTC day, never a current ticker rank.

    Missing bars/members are not padded. Strict PIT intentionally fails until
    a future release supplies independently accepted historical lifecycle proof.
    """
    previous = []
    for row in _rows(rows, limits):
        _bar(row, '1Dutc')
        previous.append(row)
    result = _select(previous, preset=preset, effective_ms=effective_ms,
                     membership_basis=membership_basis, strict_pit=strict_pit, limits=limits)
    require(len(encoded(result)) <= limits.max_bytes, 'OKX_VIEW_OUTPUT_BYTE_CAP')
    return result


def daily_matrix(rows, *, feature, start_ms, end_ms, preset,
                 membership_basis='SUPPLIED_BAR_COVERAGE_ONLY', strict_pit=False,
                 limits=ViewLimits()):
    """Bounded query-time pivot, NOT another durable copy of a universe.

    Supply only [start_ms-DAY,end_ms). Per-day membership uses its preceding
    closed bar. Missing observed cells stay None (never zero/forward-filled).
    Columns are the union of selected IDs, not historical membership proof.
    """
    require(feature in FEATURES and type(start_ms) is int and type(end_ms) is int and
            DAY <= start_ms < end_ms and start_ms % DAY == end_ms % DAY == 0,
            'OKX_VIEW_MATRIX_CONTEXT')
    require((end_ms-start_ms)//DAY <= limits.max_rows, 'OKX_VIEW_MATRIX_DAY_CAP')
    days = {}
    observed = {}
    symbols = set()
    for row in _rows(rows, limits):
        _bar(row, '1Dutc')
        require(start_ms-DAY <= row['time'] < end_ms, 'OKX_VIEW_MATRIX_PRUNED_RANGE_REQUIRED')
        key = row['time'], row['symbol']
        require(key not in observed, 'OKX_VIEW_DUPLICATE_DAILY_CELL')
        observed[key] = row
        symbols.add(row['symbol'])
        require(len(symbols) <= limits.max_symbols, 'OKX_VIEW_SYMBOL_CAP')
        days.setdefault(row['time'], []).append(row)
    memberships = []
    columns = set()
    for stamp in range(start_ms, end_ms, DAY):
        selected = _select(days.get(stamp-DAY, ()), preset=preset, effective_ms=stamp,
            membership_basis=membership_basis, strict_pit=strict_pit, limits=limits)
        memberships.append(selected)
        columns.update(selected['symbols'])
        require(len(columns) <= limits.max_symbols and
                len(columns)*((end_ms-start_ms)//DAY) <= limits.max_matrix_cells,
                'OKX_VIEW_MATRIX_CELL_CAP')
    columns = sorted(columns)
    values = []
    for selected in memberships:
        member_ids = set(selected['symbols'])
        stamp = selected['effective_from_ms']
        values.append([observed[(stamp, symbol)][feature]
                       if symbol in member_ids and (stamp, symbol) in observed else None
                       for symbol in columns])
    result = dict(feature=feature, time=[item['effective_from_ms'] for item in memberships],
        columns=columns, values=values, memberships=memberships,
        historical_universe_proof_verified=False,
        quality_flags=['NULL_IS_MISSING_NOT_ZERO', 'COLUMNS_UNION_IS_NOT_DAY_MEMBERSHIP',
                       'QUERY_TIME_VIEW_NO_DUPLICATED_CANONICAL_UNIVERSE'])
    require(len(encoded(result)) <= limits.max_bytes, 'OKX_VIEW_OUTPUT_BYTE_CAP')
    return result


def metrics_compatibility(rows, *, start_ms, end_ms, required_fields=(), limits=ViewLimits()):
    """Outer join native 5m OI/three ratio routes, no fill or taker inference.

    No missing timestamp is manufactured. Native per-feature source/definition/
    known-time survives the join; snapshots/revisions must be reconciled before
    calling. Funding belongs to funding_settlements(), not a 5m forward-fill.
    """
    require(type(start_ms) is int and type(end_ms) is int and 0 <= start_ms < end_ms
            and all(field in NATIVE_METRIC_FIELDS for field in required_fields),
            'OKX_VIEW_METRICS_CONTEXT')
    grouped = {}
    group_sizes = {}
    materialized_bytes = 0
    symbols = set()
    for row in _rows(rows, limits):
        instrument = _identity(row)
        require(instrument.inst_type in {'SWAP', 'FUTURES'} and row.get('interval') == '5m'
                and type(row.get('time')) is int and row['time'] % (5*MINUTE) == 0
                and start_ms <= row['time'] < end_ms, 'OKX_VIEW_NATIVE_5M_METRICS_ONLY')
        _source_context(row)
        require(row.get('known_time_basis') ==
                'HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
                'OKX_VIEW_METRIC_KNOWN_TIME_BASIS')
        symbols.add(row['symbol'])
        require(len(symbols) <= limits.max_symbols, 'OKX_VIEW_SYMBOL_CAP')
        key = row['time'], row['symbol']
        if key not in grouped:
            grouped[key] = dict(time=key[0], symbol=key[1], venue='OKX', market=instrument.inst_type,
                expiry_ms=instrument.expiry_ms, open_interest_unit=instrument.base,
                open_interest_value_unit='USD', open_interest_contracts_unit='CONTRACTS',
                interval='5m', contract_type='PERPETUAL' if instrument.inst_type == 'SWAP' else 'DELIVERY',
                **{field: None for field in (*NATIVE_METRIC_FIELDS, UNAVAILABLE_TAKER)},
                feature_sources={}, metric_availability={field: 'NOT_OBSERVED'
                    for field in NATIVE_METRIC_FIELDS},
                quality_flags=['VENUE_SPECIFIC_METRIC_POPULATION', 'NO_FORWARD_FILL',
                    'TAKER_FAMILY_AGGREGATE_NOT_PER_INSTRUMENT_RATIO'])
        output = grouped[key]
        require(output['market'] == instrument.inst_type and output['expiry_ms'] == instrument.expiry_ms,
                'OKX_VIEW_METRIC_IDENTITY_DRIFT')
        kind = row.get('series_kind')
        if kind == 'open_interest' or kind is None and row.get('sum_open_interest') is not None:
            require(row.get('open_interest_unit') == instrument.base and
                    row.get('open_interest_value_unit') == 'USD' and
                    row.get('metric_definition') == 'OKX_OI_CCY_AND_USD_NOT_BINANCE_CONTRACT_EQUIVALENCE',
                    'OKX_VIEW_OI_NATIVE_DEFINITION')
            fields = {field: _decimal(row.get(field)) for field in OI_FIELDS}
            output.update(open_interest_unit=instrument.base, open_interest_value_unit='USD',
                          open_interest_contracts_unit='CONTRACTS')
        else:
            require(kind in RATIO_FIELDS or kind is None and row.get('metric') in RATIO_FIELDS.values(),
                    'OKX_VIEW_UNQUALIFIED_METRIC_KIND')
            if kind is None:
                kind = next(name for name, field in RATIO_FIELDS.items() if field == row['metric'])
            require(row.get('metric') == RATIO_FIELDS[kind] and row.get('metric_definition') ==
                    f'OKX_NATIVE_{kind.upper()}_NOT_BINANCE_POPULATION_EQUIVALENCE',
                    'OKX_VIEW_RATIO_NATIVE_DEFINITION')
            fields = {RATIO_FIELDS[kind]: _decimal(row.get('value'))}
        for field, value in fields.items():
            require(output[field] is None, 'OKX_VIEW_DUPLICATE_METRIC_REQUIRES_RECONCILIATION')
            output[field] = value
            output['metric_availability'][field] = 'PRESENT_NATIVE_OKX'
            output['feature_sources'][field] = {name: row[name] for name in
                ('source', 'source_sha256', 'known_from_ms', 'ingested_at',
                 'known_time_basis', 'metric_definition')}
        output['metric_availability'][UNAVAILABLE_TAKER] = 'UNAVAILABLE_IN_QUALIFIED_PER_INSTRUMENT_SOURCES'
        output['known_from_ms'] = max(source['known_from_ms'] for source in output['feature_sources'].values())
        output['quality_flags'] = sorted(set(output['quality_flags']) | set(row['quality_flags']))
        current_size = len(encoded(output))
        materialized_bytes += current_size-group_sizes.get(key, 0)
        require(materialized_bytes <= limits.max_bytes, 'OKX_VIEW_OUTPUT_BYTE_CAP')
        group_sizes[key] = current_size
    result = []
    used = 0
    for key in sorted(grouped):
        row = grouped[key]
        require(all(row[field] is not None for field in required_fields), 'OKX_VIEW_REQUIRED_METRIC_UNAVAILABLE')
        if any(row[field] is None for field in NATIVE_METRIC_FIELDS):
            row['quality_flags'].append('PARTIAL_NATIVE_METRIC_COVERAGE')
        used += len(encoded(row))
        require(used <= limits.max_bytes, 'OKX_VIEW_OUTPUT_BYTE_CAP')
        result.append(row)
    return result


def funding_settlements(rows, *, start_ms, end_ms, limits=ViewLimits()):
    """Native settlements only; no forced 8h cadence or retrospective forecast."""
    require(type(start_ms) is int and type(end_ms) is int and 0 <= start_ms < end_ms,
            'OKX_VIEW_FUNDING_CONTEXT')
    result = []
    seen = set()
    for row in _rows(rows, limits):
        instrument = _identity(row)
        _source_context(row)
        require(instrument.inst_type == 'SWAP' and row.get('interval') == 'PER_SETTLEMENT'
                and row.get('rate_role') == 'settled_funding'
                and row.get('native_rate_basis') == 'PER_SETTLEMENT'
                and row.get('source_rate_field') == 'realizedRate'
                and start_ms <= row['time'] < end_ms, 'OKX_VIEW_SETTLED_FUNDING_ONLY')
        for field in ('native_rate', 'predicted_rate_retrospective'):
            value = row.get(field)
            require(isinstance(value, Decimal) and value.is_finite(), 'OKX_VIEW_EXACT_FUNDING_RATE')
            _decimal(value.copy_abs())
        key = row['time'], row['symbol']
        require(key not in seen, 'OKX_VIEW_DUPLICATE_FUNDING_REQUIRES_RECONCILIATION')
        seen.add(key)
        result.append(dict(row))
    result.sort(key=lambda row: (row['time'], row['symbol']))
    return result


def _timeframe(value):
    require(isinstance(value, str), 'OKX_VIEW_TIMEFRAME')
    match = re.fullmatch(r'([1-9][0-9]{0,3})(m|min|h|H|d|D)', value)
    require(match is not None, 'OKX_VIEW_TIMEFRAME')
    duration = int(match[1]) * {'m': MINUTE, 'min': MINUTE,
        'h': 60*MINUTE, 'H': 60*MINUTE, 'd': DAY, 'D': DAY}[match[2]]
    require(MINUTE <= duration <= DAY and DAY % duration == 0, 'OKX_VIEW_UTC_TIMEFRAME_CAP')
    return duration


def resample_ohlcv(rows, *, timeframe, require_complete=False, limits=ViewLimits()):
    """Exact native 1m -> UTC coarser bars; no empty candles/roll stitching.

    Missing minutes are counted and flagged; partial edge buckets stay explicit
    unless require_complete=True rejects them. This is a bounded batch primitive,
    not a stateful streaming cursor (a reader must retain its boundary bucket).
    """
    duration = _timeframe(timeframe)
    require(type(require_complete) is bool, 'OKX_VIEW_COMPLETENESS_MODE')
    groups = {}
    seen = set()
    symbols = set()
    for row in _rows(rows, limits):
        _bar(row, '1m')
        key = row['symbol'], row['time']
        require(key not in seen, 'OKX_VIEW_DUPLICATE_MINUTE_REQUIRES_RECONCILIATION')
        seen.add(key)
        symbols.add(row['symbol'])
        require(len(symbols) <= limits.max_symbols, 'OKX_VIEW_SYMBOL_CAP')
        groups.setdefault((row['time']//duration*duration, row['symbol']), []).append(row)
    result = []
    used = 0
    for (stamp, symbol), source in sorted(groups.items()):
        source.sort(key=lambda row: row['time'])
        missing = duration//MINUTE - len(source)
        require(not require_complete or missing == 0, 'OKX_VIEW_INCOMPLETE_MINUTE_BUCKET')
        first = source[0]
        # Native dimensions cannot drift within a candle, including expiry.
        dimensions = ('market', 'contract_type', 'volume_unit', 'volume_native_unit',
                      'quote_currency', 'quote_volume_unit', 'expiry_ms')
        require(all(tuple(row.get(field) for field in dimensions) ==
                    tuple(first.get(field) for field in dimensions) for row in source),
                'OKX_VIEW_RESAMPLE_UNIT_OR_CONTRACT_DRIFT')
        output = {field: first.get(field) for field in dimensions}
        output.update(time=stamp, symbol=symbol, venue='OKX', interval=f'{duration//MINUTE}m',
            open=first['open'], high=max(row['high'] for row in source),
            low=min(row['low'] for row in source), close=source[-1]['close'],
            **{field: _sum(row[field] for row in source) for field in
               ('volume', 'quote_volume', 'volume_native', 'volume_ccy')},
            source='okx_native_1m_resample', source_interval='1m',
            source_hashes=sorted({row['source_sha256'] for row in source}),
            known_from_ms=max(row['known_from_ms'] for row in source),
            ingested_at=max(row['ingested_at'] for row in source), bucket_end_ms=stamp+duration,
            observed_minute_count=len(source), missing_minute_count=missing,
            complete_minute_bucket=missing == 0, number_of_trades=None,
            taker_buy_base_volume=None, taker_buy_quote_volume=None,
            quality_flags=sorted({flag for row in source for flag in row['quality_flags']} |
                {'EXACT_NATIVE_BASE_AND_QUOTE_VOLUME_SUM',
                 'COMPLETE_MINUTE_BUCKET' if missing == 0 else 'INCOMPLETE_MINUTE_BUCKET_NOT_FILLED'}))
        used += len(encoded(output))
        require(used <= limits.max_bytes, 'OKX_VIEW_OUTPUT_BYTE_CAP')
        result.append(output)
    return result
