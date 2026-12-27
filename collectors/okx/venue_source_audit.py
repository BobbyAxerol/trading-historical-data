"""Read-only venue qualification; a validated quarantine is NOT accepted data.

Keep frozen R2/V03/N workers unchanged. These helpers neither recover pending
pages nor relax lifecycle gates. All comparisons use source decimals, never
current contract factors, floats or tolerance-based price/volume joins.
"""
import hashlib
import json

from .catalog import QualificationError, epoch_ms, exact_decimal
from .client import decode_envelope
from .venue_bars import DAY, MINUTE, normalize_candle, require
from .venue_journal import Request, encoded


def decimal_fits(value, scale):
    """Exact Decimal128 representability without rounding/context arithmetic."""
    number = exact_decimal(value)
    if number.is_zero():
        return True
    digits = list(number.as_tuple().digits)
    exponent = number.as_tuple().exponent
    while digits[-1] == 0:
        digits.pop()
        exponent += 1
    return exponent >= -scale and len(digits) + exponent + scale <= 38


def audit_quarantine(evidence, raw, state, pending):
    """Revalidate one ALL-row pending page against its unchanged journal state.

    Does not construct normalized rows for pre-listing observations. Spot
    conflicts and concrete-delivery conflicts stay separate unresolved classes.
    """
    require(isinstance(raw, bytes) and len(raw) <= 4 * 1024**2, 'VENUE_AUDIT_RAW_CAP')
    binding = evidence['binding']
    request = Request(**evidence['request'])
    request.params()
    canonical = encoded(request.__dict__).decode()
    require(hashlib.sha256(canonical.encode()).hexdigest() == binding
            and state['binding'] == binding and state['request'] == canonical
            and state['series'] == evidence['series'] == encoded(
                ['daily', request.instrument['inst_id']]).decode()
            and request.kind == 'daily', 'VENUE_AUDIT_REQUEST_BINDING')
    pin = hashlib.sha256(raw).hexdigest()
    require(evidence['status'] == 'QUARANTINED_WHOLE_SERIES_SOURCE_LISTING_CONFLICT'
            and evidence['consumer_released'] is False and evidence['cursor_advanced'] is False
            and evidence['cursor_unchanged'] == state['cursor']
            and evidence['committed_pages_unchanged'] == evidence['pending_ordinal'] == state['pages']
            and pending == (binding, state['pages'], pin)
            and evidence['raw_sha256'] == pin
            and evidence['raw_path'] == f"{binding}/page-{state['pages']:06d}.json",
            'VENUE_AUDIT_UNCHANGED_PENDING_AUTHORITY')
    document = json.loads(raw)
    require(document['binding'] == binding and document['cursor'] == state['cursor'],
            'VENUE_AUDIT_PENDING_CURSOR')
    response = document['response'].encode()
    source = hashlib.sha256(response).hexdigest()
    require(source == evidence['source_response_sha256'], 'VENUE_AUDIT_RESPONSE_HASH')
    rows = decode_envelope(response)
    require(0 < len(rows) <= 300, 'VENUE_AUDIT_PAGE_ROWS')
    profile = evidence.get('validation_profile', 'daily-v1-amount24')
    require(profile in {'daily-v1-amount24', 'daily-v2-amount18'}, 'VENUE_AUDIT_PROFILE')
    stamps, conflicts = [], []
    for original in rows:
        try:
            request.normalize(original, observed_ms=document['observed_at_ms'], source_sha256=source)
        except QualificationError as exc:
            if str(exc) != 'OKX_PRE_LISTING_ROW':
                raise
            stamp = epoch_ms(original[0])
            require(stamp + DAY <= request.instrument['listed_ms'], 'VENUE_AUDIT_LISTING_WITNESS')
            expiry = request.instrument['expiry_ms']
            require(expiry is None or stamp < expiry, 'OKX_POST_EXPIRY_ROW')
            conflicts.append(stamp)
        require(original[-1] == '1', 'VENUE_AUDIT_CLOSED_ONLY')
        require(all(decimal_fits(value, 18 if index < 4 or profile == 'daily-v2-amount18' else 24)
                    for index, value in enumerate(original[1:8])), 'VENUE_AUDIT_DECIMAL_OVERFLOW')
        stamps.append(epoch_ms(original[0]))
    upper = int(state['cursor']) if state['cursor'] is not None else request.end_ms
    require(len(set(stamps)) == len(stamps) and min(stamps) < upper and max(stamps) <= upper,
            'VENUE_AUDIT_STRICT_OLDER_UNIQUE_PAGE')
    require(conflicts and len(rows) == evidence['source_rows']
            and len(conflicts) == evidence['conflicting_rows']
            and min(conflicts) == evidence['first_conflict_ms']
            and max(conflicts) == evidence['last_conflict_ms']
            and evidence['listed_ms'] == request.instrument['listed_ms'], 'VENUE_AUDIT_CONFLICT_COUNTS')
    return dict(binding=binding, symbol=request.instrument['inst_id'],
        market=request.instrument['inst_type'], profile=profile, raw_sha256=pin,
        source_response_sha256=source, rows=len(rows), conflicting_rows=len(conflicts),
        first_conflict_ms=min(conflicts), last_conflict_ms=max(conflicts),
        listed_ms=request.instrument['listed_ms'], committed_pages=state['pages'],
        cursor=state['cursor'], pending_ordinal=state['pages'],
        classification='SPOT_HISTORY_VS_CURRENT_LISTING_UNRESOLVED' if
            request.instrument['inst_type'] == 'SPOT' else 'DELIVERY_HISTORY_VS_LIFECYCLE_UNRESOLVED',
        evidence_integrity_pass=True, accepted=False, cursor_advanced=False)


def compare_native_minute(archive, native, instrument, *, observed_ms, source_sha256):
    """Qualify a REST replacement, never silently splice its volumes into CSV.

    Archive export can contain binary-float price artefacts. Record EXACT
    differences instead of accepting them under a tolerance. A later release
    may explicitly choose a fully sourced REST bar, not a hybrid candle.
    """
    row = normalize_candle(native, instrument, interval='1m', observed_ms=observed_ms,
                           source_sha256=source_sha256)
    require(row is not None, 'VENUE_NATIVE_CLOSED_BAR_REQUIRED')
    require(archive['instrument_name'] == instrument.inst_id
            and epoch_ms(archive['open_time']) == row['time']
            and archive['confirm'] == '1', 'VENUE_NATIVE_ARCHIVE_ID_TIME')
    differences, missing = {}, []
    pairs = [('open', 1), ('high', 2), ('low', 3), ('close', 4),
             ('vol', 5), ('vol_ccy', 6), ('vol_quote', 7)]
    for field, index in pairs:
        value = archive[field]
        if isinstance(value, str) and value.strip().casefold() in {'', 'none', 'null'}:
            require(index in {6, 7}, 'VENUE_NATIVE_ARCHIVE_REQUIRED_FIELD_MISSING')
            missing.append(field)
        elif exact_decimal(value) != exact_decimal(native[index]):
            differences[field] = dict(archive=value, native=native[index])
    require(all(decimal_fits(v, 18 if i < 4 else 24) for i, v in enumerate(native[1:8])),
            'VENUE_NATIVE_DECIMAL_OVERFLOW')
    return dict(status='NATIVE_SAMPLE_VALID_ARCHIVE_REPLACEMENT_NOT_AUTOMATIC',
        symbol=instrument.inst_id, time=row['time'], native_source_sha256=source_sha256,
        missing_archive_fields=missing, exact_field_differences=differences,
        exact_archive_match=not differences and not missing,
        native_base_volume=str(row['volume']), native_quote_volume=str(row['quote_volume']),
        hybrid_join_allowed=False, sample_only=True, consumer_released=False)


def rest_replacement_plan(symbol, *, start_ms, end_ms, request_cap):
    """Cost a half-open minute interval; inventory is neither a fetch nor EOF."""
    require(isinstance(symbol, str) and type(start_ms) is int and type(end_ms) is int
            and 0 < start_ms < end_ms and start_ms % MINUTE == end_ms % MINUTE == 0
            and type(request_cap) is int and request_cap >= 0, 'VENUE_REPLACEMENT_PLAN_INPUT')
    bars = (end_ms - start_ms) // MINUTE
    # Optimistic only: sparse/overlapping/short pages can cost MORE than this.
    lower_bound = (bars + 299) // 300
    return dict(symbol=symbol, start_ms=start_ms, end_ms=end_ms, expected_minute_slots=bars,
        optimistic_minimum_requests=lower_bound, request_cap=request_cap,
        fits_optimistic_request_count=lower_bound <= request_cap,
        full_interval_proved=False, fetch_authorized=False,
        source_policy='WHOLE_NATIVE_REST_BARS_NO_CLOSE_TIMES_VOLUME_NO_CURRENT_CTVAL')
