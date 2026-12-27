"""Source-only, bounded V06 acceptance primitives; never a runtime launcher.

The caller must supply an immutable, ordered projection after the actual
writer stops. These helpers do not open files, discover private state, fetch
data, certify a release or replace the existing native normalizer/reader.
"""
from decimal import Decimal
import hashlib
import json
import re

from .venue_bars import MINUTE, Instrument, normalize_candle, require
from .venue_minute_plan import minute_scope

HEX = re.compile(r'[a-f0-9]{64}')
READERS = {'SWAP': 'CryptoOKX1m', 'SPOT': 'CryptoOKXSpot1m',
           'FUTURES': 'CryptoOKXDelivery1m'}
DISPOSITIONS = {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED',
    'PAGE_COMMITTED_NOT_COMPLETE', 'QUARANTINED_RETAINED_NOT_EOF',
    'SOURCE_UNAVAILABLE_FOR_EXACT_ID', 'BUDGET_STOPPED', 'NOT_STARTED'}
ECONOMIC = ('time', 'symbol', 'market', 'interval', 'open', 'high', 'low',
    'close', 'volume', 'quote_volume', 'volume_native', 'volume_ccy',
    'volume_unit', 'quote_volume_unit', 'volume_native_unit', 'expiry_ms')


def classify_settled_id_response(*, http_status, code, instrument):
    """Classify the observed OKX50047, not an HTTP-success/EOF/redirect.

    The source may suggest a different delivery ID in its free-form message.
    We deliberately never parse/follow that suggestion or merge contracts.
    This evidence helper changes no transport, checkpoint or retry grant.
    """
    require(isinstance(instrument, Instrument), 'V06_ACCEPT_EXPLICIT_INSTRUMENT')
    minute_scope([instrument])
    require(type(http_status) is int and http_status == 200 and code == '50047'
        and instrument.inst_type == 'FUTURES', 'V06_ACCEPT_EXACT_SETTLED_ERROR_REQUIRED')
    return dict(status='SOURCE_UNAVAILABLE_FOR_EXACT_ID', symbol=instrument.inst_id,
        http_status=http_status, source_code=code, source_error=True,
        nonretryable_for_same_request=True, source_eof=False, empty_response=False,
        request_succeeded=False, suggested_instrument_followed=False,
        other_instrument_checkpoints_preserved=True, runtime_retry_authorized=False,
        consumer_released=False)


def stopped_writer_gate(receipt):
    """Actual terminal evidence is required before any future payload scan.

    Explicit clean exit0 qualifies only scan readiness, not data acceptance.
    Missing accounting or a stopped-but-failed worker is never silently PASS.
    """
    require(isinstance(receipt, dict), 'V06_ACCEPT_WRITER_RECEIPT_REQUIRED')
    conditions = {
        'actual_container_identity': isinstance(receipt.get('container_id'), str)
            and HEX.fullmatch(receipt['container_id']) is not None,
        'writer_terminal': receipt.get('running') is False
            and receipt.get('status') == 'exited',
        'clean_exit': type(receipt.get('exit_code')) is int and receipt['exit_code'] == 0,
        'no_oom': receipt.get('oom_killed') is False,
        'no_restart': type(receipt.get('restart_count')) is int
            and receipt['restart_count'] == 0,
        'settled_checkpoint': receipt.get('checkpoint_settled') is True,
        'source_pin': isinstance(receipt.get('source_sha256'), str)
            and HEX.fullmatch(receipt['source_sha256']) is not None,
        'input_pin': isinstance(receipt.get('input_manifest_sha256'), str)
            and HEX.fullmatch(receipt['input_manifest_sha256']) is not None,
        'accounting_settled': receipt.get('accounting_settled') is True,
    }
    blocked = [key for key, passed in conditions.items() if not passed]
    return dict(status='READY_FOR_SEPARATELY_BUDGETED_OFFLINE_SCAN' if not blocked
        else 'BLOCKED_NO_PAYLOAD_SCAN', checks=conditions, blocked=blocked,
        payload_scan_authorized=False, data_accepted=False, consumer_released=False)


def reader_scope(instruments, *, reader):
    """Plan product-isolation fixtures, without importing an Arrow reader.

    Validate identities before comparing products: a dated suffix alone is not
    expiry proof. No alias, synthetic continuous future or cross-product fallback.
    """
    require(isinstance(instruments, (tuple, list)) and len(instruments) <= 64,
        'V06_ACCEPT_BOUNDED_INSTRUMENT_SCOPE')
    require(reader in READERS.values(), 'V06_ACCEPT_KNOWN_READER')
    result, seen = [], set()
    for instrument in instruments:
        require(isinstance(instrument, Instrument), 'V06_ACCEPT_EXPLICIT_INSTRUMENT')
        minute_scope([instrument])
        require(instrument.inst_id not in seen, 'V06_ACCEPT_DUPLICATE_IDENTITY')
        seen.add(instrument.inst_id)
        if READERS[instrument.inst_type] == reader:
            result.append(instrument.inst_id)
    return sorted(result)


def _signature(row):
    # Decimal string values are normalized by the existing native normalizer;
    # equal Decimal values must compare equal despite source trailing zeroes.
    values = tuple(row[field] for field in ECONOMIC)
    return values


def _digest_values(values):
    def exact(value):
        if isinstance(value, Decimal):
            # Avoid Decimal.normalize(), which can round under caller context.
            if value.is_zero():
                return '0'
            text = format(value, 'f')
            return text.rstrip('0').rstrip('.') if '.' in text else text
        return value
    return json.dumps([exact(value) for value in values], separators=(',', ':')).encode()


def _validate_bar(row, instrument, *, start_ms, end_ms):
    require(isinstance(row, dict), 'V06_ACCEPT_NORMALIZED_ROW')
    require(row.get('symbol') == instrument.inst_id and row.get('market') == instrument.inst_type
        and row.get('interval') == '1m' and row.get('venue') == 'OKX',
        'V06_ACCEPT_ID_PRODUCT_INTERVAL')
    stamp = row.get('time')
    require(type(stamp) is int and stamp % MINUTE == 0
        and start_ms <= stamp < end_ms, 'V06_ACCEPT_HALF_OPEN_GRID')
    fields = ('open', 'high', 'low', 'close', 'volume_native', 'volume_ccy', 'quote_volume')
    require(all(isinstance(row.get(field), Decimal) and row[field].is_finite()
        for field in (*fields, 'volume')), 'V06_ACCEPT_EXACT_DECIMALS_REQUIRED')
    # Reuse native OHLC/lifecycle/closed-bar/source/unit rules, not a new codec.
    normalized = normalize_candle([str(stamp), *[str(row[field]) for field in fields], '1'],
        instrument, interval='1m', observed_ms=row.get('ingested_at'),
        source_sha256=row.get('source_sha256'))
    require(all(row.get(field) == normalized[field] for field in ECONOMIC),
        'V06_ACCEPT_NATIVE_BASE_QUOTE_UNIT_MISMATCH')
    require(row.get('known_from_ms') == stamp + MINUTE,
        'V06_ACCEPT_CLOSED_BAR_AVAILABILITY_MODEL')
    for field in ('number_of_trades', 'taker_buy_base_volume', 'taker_buy_quote_volume'):
        require(row.get(field) is None, 'V06_ACCEPT_UNOBSERVED_BINANCE_FIELDS_MUST_BE_NULL')
    return _signature(row)


def audit_ordered_minutes(rows, instrument, *, start_ms, end_ms,
                          source_disposition, witness_limit=8):
    """Reconcile one instrument in O(1) state, across caller file/page boundaries.

    Input must be ordered by time, with repeated keys adjacent. Exact repeated
    economic bars count as overlaps; changed bars are revisions and block a
    clean candidate. No overwrite, gap fill, float conversion or source EOF
    inference occurs. Only bounded witness lists and a rolling digest remain.
    """
    require(isinstance(instrument, Instrument), 'V06_ACCEPT_EXPLICIT_INSTRUMENT')
    minute_scope([instrument])
    require(type(start_ms) is int and type(end_ms) is int and 0 < start_ms < end_ms
        and start_ms % MINUTE == end_ms % MINUTE == 0,
        'V06_ACCEPT_REQUESTED_HALF_OPEN_MINUTES')
    require(type(witness_limit) is int and 0 <= witness_limit <= 32,
        'V06_ACCEPT_BOUNDED_WITNESSES')
    require(source_disposition in DISPOSITIONS, 'V06_ACCEPT_SOURCE_DISPOSITION_REQUIRED')
    effective_end = min(end_ms, instrument.expiry_ms) if instrument.expiry_ms else end_ms
    effective_end = max(start_ms, effective_end // MINUTE * MINUTE)
    expected = (effective_end - start_ms) // MINUTE
    total = unique = duplicates = revisions = missing = 0
    previous = signature = first = last = None
    gaps, changes = [], []
    digest = hashlib.sha256()
    frontier = start_ms

    def gap(lo, hi):
        nonlocal missing
        if lo < hi:
            missing += (hi-lo)//MINUTE
            if len(gaps) < witness_limit:
                gaps.append(dict(start_ms=lo, end_ms=hi))

    for row in rows:
        current = _validate_bar(row, instrument, start_ms=start_ms, end_ms=effective_end)
        stamp = row['time']
        total += 1
        require(previous is None or stamp >= previous, 'V06_ACCEPT_ORDERED_STREAM_REQUIRED')
        if stamp == previous:
            if current == signature:
                duplicates += 1
            else:
                revisions += 1
                if len(changes) < witness_limit:
                    changes.append(dict(time=stamp, source_sha256=row['source_sha256']))
            continue
        gap(frontier, stamp)
        frontier = stamp + MINUTE
        previous, signature = stamp, current
        first = stamp if first is None else first
        last = stamp
        unique += 1
        digest.update(_digest_values(current) + b'\n')
    gap(frontier, effective_end)
    effective_complete = source_disposition == 'REQUEST_BOUNDARY_REACHED' and unique > 0 \
        and missing == 0 and revisions == 0 and unique == expected
    clipped = effective_end != end_ms
    requested_complete = effective_complete and not clipped
    status = ('EFFECTIVE_LIFECYCLE_WINDOW_CANDIDATE_PASS' if clipped else
        'WINDOW_RECONCILIATION_CANDIDATE_PASS') if effective_complete else \
        'WINDOW_INCOMPLETE_OR_REVISION_UNRESOLVED'
    return dict(status=status, symbol=instrument.inst_id,
        market=instrument.inst_type, requested_start_ms=start_ms, requested_end_ms=end_ms,
        audited_end_exclusive_ms=effective_end, expected_minutes=expected,
        rows_seen=total, unique_minutes=unique, exact_overlap_rows=duplicates,
        revision_rows=revisions, missing_minutes=missing, gap_witnesses=gaps,
        revision_witnesses=changes, first_ms=first, last_ms=last,
        economic_digest_sha256=digest.hexdigest(), source_disposition=source_disposition,
        requested_window_complete=requested_complete,
        effective_window_complete=effective_complete, lifecycle_clipped=clipped,
        native_base_quote_units_verified=unique > 0,
        historical_listing_proof_verified=False, source_history_complete=False,
        empty_means_eof=False, raw_deleted=0, runtime_writes=0,
        data_accepted=False, consumer_released=False)


def refuse_full_history_claim(reports):
    """Finite requested-window success alone cannot certify exchange history."""
    require(isinstance(reports, (tuple, list)) and len(reports) <= 20000,
        'V06_ACCEPT_BOUNDED_REPORTS')
    return dict(status='FULL_HISTORY_NOT_PROVEN', requested_windows=len(reports),
        complete_requested_windows=sum(report.get('requested_window_complete') is True
            for report in reports), source_history_complete=False,
        remaining_gates=['ACTUAL_CLEAN_WRITER_AND_PINNED_INPUTS',
            'FULL_PAYLOAD_HASH_SCHEMA_PRECISION_AUDIT', 'CROSS_FILE_RECONCILIATION',
            'SOURCE_HISTORY_AND_LIFECYCLE_QUALIFICATION',
            'INSTALLED_READER_SPOT_DELIVERY_CURSOR_RAM_BENCHMARK',
            'SEPARATE_MANIFEST_PUBLICATION_AND_REAL_USER_ACL'],
        consumer_released=False, runtime_writes=0)
