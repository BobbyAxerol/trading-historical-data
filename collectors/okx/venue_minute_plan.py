"""Deterministic archive-first OKX 1m planning; NO IO or execution authority.

Catalogue presence is not coverage. Accepted intervals must refer to pinned,
complete native-volume audits; candidates and the running T1 writer never
silently count as accepted intervals. This module does not import a transport.
"""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import hashlib
import json
import re

from .catalog import (CATALOG_PATH, QualificationError, bucket_ms, bucket_zone,
                      decode_catalog, validate_catalog_request)
from .venue_bars import Instrument, MINUTE, normalize_candle, require
from .venue_inventory import CORE_BASES

MIB = 1024**2
DAY = 86400000
CORE5 = tuple(base + '-USDT-SWAP' for base in CORE_BASES)
EXTRAS = ('BTC-USDT', 'ETH-USDT', 'BTC-USD-SWAP', 'ETH-USD-SWAP', 'BETH-ETH')
HEX = re.compile('[a-f0-9]{64}')
MAX_IDS, MAX_DOCUMENTS, MAX_FILES = 256, 128, 20000


def _interval(start, end):
    require(type(start) is int and type(end) is int and 0 < start < end
            and start % MINUTE == end % MINUTE == 0, 'V03_HALF_OPEN_UTC_MINUTES')
    return start, end


def _sha(value):
    require(isinstance(value, str) and HEX.fullmatch(value), 'V03_EXPLICIT_SHA256')


@dataclass(frozen=True)
class AcceptedInterval:
    """Caller-verified coverage evidence, not an observed min/max timestamp."""
    symbol: str
    inst_type: str
    start_ms: int
    end_ms: int
    receipt_sha256: str
    snapshot_sha256: str
    full_interval_audited: bool
    native_base_and_quote_verified: bool
    precision_lossless: bool

    def validate(self):
        _interval(self.start_ms, self.end_ms)
        _sha(self.receipt_sha256); _sha(self.snapshot_sha256)
        require(isinstance(self.symbol, str) and self.inst_type in {'SPOT', 'SWAP', 'FUTURES'}
                and self.full_interval_audited is True
                and self.native_base_and_quote_verified is True
                and self.precision_lossless is True, 'V03_ACCEPTED_INTERVAL_PROOF_REQUIRED')
        return self


def subtract_intervals(start_ms, end_ms, covered=()):
    """Return ordered disjoint gaps; adjacent receipts never create a gap."""
    _interval(start_ms, end_ms)
    clipped = []
    for start, end in covered:
        _interval(start, end)
        lo, hi = max(start_ms, start), min(end_ms, end)
        if lo < hi:
            clipped.append((lo, hi))
    cursor, gaps = start_ms, []
    for start, end in sorted(clipped):
        if start > cursor:
            gaps.append((cursor, start))
        cursor = max(cursor, end)
    if cursor < end_ms:
        gaps.append((cursor, end_ms))
    return gaps


def minute_scope(instruments):
    """Explicit concrete IDs only. Expired identities need supplied evidence.

    ``Instrument.listed_ms`` remains the supplied observation, not a claim of
    historical membership. Do not generate contracts by calendar extrapolation.
    """
    require(isinstance(instruments, (list, tuple)) and len(instruments) <= MAX_IDS,
            'V03_BOUNDED_ID_LIST')
    result, seen = [], set()
    for instrument in instruments:
        require(isinstance(instrument, Instrument), 'V03_EXPLICIT_INSTRUMENT')
        instrument.validate()
        require(instrument.inst_id not in seen, 'V03_DUPLICATE_INSTRUMENT')
        seen.add(instrument.inst_id)
        allowed = instrument.inst_id in CORE5 + EXTRAS or (
            instrument.inst_type == 'FUTURES' and instrument.base in {'BTC', 'ETH'}
            and instrument.quote in {'USD', 'USDT'})
        require(allowed, 'V03_NOT_BROAD_MINUTE_UNIVERSE')
        if instrument.expiry_ms is not None:
            expiry_day = dt.datetime.fromtimestamp(instrument.expiry_ms // 1000,
                                                   dt.timezone.utc).strftime('%y%m%d')
            require(instrument.inst_id.rsplit('-', 1)[1] == expiry_day,
                    'V03_NATIVE_ID_EXPIRY_DAY_MISMATCH')
        result.append(instrument)
    rank = {name: index for index, name in enumerate(CORE5 + EXTRAS)}
    return sorted(result, key=lambda item: (rank.get(item.inst_id, 100), item.inst_id))


def catalog_requests(instruments, *, start_ms, end_ms, monthly=True):
    """Exact <=10-bucket requests, source TZ not UTC event-day assumptions.

    This inventories the requested calendar, including pre-July-2023 probes;
    it does NOT assert that any requested archive exists. No signed URL guessed.
    """
    _interval(start_ms, end_ms)
    require(type(monthly) is bool, 'V03_EXPLICIT_AGGREGATION')
    scope = minute_scope(instruments)
    groups = {}
    for item in scope:
        groups.setdefault(item.inst_type, set()).add(item.inst_id if item.inst_type == 'SPOT'
                                                    else item.base + '-' + item.quote)
    zone = bucket_zone('2')
    first = dt.datetime.fromtimestamp(start_ms // 1000, zone).date()
    last = dt.datetime.fromtimestamp((end_ms - 1) // 1000, zone).date()
    if monthly:
        first, last = first.replace(day=1), last.replace(day=1)
    dates, cursor = [], first
    while cursor <= last:
        dates.append(cursor)
        require(len(dates) <= 3660, 'V03_BOUNDED_CATALOG_CALENDAR')
        cursor = (cursor.replace(year=cursor.year + (cursor.month == 12),
                   month=cursor.month % 12 + 1) if monthly else cursor + dt.timedelta(days=1))
    requests = []
    for kind, identities in sorted(groups.items()):
        ids = sorted(identities)
        for i in range(0, len(ids), 10):
            for offset in range(0, len(dates), 10):
                chunk = dates[offset:offset + 10]
                params = dict(module='2', instType=kind,
                    dateAggrType='monthly' if monthly else 'daily',
                    begin=bucket_ms(str(chunk[0]), '2'), end=bucket_ms(str(chunk[-1]), '2'))
                params['instIdList' if kind == 'SPOT' else 'instFamilyList'] = ','.join(ids[i:i+10])
                validate_catalog_request(params)
                requests.append(dict(path=CATALOG_PATH, params=params,
                    download_allowed=False, availability_not_proven=True))
    require(len(requests) <= MAX_DOCUMENTS, 'V03_CATALOG_REQUEST_CAP')
    return requests


def capture_catalog_requests(instruments, *, start_ms, end_ms):
    """Completed source months first, daily buckets for the last partial month.

    The requested last source day can be unavailable under T+2. Its catalogue
    absence remains an explicit gap; never move the requested UTC boundary.
    """
    _interval(start_ms,end_ms)
    zone=bucket_zone('2')
    last=dt.datetime.fromtimestamp((end_ms-1)//1000,zone)
    month_start=int(last.replace(day=1,hour=0,minute=0,second=0,microsecond=0).timestamp())*1000
    result=[]
    if start_ms<month_start:
        result.extend(catalog_requests(instruments,start_ms=start_ms,end_ms=month_start,monthly=True))
    result.extend(catalog_requests(instruments,start_ms=max(start_ms,month_start),end_ms=end_ms,monthly=False))
    require(len(result)<=MAX_DOCUMENTS,'V03_COMBINED_CATALOG_REQUEST_CAP')
    return result


def _catalog_files(documents):
    require(isinstance(documents, (list, tuple)) and len(documents) <= MAX_DOCUMENTS,
            'V03_BOUNDED_CATALOG_DOCUMENTS')
    seen = {}
    for document in documents:
        params = document['request']['params']
        require(params['module'] == '2', 'V03_ONLY_NATIVE_MINUTE_ARCHIVE')
        decoded = decode_catalog(document['raw'], params)
        require(decoded == document['result'], 'V03_CATALOG_REDECODE_MISMATCH')
        for row in decoded['files']:
            require(int(params['begin']) <= row['bucket_ms'] <= int(params['end']),
                    'V03_CATALOG_FILE_OUTSIDE_REQUESTED_BUCKETS')
            enriched = dict(row, aggregation=params['dateAggrType'])
            key = row['logical_file_key']
            require(key not in seen or seen[key] == enriched, 'V03_CATALOG_KEY_COLLISION')
            seen[key] = enriched
            require(len(seen) <= MAX_FILES, 'V03_FILE_INVENTORY_CAP')
    return sorted(seen.values(), key=lambda row: (
        row['aggregation'] != 'monthly', row['bucket_ms'], row['logical_file_key']))


def _file_interval(row):
    start = row['bucket_ms']
    day = dt.datetime.fromtimestamp(start // 1000, bucket_zone('2'))
    require(start % MINUTE == 0 and day.hour == day.minute == day.second == 0,
            'V03_ARCHIVE_BUCKET_BOUNDARY')
    if row['aggregation'] == 'monthly':
        require(day.day == 1, 'V03_ARCHIVE_MONTH_START')
        end = day.replace(year=day.year + (day.month == 12), month=day.month % 12 + 1)
        return start, int(end.timestamp()) * 1000
    return start, start + DAY


def plan_backfill(instruments, *, start_ms, end_ms, catalog_documents=(),
                  accepted=(), max_files=512):
    """Plan bounded missing selections; each archive downloaded at most once.

    Family archives can feed several *explicit* delivery IDs. A loaded archive
    may physically contain accepted rows; selections exclude them, so completed
    windows are never re-encoded or merged twice. Payload qualification and
    cross-file revision reconciliation still gate all emitted candidates.
    """
    _interval(start_ms, end_ms)
    require(type(max_files) is int and 1 <= max_files <= 512, 'V03_BATCH_FILE_CAP')
    scope = minute_scope(instruments)
    require(isinstance(accepted, (list, tuple)) and len(accepted) <= 20000,
            'V03_BOUNDED_ACCEPTED_RECEIPTS')
    known = {item.inst_id: item for item in scope}
    covered, reused = {}, []
    for receipt in accepted:
        require(isinstance(receipt, AcceptedInterval), 'V03_TYPED_ACCEPTED_RECEIPT')
        receipt.validate()
        require(receipt.symbol in known and known[receipt.symbol].inst_type == receipt.inst_type,
                'V03_RECEIPT_ID_PRODUCT_MISMATCH')
        covered.setdefault(receipt.symbol, []).append((receipt.start_ms, receipt.end_ms))
        reused.append(receipt.receipt_sha256)
    remaining = {}
    for item in scope:
        # Listing conflicts are qualification blockers, not silently skipped data.
        end = min(end_ms, item.expiry_ms // MINUTE * MINUTE) if item.expiry_ms else end_ms
        remaining[item.inst_id] = subtract_intervals(start_ms, end, covered.get(item.inst_id, ())) if end > start_ms else []
    tasks = []
    ranks = {name: index for index, name in enumerate(CORE5 + EXTRAS)}
    def file_priority(file):
        matching = [item for item in scope if (file['inst_type'], file['scope']) == (
            item.inst_type, item.inst_id if item.inst_type == 'SPOT' else item.base+'-'+item.quote)]
        priority = min((0 if item.inst_id in CORE5 else 1 if item.inst_type == 'SPOT'
                        else 2 if item.inst_type == 'FUTURES' else 3 for item in matching), default=4)
        rank = min((ranks.get(item.inst_id, 100) for item in matching), default=100)
        return priority, file['aggregation'] != 'monthly', file['bucket_ms'], rank, file['logical_file_key']
    for file in sorted(_catalog_files(catalog_documents), key=file_priority):
        lo, hi = _file_interval(file)
        selections = []
        for item in scope:
            family = item.inst_id if item.inst_type == 'SPOT' else item.base + '-' + item.quote
            if (file['inst_type'], file['scope']) != (item.inst_type, family):
                continue
            for start, end in remaining[item.inst_id]:
                a, b = max(start, lo), min(end, hi)
                if a < b:
                    selections.append(dict(symbol=item.inst_id, inst_type=item.inst_type,
                        start_ms=a, end_ms=b, maximum_minutes=(b-a)//MINUTE))
        if not selections:
            continue
        if len(tasks) == max_files:
            break
        tasks.append(dict(file=file, selections=selections,
            status='CATALOG_CANDIDATE_REQUIRES_PAYLOAD_SCHEMA_UNITS_AND_CRC_AUDIT',
            native_base_and_quote_required=True, current_ctval_conversion=False,
            consumer_released=False))
        for selection in selections:
            symbol = selection['symbol']
            remaining[symbol] = [gap for start, end in remaining[symbol]
                for gap in subtract_intervals(start, end,
                    [(selection['start_ms'], selection['end_ms'])])]
    unresolved = [dict(symbol=item.inst_id, inst_type=item.inst_type, start_ms=start, end_ms=end,
        status='NOT_SCHEDULED_CATALOG_ABSENT_OR_BATCH_CAPPED_NOT_SOURCE_EOF',
        rest_discovery_required=True) for item in scope for start, end in remaining[item.inst_id]]
    body = dict(status='READ_ONLY_V03_PLAN_NOT_EXECUTION_AUTHORITY', interval='1m',
        requested_start_ms=start_ms, requested_end_ms=end_ms,
        instruments=[item.inst_id for item in scope],
        missing_core5=[name for name in CORE5 if name not in known],
        tasks=tasks, file_count=len(tasks), unresolved_intervals=unresolved,
        reused_receipt_sha256=sorted(set(reused)), accepted_intervals_reencoded=0,
        current_ids_are_not_delisted_or_pit_proof=True, full_history_verified=False,
        source_coverage_verified=False, old_quotas_reused=False, runtime_writes=0,
        provider_gets=0, consumer_released=False, raw_deleted=0,
        limits=approved_execution_limits())
    body['plan_sha256'] = hashlib.sha256(json.dumps(body, sort_keys=True,
        separators=(',', ':')).encode()).hexdigest()
    return body


def archive_native_amounts(row):
    """Reject absent historical native quantities explicitly, never invent them.

    Observed July2023 archive has literal None for vol_ccy/vol_quote. That
    archive cannot satisfy the full native base/quote contract by replacing
    either value with zero, today's ctVal or close times contract volume.
    This is a typed rejection, NOT permission to skip a file or advance it.
    """
    fields = ('vol', 'vol_ccy', 'vol_quote')
    missing = [key for key in fields if row[key].strip().casefold() in {'', 'none', 'null'}]
    require(not missing, 'V03_ARCHIVE_NATIVE_VOLUME_UNAVAILABLE:'+','.join(missing))
    from .catalog import exact_decimal
    return [exact_decimal(row[key]) for key in fields]


def normalize_archive_minute(values, header, instrument, *, observed_ms,
                             source_sha256, file_start_ms, file_end_ms):
    """Reuse observed T1 exact header + native REST unit contract, NO ctVal.

    Header equality alone does not qualify a new file. Its immutable receipt
    still needs CRC/EOF, all-row audit, native REST overlap and coverage tests.
    """
    from .nonbook_t1_capture import PROFILES
    expected = PROFILES['2'].header
    require(tuple(header) == expected and isinstance(values, (list, tuple))
            and len(values) == len(expected) and all(isinstance(v, str) for v in values),
            'V03_EXACT_OBSERVED_ARCHIVE_HEADER')
    row = dict(zip(expected, values))
    require(row['instrument_name'] == instrument.inst_id, 'V03_ARCHIVE_NATIVE_ID')
    _interval(file_start_ms, file_end_ms)
    native = [row[key] for key in ('open_time', 'open', 'high', 'low', 'close',
                                  'vol', 'vol_ccy', 'vol_quote', 'confirm')]
    require(row['open_time'].isdigit() and len(row['open_time']) == 13
            and file_start_ms <= int(row['open_time']) < file_end_ms,
            'V03_ARCHIVE_TIME_OUTSIDE_FILE_BUCKET')
    require(row['confirm'] == '1', 'V03_ARCHIVE_UNCLOSED_BAR')
    archive_native_amounts(row)
    result = normalize_candle(native, instrument, interval='1m', observed_ms=observed_ms,
                              source_sha256=source_sha256)
    result.update(source='okx_archive_module2', archive_schema_profile=PROFILES['2'].profile_id)
    return result


def proposed_packet_limits():
    """Separate proposal, never a V02/R2/N grant or automatic launcher."""
    return dict(status='PROPOSED_NOT_ACTIVATED_SEPARATE_NUMERICAL_AUTHORITY_REQUIRED',
        http_attempts=160, maximum_archive_files=12, spacing_seconds=1.01,
        wall_seconds=1800, cpu_seconds=900, cpu_count=1, memory_bytes=1024**3,
        swap_bytes=0, pids=128, response_bytes=512*MIB,
        catalog_or_rest_response_bytes=2*MIB, archive_file_bytes=24*MIB,
        expanded_read_bytes=1024**3, total_read_bytes=1536*MIB,
        all_output_bytes=1024**3, retries_per_request=0,
        minimum_volume_free_bytes=305*1024**3, minimum_local_free_bytes=105*1024**3,
        minimum_free_inodes=100000, auto_resume=False, publication=False,
        orderbook_downloads=0, raw_prune=False, permanent_updater=False)


def approved_execution_limits():
    """Owner's separate V03 grant; a plan does not activate or renew it."""
    return dict(status='OWNER_APPROVED_NEW_V03_PACKET_NOT_ACTIVATED_BY_PLANNER',
        cpu_count=2,memory_bytes=2*1024**3,swap_bytes=0,pids=128,
        wall_seconds=14400,cpu_seconds=7200,prep_tests_included=True,
        http_attempts=600,spacing_seconds=1.01,response_bytes=4*1024**3,
        all_output_bytes=12*1024**3,total_read_and_expanded_bytes=16*1024**3,
        maximum_archive_files=512,old_quotas_reused=False,publication=False,
        raw_prune=False,permanent_updater=False,
        activation_requires='ACTUAL_R2_EXIT_AND_ALL_FIVE_LEASES_FREE_FROZEN_SOURCE_TESTS_FRESH_GUARDS')
