"""Offline non-book ZIP/CSV transport; no production header is assumed.

Caller supplies an exact, source-qualified header mapping. There are no built-in
provider profiles, GETs, release writes, automatic retries or raw removal here.
Every source row is checked, including rows outside the requested UTC window.
Physical rows/revisions remain intact; canonical reconciliation is a later gate.
"""
from contextlib import closing
import csv
from dataclasses import asdict, dataclass
import datetime as dt
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat
import zipfile
import zlib

from .catalog import CATALOG_PATH, QualificationError, exact_decimal
from .history_ingest import encoded, PROVENANCE
from .history_storage import LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE, numeric_row, schema
from .nonbook_archive_plan import SCOPES
from .numeric_archive import atomic_json, sha, sync_dir

MIB = 1024**2
TRADE_FIELDS = {'instrument', 'event_ts_ms', 'trade_id', 'price', 'quantity', 'aggressor_side'}
BAR_FIELDS = {'instrument', 'event_ts_ms', 'open', 'high', 'low', 'close', 'volume', 'confirm'}


def require(value, message):
    if not value:
        raise QualificationError(message)


@dataclass(frozen=True)
class CsvProfile:
    """Exact ordered labels, never an alias-stripping/column-dropping fallback.

    Explicit ``raw:NAME`` fields are retained without economic interpretation.
    Fixture tests cannot qualify this mapping for an actual provider archive.
    """
    profile_id: str
    module: str
    header: tuple[str, ...]
    columns: tuple[str, ...]
    delimiter: str = ','

    def validate(self):
        require(self.module in {'1', '2'} and isinstance(self.header, tuple)
            and isinstance(self.columns, tuple) and 1 <= len(self.header) <= 24
            and len(self.header) == len(self.columns), 'NONBOOK_PROFILE_SHAPE')
        require(isinstance(self.profile_id, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,80}', self.profile_id)
            and self.delimiter in {',', '\t', ';'}, 'NONBOOK_EXPLICIT_PROFILE_REQUIRED')
        require(all(isinstance(x, str) and 0 < len(x) <= 128 and '\x00' not in x
                    for x in self.header + self.columns)
            and len(set(self.header)) == len(self.header)
            and len(set(self.columns)) == len(self.columns)
            and '__hmd_archive_lineage' not in self.header, 'NONBOOK_COLUMN_COLLISION')
        required = TRADE_FIELDS if self.module == '1' else BAR_FIELDS
        optional = {'mechanism'} if self.module == '1' else {'volume_ccy', 'volume_quote', 'bar'}
        require(required <= set(self.columns) and all(c in required | optional
            or re.fullmatch(r'raw:[A-Za-z0-9_-]{1,64}', c) for c in self.columns), 'NONBOOK_FIELD_MAPPING')

    @property
    def sha256(self):
        self.validate()
        return hashlib.sha256(encoded(asdict(self))).hexdigest()


def normalize_record(values, profile, item, *, observed_ms, raw_sha256, member_name,
                     member_row_ordinal, source_row_ordinal, numeric_profile=LEGACY_NUMERIC_PROFILE):
    """Preserve native derivatives contracts, including dated/option symbols.

    No ctVal, coin/notional conversion, current metadata or CLOB inference.
    Quantity mapping must still be qualified on the actual archive overlap.
    """
    require(len(values) == len(profile.columns), 'NONBOOK_CSV_ROW_WIDTH')
    row = dict(zip(profile.columns, values))
    instrument = row['instrument']
    kind, scope = item['inst_type'], item['scope']
    valid = instrument == scope if kind == 'SPOT' else instrument == scope + '-SWAP' if kind == 'SWAP' else bool(
        re.fullmatch(re.escape(scope) + r'-[0-9]{6}' +
                     (r'-[0-9]+(?:\.[0-9]+)?-[CP]' if kind == 'OPTION' else ''), instrument))
    require(valid, 'NONBOOK_INSTRUMENT_OUTSIDE_SCOPE')
    if kind in {'FUTURES', 'OPTION'}:
        try:
            dt.datetime.strptime(instrument.split('-')[2], '%y%m%d')
        except ValueError:
            raise QualificationError('NONBOOK_INVALID_DATED_ID') from None
        if kind == 'OPTION':
            exact_decimal(instrument.split('-')[3], positive=True)
    require(re.fullmatch(r'[0-9]{13}', row['event_ts_ms']), 'NONBOOK_TIMESTAMP_MUST_BE_UNIX_MS')
    stamp = int(row['event_ts_ms'])
    require(item['bucket_ms'] <= stamp < item['bucket_ms'] + 86400000,
            'NONBOOK_EVENT_OUTSIDE_UTC8_FILE_DAY')
    require(stamp <= observed_ms, 'NONBOOK_FUTURE_EVENT')
    series = 'trades' if profile.module == '1' else 'bars'
    original = dict(zip(profile.header, values))
    original['__hmd_archive_lineage'] = dict(member=member_name, member_row_ordinal=member_row_ordinal,
        source_row_ordinal=source_row_ordinal, logical_file_key=item['logical_file_key'])
    result = dict(venue='OKX', entity='OKX_GLOBAL_PUBLIC', instrument=instrument, currency=None,
        series_kind=series, event_ts_ms=stamp, observed_at_ms=observed_ms, known_from_ms=stamp,
        known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
        source_endpoint=CATALOG_PATH, source_sha256=raw_sha256,
        native_quantity_unit=instrument.split('-')[0] if kind == 'SPOT' else 'CONTRACTS',
        capacity_observed=False, raw_json=encoded(original).decode())
    def number(field, *, positive=False):
        return str(exact_decimal(row[field], positive=positive))
    if series == 'trades':
        require(re.fullmatch(r'(?:0|[1-9][0-9]{0,127})', row['trade_id'])
            and row['aggressor_side'] in {'buy', 'sell'}, 'NONBOOK_TRADE_KEY_OR_SIDE')
        result.update(trade_id=row['trade_id'], price=number('price', positive=True),
            quantity=number('quantity', positive=True), aggressor_side=row['aggressor_side'],
            mechanism='ARCHIVE_SOURCE_' + row['mechanism'] if 'mechanism' in row else
                'UNKNOWN_ARCHIVE_EXECUTION_MECHANISM')
    else:
        require(row['confirm'] == '1' and row.get('bar', '1m') == '1m'
            and stamp % 60000 == 0 and stamp+60000 <= observed_ms, 'NONBOOK_UNCONFIRMED_OR_NON1M_BAR')
        for field in ('open', 'high', 'low', 'close'):
            result[field] = number(field, positive=True)
        require(Decimal(result['low']) <= min(Decimal(result['open']), Decimal(result['close']))
            <= max(Decimal(result['open']), Decimal(result['close'])) <= Decimal(result['high']),
            'NONBOOK_INVALID_OHLC')
        for field in ('volume', 'volume_ccy', 'volume_quote'):
            if field in row:
                result[field] = number(field)
                require(Decimal(result[field]) >= 0, 'NONBOOK_NEGATIVE_VOLUME')
        result.update(bar='1m', price_role='BARS', known_from_ms=stamp+60000)
    result['event_key'] = hashlib.sha256(json.dumps([series, instrument,
        result['trade_id'] if series == 'trades' else stamp]).encode()).hexdigest()
    return numeric_row(result, numeric_profile=numeric_profile)


def market_digest(row):
    def scalar(value):
        if isinstance(value, Decimal):
            text = format(value, 'f')
            return text.rstrip('0').rstrip('.') if '.' in text else text
        return value
    return hashlib.sha256(encoded({k: scalar(v) for k, v in row.items() if k not in PROVENANCE})).hexdigest()


class BoundedSink(io.RawIOBase):
    """Refuse a Parquet write BEFORE it crosses the remaining byte budget."""
    def __init__(self, handle, limit):
        self.handle, self.limit, self.position = handle, limit, 0

    def writable(self):
        return True

    def tell(self):
        return self.position

    def write(self, data):
        require(self.position + len(data) <= self.limit, 'NONBOOK_OUTPUT_CAP')
        count = self.handle.write(data)
        self.position += count
        return count

    def flush(self):
        if not self.handle.closed:
            self.handle.flush()


def encode_zip(path, item, output, profile, *, start_ms, end_ms, observed_ms, guard,
               max_compressed=256*MIB, max_expanded=2*1024**3, max_records=10000000,
               max_line_bytes=65536, max_members=4096, max_parts=4096,
               group_rows=4096, output_cap=1024**3, fault=lambda point: None,
               numeric_profile=LEGACY_NUMERIC_PROFILE, ledger_cap_bytes=None,
               ledger_profile=None, sqlite_cache_kib=2048):
    """New PRIVATE per-file candidate. A file cursor commits ONLY at the end.

    Partial shards/ledger are preserved on error; a caller cannot retry into
    the same destination or treat a row-group progress marker as file success.
    Limits are per file; caller additionally owns aggregate packet resources.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    profile.validate()
    output_schema = schema(numeric_profile)  # explicit allowlist BEFORE creating output
    require(item['module'] == profile.module and (item['inst_type'], item['scope']) in SCOPES[profile.module],
            'NONBOOK_PACKET_SCOPE')
    require(all(type(v) is int and v > 0 for v in (start_ms, end_ms, observed_ms, max_compressed,
        max_expanded, max_records, max_line_bytes, max_members, max_parts, group_rows, output_cap))
        and start_ms < end_ms <= observed_ms and group_rows <= 4096 and max_members <= 4096
        and max_parts <= 4096 and max_line_bytes <= 65536, 'NONBOOK_BOUNDED_REQUEST')
    require(type(item['bucket_ms']) is int and item['bucket_ms'] % 86400000 == 57600000
        and re.fullmatch(r'[a-f0-9]{64}', item['logical_file_key'])
        and re.fullmatch(r'[a-f0-9]{64}', item['content_sha256']), 'NONBOOK_FILE_IDENTITY')
    source, target = Path(path), Path(output)
    guard()
    require(not source.is_symlink() and source.is_file() and source.stat().st_size <= max_compressed,
            'NONBOOK_COMPRESSED_PATH_CAP')
    identity = lambda: tuple(getattr(source.stat(), key) for key in ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns'))
    before = identity()
    require(sha(source) == item['content_sha256'], 'NONBOOK_RAW_HASH')
    require(not target.exists() and not target.is_symlink()
        and not source.resolve().is_relative_to(target.resolve()), 'NONBOOK_NEW_DESTINATION_REQUIRED')
    # Legacy/default sizing is unchanged. Recovery callers must separately
    # authorize a larger explicit cap; DB + rollback journal are reserved
    # INSIDE the same per-file output cap, never extra space or RAM.
    n01 = ledger_profile == 'OWNER_APPROVED_N01_20261113'
    require(ledger_profile is None or n01, 'NONBOOK_LEDGER_AUTHORITY_PROFILE')
    require(type(sqlite_cache_kib) is int and
        (sqlite_cache_kib == 2048 or (n01 and sqlite_cache_kib == 32768)), 'NONBOOK_SQLITE_CACHE_CAP')
    require((not n01 and (ledger_cap_bytes is None or (type(ledger_cap_bytes) is int
        and 16384 <= ledger_cap_bytes <= 512*MIB and ledger_cap_bytes % 4096 == 0)))
        or (n01 and type(ledger_cap_bytes) is int and ledger_cap_bytes == 1024*MIB
            and output_cap <= 4096*MIB), 'NONBOOK_EXPLICIT_LEDGER_CAP')
    reserve, db_limit = 4*MIB, (min(output_cap//8, 256*MIB)
        if ledger_cap_bytes is None else ledger_cap_bytes)
    require(db_limit >= 16384 and output_cap > reserve + 2*db_limit + MIB, 'NONBOOK_OUTPUT_TOO_SMALL')
    target.mkdir(parents=True)
    parts, members, group = [], [], []
    counts = dict(source_rows=0, selected_rows=0, outside_window_rows=0, expanded_bytes=0,
                  same_value_duplicate_rows=0, conflicting_revision_rows=0,
                  peak_decoded_group_bytes=0, peak_group_rows=0)
    written_bytes, group_raw_bytes = 0, 0
    database = target/'events.sqlite'
    old_field_limit = csv.field_size_limit()
    try:
        csv.field_size_limit(max_line_bytes)
        with closing(sqlite3.connect(database)) as db:
            db.executescript(f"""PRAGMA page_size=4096; PRAGMA max_page_count={db_limit//4096};
                PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA cache_size=-{sqlite_cache_kib};
                PRAGMA temp_store=FILE;
                CREATE TABLE events(event_key BLOB PRIMARY KEY,digest BLOB NOT NULL,ordinal INTEGER) WITHOUT ROWID;
                CREATE TABLE revisions(event_key BLOB,old_digest BLOB,new_digest BLOB,ordinal INTEGER);
            """)
            def flush():
                nonlocal written_bytes, group_raw_bytes
                if not group:
                    return
                guard()
                require(len(parts) < max_parts, 'NONBOOK_PART_CAP')
                table = pa.Table.from_pylist(group, schema=output_schema)
                require(table.get_total_buffer_size() <= 8*MIB, 'NONBOOK_ARROW_GROUP_CAP')
                counts['peak_decoded_group_bytes'] = max(counts['peak_decoded_group_bytes'],table.get_total_buffer_size())
                counts['peak_group_rows'] = max(counts['peak_group_rows'],len(group))
                final = target/f'part-{len(parts):06d}.parquet'
                pending = final.with_suffix('.partial')
                remaining = output_cap - reserve - 2*db_limit - written_bytes
                with pending.open('xb') as handle, BoundedSink(handle, remaining) as sink:
                    pq.write_table(table, sink, compression='zstd', compression_level=6,
                        row_group_size=group_rows, write_statistics=True)
                    sink.flush(); os.fsync(handle.fileno())
                with pq.ParquetFile(pending) as reader:
                    require(reader.read(use_threads=False).equals(table, check_metadata=True),
                            'NONBOOK_EXACT_NUMERIC_READBACK')
                os.rename(pending, final); sync_dir(target)
                written_bytes += final.stat().st_size
                parts.append(dict(path=final.name, sha256=sha(final), bytes=final.stat().st_size,
                    rows=len(group), min_ms=min(r['event_ts_ms'] for r in group),
                    max_ms=max(r['event_ts_ms'] for r in group)))
                db.commit()
                group.clear(); group_raw_bytes = 0
                fault('after_part_before_archive_eof')

            with zipfile.ZipFile(source) as archive:
                infos, names = archive.infolist(), set()
                require(1 <= len(infos) <= max_members and sum(i.file_size for i in infos) <= max_expanded,
                        'NONBOOK_DECLARED_EXPANSION_CAP')
                for info in infos:
                    guard()
                    name = PurePosixPath(info.filename)
                    require(not name.is_absolute() and '..' not in name.parts and '\\' not in info.filename
                        and not info.is_dir() and not info.flag_bits & 1 and str(name) not in names
                        and len(info.filename) <= 256 and name.suffix.lower() == '.csv'
                        and stat.S_IFMT(info.external_attr >> 16) in (0, stat.S_IFREG), 'NONBOOK_UNSAFE_MEMBER')
                    names.add(str(name))
                    with archive.open(info) as stream:
                        def lines():
                            first = True
                            while True:
                                line = stream.readline(max_line_bytes+1)
                                if not line:
                                    return
                                counts['expanded_bytes'] += len(line)
                                require(len(line) <= max_line_bytes and counts['expanded_bytes'] <= max_expanded,
                                        'NONBOOK_ACTUAL_EXPANSION_OR_LINE_CAP')
                                yield line.decode('utf-8-sig' if first else 'utf-8')
                                first = False
                        reader = csv.reader(lines(), delimiter=profile.delimiter, strict=True)
                        require(tuple(next(reader, ())) == profile.header, 'SOURCE_SCHEMA_CHANGED')
                        member_rows = 0
                        while True:
                            expanded_before = counts['expanded_bytes']
                            values = next(reader, None)
                            if values is None:
                                break  # ZipExtFile reached EOF and checked member CRC.
                            record_bytes = counts['expanded_bytes'] - expanded_before
                            require(record_bytes <= max_line_bytes, 'NONBOOK_MULTILINE_RECORD_CAP')
                            counts['source_rows'] += 1
                            member_rows += 1
                            require(counts['source_rows'] <= max_records, 'NONBOOK_SOURCE_ROW_CAP')
                            if counts['source_rows'] % 256 == 0:
                                guard()
                            row = normalize_record(values, profile, item, observed_ms=observed_ms,
                                raw_sha256=item['content_sha256'], member_name=info.filename,
                                member_row_ordinal=member_rows, source_row_ordinal=counts['source_rows'],
                                numeric_profile=numeric_profile)
                            if not start_ms <= row['event_ts_ms'] < end_ms:
                                counts['outside_window_rows'] += 1
                                continue
                            # SHA256 remains the same256bits; storing64hex chars
                            # plus a second rowid B-tree needlessly exhausted
                            # the bounded ledger on a real1m-row day.
                            key, digest = bytes.fromhex(row['event_key']), bytes.fromhex(market_digest(row))
                            old = db.execute('SELECT digest FROM events WHERE event_key=?', (key,)).fetchone()
                            if old is not None:
                                field = 'same_value_duplicate_rows' if old[0] == digest else 'conflicting_revision_rows'
                                counts[field] += 1
                                if old[0] != digest:
                                    db.execute('INSERT INTO revisions VALUES (?,?,?,?)', (key,old[0],digest,counts['source_rows']))
                            db.execute('INSERT OR REPLACE INTO events VALUES (?,?,?)', (key,digest,counts['source_rows']))
                            if group and (len(group) == group_rows or group_raw_bytes + record_bytes + 1024 > 2*MIB):
                                flush()
                            group.append(row); group_raw_bytes += record_bytes + 1024
                            counts['selected_rows'] += 1
                    members.append(dict(name=info.filename, declared_expanded_bytes=info.file_size,
                                        crc_eof_checked=True))
            require(counts['source_rows'] > 0, 'NONBOOK_EMPTY_SOURCE_NOT_COVERAGE_PROOF')
            flush(); db.commit()
            require(identity() == before and sha(source) == item['content_sha256'], 'NONBOOK_SOURCE_CHANGED')
            fault('after_eof_before_file_commit')
            guard()
            source_ref = {key:item[key] for key in ('logical_file_key', 'filename', 'module',
                'inst_type', 'scope', 'bucket_ms', 'content_sha256')}
            report = dict(status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE', source=source_ref,
                profile=asdict(profile), profile_sha256=profile.sha256, numeric_profile=numeric_profile,
                members=members, parts=parts,
                **counts, window=dict(start_ms=start_ms,end_ms=end_ms), all_source_rows_validated=True,
                raw_sha256=item['content_sha256'], raw_bytes=before[2], observed_at_ms=observed_ms,
                private_ledger_sha256=sha(database), private_ledger_bytes=database.stat().st_size,
                private_ledger_profile='SHA256_BLOB32_WITHOUT_ROWID_V2',private_ledger_cap_bytes=db_limit,
                coverage_basis='SOURCE_FILE_EOF_NOT_ENTIRE_MARKET_OR_MINUTE_PROOF',
                global_order_qualified=False, canonical_reconciliation_required=True,
                quantity_basis='PROFILE_MAPPING_REQUIRES_REAL_SOURCE_OVERLAP',
                historical_contract_factors_known=False, economic_conversion=False,
                observed_publication_latency_known=False, consumer_released=False,
                raw_deleted=0, network_requests=0, private_checkpoint_is_not_consumer_endpoint=True)
            if n01:
                report['private_ledger_authority_profile'] = ledger_profile
                report['private_sqlite_cache_kib'] = sqlite_cache_kib
            report_bytes = len(json.dumps(report, indent=2, sort_keys=True).encode())
            require(sum(p.stat().st_size for p in target.iterdir() if p.is_file()) + report_bytes < output_cap,
                    'NONBOOK_ALL_OUTPUT_CAP')
            require(report_bytes < reserve, 'NONBOOK_REPORT_CAP')
            atomic_json(target/'candidate.json', report)
    except sqlite3.Error as exc:
        code=getattr(exc,'sqlite_errorname','SQLITE_ERROR')
        if not isinstance(code,str) or not re.fullmatch(r'SQLITE_[A-Z_]{1,64}',code):code='SQLITE_ERROR'
        raise QualificationError('NONBOOK_LEDGER_'+code+'; preserve partials') from exc
    except (zipfile.BadZipFile, zlib.error, EOFError, UnicodeError, csv.Error, ValueError) as exc:
        if isinstance(exc, QualificationError):
            raise
        raise QualificationError('NONBOOK_DECODE_CRC_OR_LEDGER_FAILURE; preserve partials') from exc
    finally:
        csv.field_size_limit(old_field_limit)
    return report


def verify_completed(output, path, *, expected_report_sha256, guard, read_cap=2*1024**3):
    """Verify a trusted-ledger complete-file receipt; no GET or cursor mutation.

    Do not call this on an orphan guessed from filenames. A failed/incomplete
    destination is NOT resumable success. Preserve it for separately scoped
    recovery, while already verified completed files can be skipped safely.
    """
    output, path = Path(output), Path(path)
    receipt = output/'candidate.json'
    guard()
    require(not output.is_symlink() and not receipt.is_symlink() and receipt.stat().st_size <= 4*MIB
        and sha(receipt) == expected_report_sha256, 'NONBOOK_COMPLETE_RECEIPT_PIN')
    report = json.loads(receipt.read_bytes())
    from .nonbook_input import API_STATUS, layout, validate_ref
    layout(report)
    require(report.get('numeric_profile', LEGACY_NUMERIC_PROFILE) in
        (LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE), 'NONBOOK_NUMERIC_PROFILE')
    profile = CsvProfile(**dict(report['profile'], header=tuple(report['profile']['header']),
                               columns=tuple(report['profile']['columns'])))
    require(report['status'] != API_STATUS
        and profile.sha256 == report['profile_sha256'] and report['consumer_released'] is False
        and report['raw_deleted'] == 0 and report['members']
        and all(m['crc_eof_checked'] is True for m in report['members']), 'NONBOOK_COMPLETE_STATE')
    used = path.stat().st_size
    require(used <= read_cap and not path.is_symlink() and sha(path) == report['raw_sha256'], 'NONBOOK_ADOPT_RAW')
    ledger = output/'events.sqlite'
    used += report['private_ledger_bytes']
    require(used <= read_cap and not ledger.is_symlink() and ledger.stat().st_size == report['private_ledger_bytes']
        and sha(ledger) == report['private_ledger_sha256'], 'NONBOOK_ADOPT_LEDGER')
    rows = 0
    for part in report['parts']:
        guard()
        validate_ref(report, part)
        relative = Path(part['path'])
        candidate = output/relative
        used += part['bytes']
        require(relative.name == part['path'] and not candidate.is_symlink() and used <= read_cap
            and candidate.stat().st_size == part['bytes'] and sha(candidate) == part['sha256'], 'NONBOOK_ADOPT_PART')
        rows += part['rows']
    require(rows == report['selected_rows'], 'NONBOOK_ADOPT_ROW_COUNT')
    return report
