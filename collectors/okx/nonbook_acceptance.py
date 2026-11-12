"""Offline S1/T1 private acceptance/index preparation, NEVER publication.

Reuse fixed API snapshots or pinned complete ZIP conversion receipts. Audit one
bounded part at a time; dedupe/order live on disk. Caller owns clean-checkpoint,
source-overlap proof, resource guards and later publication/ACL/CAS authority.
"""
from contextlib import closing
from collections import OrderedDict
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3

from loaders.okx_liquidity import _path
from .core_history import HistoryRequest, normalize
from .history_ingest import encoded
from .history_storage import LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE, numeric_row, schema
from .history_snapshot import require, safe
from .nonbook_archive import CsvProfile, market_digest, normalize_record
from .numeric_archive import atomic_json, sha, sync_dir

CONTRACT = 'hmd-okx-nonbook-history-v1'
DATASET_ID = 'okx_nonbook_history_v1'
MIB = 1024**2
DDL = '''
PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA cache_size=-4096;
PRAGMA temp_store=FILE;
CREATE TABLE series(id INTEGER PRIMARY KEY,kind TEXT,instrument TEXT,bar TEXT,unit TEXT,
 rows INTEGER DEFAULT 0,first_ms INTEGER,last_ms INTEGER,max_gap_ms INTEGER,
 UNIQUE(kind,instrument,bar));
CREATE TABLE parts(id INTEGER PRIMARY KEY,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER);
CREATE TABLE events(id INTEGER PRIMARY KEY,series_id INTEGER,event_key TEXT,event_ms INTEGER,
 trade_len INTEGER,trade_id TEXT,part_id INTEGER,row_no INTEGER,digest TEXT,row_bytes INTEGER,
 UNIQUE(series_id,event_key));
CREATE INDEX event_order ON events(series_id,event_ms,trade_len,trade_id,event_key);
CREATE TABLE coverage(series_id INTEGER,start_ms INTEGER,end_ms INTEGER,expected INTEGER,observed INTEGER,missing INTEGER);
'''


def _exact(row, report):
    require(row['venue'] == 'OKX' and row['capacity_observed'] is False
        and row['series_kind'] in {'bars', 'mark', 'index', 'trades'}
        and re.fullmatch('[a-f0-9]{64}', row['source_sha256'] or '')
        and len((row['raw_json'] or '').encode()) <= 65536, 'NONBOOK_ROW_PROVENANCE')
    raw = json.loads(row['raw_json'])
    if report['status'] == 'PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED':
        request = HistoryRequest(**report['request'])
        expected = numeric_row(normalize(raw, request, observed_ms=row['observed_at_ms'],
                                        source_sha256=row['source_sha256']))
    else:
        profile = CsvProfile(**dict(report['profile'], header=tuple(report['profile']['header']),
                                   columns=tuple(report['profile']['columns'])))
        require(profile.sha256 == report['profile_sha256']
            and row['source_sha256'] == report['raw_sha256'], 'NONBOOK_ARCHIVE_SOURCE_PIN')
        lineage = raw['__hmd_archive_lineage']
        require(lineage['logical_file_key'] == report['source']['logical_file_key'], 'NONBOOK_ARCHIVE_LINEAGE')
        expected = normalize_record([raw[k] for k in profile.header], profile, report['source'],
            observed_ms=report['observed_at_ms'], raw_sha256=report['raw_sha256'],
            member_name=lineage['member'], member_row_ordinal=lineage['member_row_ordinal'],
            source_row_ordinal=lineage['source_row_ordinal'],
            numeric_profile=report.get('numeric_profile', LEGACY_NUMERIC_PROFILE))
    require(row == expected, 'NONBOOK_EXACT_SCHEMA_UNIT_VALUE_PROVENANCE')
    require(row['known_from_ms'] >= row['event_ts_ms'], 'NONBOOK_KNOWN_TIME')


def prepare_release(artifacts, output, *, prefix, guard, expected=(), max_parts=100000,
                    max_rows=100000000, read_cap=8*1024**3, index_cap=256*MIB,
                    sort_cap=8*1024**3, payload_cap=8*1024**3):
    """New same-volume PRIVATE shadow, hardlinks only; no live journal scan.

    artifacts is a streaming iterable of {root,report_sha256}. API roots MUST
    come from project_snapshot; T1 roots MUST be complete checkpoint-pinned
    candidates. This is numeric acceptance, not independent REST/source proof.
    Conflicts fail closed. Failed shadows remain intact for diagnosis.
    """
    import pyarrow.parquet as pq
    require(all(type(n) is int and n > 0 for n in
        (max_parts, max_rows, read_cap, index_cap, sort_cap, payload_cap))
        and index_cap >= 65536 and sort_cap >= 65536, 'NONBOOK_LIMITS')
    guard()
    target = Path(output)
    require(isinstance(prefix, str) and '\\' not in prefix and prefix == str(PurePosixPath(prefix))
        and PurePosixPath(prefix).parts and not PurePosixPath(prefix).is_absolute()
        and '..' not in PurePosixPath(prefix).parts, 'NONBOOK_PREFIX_PATH')
    _path(target.resolve(), prefix)  # validate before creating anything
    require(not target.exists() and not target.is_symlink(), 'NONBOOK_NEW_SHADOW')
    target.mkdir(parents=True)
    destination = _path(target.resolve(), prefix)
    destination.mkdir(parents=True)
    inputs = target/'_source_parts';inputs.mkdir()
    index = target/'reconciliation.sqlite'  # PRIVATE row locators, never a consumer index
    used = source_rows = duplicates = part_count = artifact_count = 0
    numeric_profile = LEGACY_NUMERIC_PROFILE
    with closing(sqlite3.connect(index)) as db:
        db.executescript(DDL)
        db.execute(f'PRAGMA max_page_count={sort_cap//4096}')
        for artifact in artifacts:
            guard();artifact_count += 1
            require(artifact_count <= 8192, 'NONBOOK_ARTIFACT_CAP')
            require(not Path(artifact['root']).is_symlink(), 'NONBOOK_ARTIFACT_PATH')
            root = Path(artifact['root']).resolve(strict=True)
            receipt = safe(root, 'candidate.json')
            require(receipt.stat().st_size <= 4*MIB and sha(receipt) == artifact['report_sha256'],
                    'NONBOOK_RECEIPT_PIN')
            used += 3*receipt.stat().st_size
            require(used <= read_cap, 'NONBOOK_READ_CAP')
            report = json.loads(receipt.read_bytes())
            source_profile = report.get('numeric_profile', LEGACY_NUMERIC_PROFILE)
            source_schema = schema(source_profile)
            if source_profile == NONBOOK_NUMERIC_PROFILE:
                numeric_profile = NONBOOK_NUMERIC_PROFILE
            archive = report['status'] == 'ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE'
            require(archive or report['status'] == 'PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED',
                    'NONBOOK_UNFINISHED_RECEIPT')
            if archive:
                require(report['all_source_rows_validated'] is True and report['members']
                    and all(m['crc_eof_checked'] is True for m in report['members']), 'NONBOOK_CRC_EOF')
            count = 0
            for ref in report['parts']:
                guard();part_count += 1
                require(part_count <= max_parts, 'NONBOOK_PART_CAP')
                path = safe(root, ref['path'])
                size = path.stat().st_size
                used += 3*size
                require(used <= read_cap, 'NONBOOK_READ_CAP')
                require(size == ref['bytes'] and 0 < size <= 16*MIB and sha(path) == ref['sha256'],
                        'NONBOOK_PART_HASH')
                signature = lambda: tuple(getattr(path.stat(), k) for k in
                    ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns'))
                before = signature()
                with pq.ParquetFile(path) as part:
                    require(part.schema_arrow.equals(source_schema, check_metadata=True)
                        and part.num_row_groups == 1 and part.metadata.num_rows == ref['rows'] <= 4096
                        and part.metadata.row_group(0).total_byte_size <= 8*MIB, 'NONBOOK_PART_SCHEMA')
                    table = part.read(use_threads=False)
                require(table.get_total_buffer_size() <= 8*MIB, 'NONBOOK_ARROW_CAP')
                require(signature() == before, 'NONBOOK_PART_CHANGED')
                relative = f'_source_parts/part-{part_count:08d}.parquet'
                require(path.stat().st_dev == target.stat().st_dev, 'NONBOOK_SAME_MOUNT_REQUIRED')
                os.link(path, target/relative)
                db.execute('INSERT INTO parts VALUES (?,?,?,?,?)',
                           (part_count, relative, ref['sha256'], size, ref['rows']))
                for ordinal, row in enumerate(table.to_pylist()):
                    source_rows += 1;count += 1
                    require(source_rows <= max_rows, 'NONBOOK_ROW_CAP')
                    _exact(row, report)
                    unit = row['native_quantity_unit'] or 'NO_QUANTITY_FIELD'
                    key = (row['series_kind'], row['instrument'], row['bar'] or '')
                    db.execute('INSERT OR IGNORE INTO series(kind,instrument,bar,unit) VALUES (?,?,?,?)', (*key, unit))
                    series, prior_unit = db.execute('SELECT id,unit FROM series WHERE kind=? AND instrument=? AND bar=?', key).fetchone()
                    require(unit == prior_unit, 'NONBOOK_UNIT_REVISION')
                    digest = market_digest(row)
                    prior = db.execute('SELECT digest FROM events WHERE series_id=? AND event_key=?',
                                       (series, row['event_key'])).fetchone()
                    if prior:
                        require(prior[0] == digest, 'NONBOOK_CONFLICTING_REVISION_REQUIRES_POLICY')
                        duplicates += 1
                        continue
                    trade = str(int(row['trade_id'] or '0'))
                    weight = len(json.dumps(row, default=str).encode())*2+1024
                    db.execute('INSERT INTO events(series_id,event_key,event_ms,trade_len,trade_id,part_id,row_no,digest,row_bytes) '
                               'VALUES (?,?,?,?,?,?,?,?,?)', (series, row['event_key'], row['event_ts_ms'],
                                len(trade), trade, part_count, ordinal, digest, weight))
                db.commit()
            require(count == report['selected_rows' if archive else 'rows'], 'NONBOOK_RECEIPT_ROW_COUNT')
            require(sha(receipt) == artifact['report_sha256'], 'NONBOOK_RECEIPT_PIN_CHANGED')
        require(artifact_count > 0 and source_rows > 0, 'NONBOOK_EMPTY_NOT_COVERAGE')
        for (series,) in db.execute('SELECT id FROM series'):
            guard()
            row = db.execute('SELECT count(*),min(event_ms),max(event_ms) FROM events WHERE series_id=?', (series,)).fetchone()
            gap = db.execute('SELECT coalesce(max(gap),0) FROM (SELECT event_ms-lag(event_ms) '
                'OVER (ORDER BY event_ms,trade_len,trade_id,event_key) gap FROM events WHERE series_id=?)', (series,)).fetchone()[0]
            db.execute('UPDATE series SET rows=?,first_ms=?,last_ms=?,max_gap_ms=? WHERE id=?', (*row, gap, series))
        missing = expected_count = 0
        for interval in expected:
            expected_count += 1
            require(expected_count <= 4096 and interval['kind'] in {'bars', 'mark', 'index'}
                and interval['bar'] == '1m' and type(interval['start_ms']) is int and type(interval['end_ms']) is int
                and 0 <= interval['start_ms'] < interval['end_ms']
                and interval['start_ms'] % 60000 == interval['end_ms'] % 60000 == 0, 'NONBOOK_EXPECTED_INTERVAL')
            series = db.execute('SELECT id FROM series WHERE kind=? AND instrument=? AND bar=?',
                (interval['kind'], interval['instrument'], interval['bar'])).fetchone()
            require(series is not None, 'NONBOOK_EXPECTED_SERIES_MISSING')
            a, b = interval['start_ms'], interval['end_ms']
            require(not db.execute('SELECT 1 FROM coverage WHERE series_id=? AND start_ms<? AND end_ms>?',
                (series[0], b, a)).fetchone(), 'NONBOOK_EXPECTED_INTERVAL_OVERLAP')
            observed, offgrid = db.execute('SELECT count(*),coalesce(sum(event_ms%60000!=0),0) FROM events '
                'WHERE series_id=? AND event_ms>=? AND event_ms<?', (series[0], a, b)).fetchone()
            total = (b-a)//60000
            require(offgrid == 0 and observed <= total, 'NONBOOK_CADENCE_DRIFT')
            missing += total-observed
            db.execute('INSERT INTO coverage VALUES (?,?,?,?,?,?)', (series[0], a, b, total, observed, total-observed))
        db.commit()
        rows = db.execute('SELECT count(*) FROM events').fetchone()[0]
        require(db.execute('PRAGMA integrity_check').fetchone() == ('ok',), 'NONBOOK_INDEX_INTEGRITY')
        public_index, output_parts, read_more, output_bytes = _compact(db, target, destination, prefix,
            guard=guard, max_parts=max_parts, read_remaining=read_cap-used, index_cap=index_cap,
            payload_cap=payload_cap, numeric_profile=numeric_profile)
        used += read_more
    with public_index.open('rb') as stream:
        os.fsync(stream.fileno())
    report = dict(status='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE', contract=CONTRACT, dataset_id=DATASET_ID,
        index=dict(path=f'{prefix}/index.sqlite', sha256=sha(public_index), bytes=public_index.stat().st_size),
        rows=rows, source_rows=source_rows, parts=output_parts, source_parts=part_count, artifacts=artifact_count,
        same_value_duplicates=duplicates, conflicting_revisions=0, gap_buckets=missing,
        expected_intervals=expected_count, expected_intervals_complete=expected_count > 0 and missing == 0,
        source_proof_verified=False, consumer_released=False, raw_deleted=0, network_requests=0,
        read_charged_bytes=used, canonical_payload_bytes=output_bytes,
        public_index_granularity='ONE_RECORD_PER_SORTED_SHARD_NOT_PER_EVENT', numeric_profile=numeric_profile,
        quality=['MODELED_KNOWN_TIME_NOT_OBSERVED_PUBLICATION',
            'NATIVE_UNITS_NO_HISTORICAL_FACTOR_CONVERSION', 'NO_IMPLIED_TRADE_MINUTE_CONTINUITY',
            'SOURCE_OVERLAP_AND_COMPLETE_INVENTORY_PROOF_REQUIRED'])
    atomic_json(destination/'candidate.json', report)
    sync_dir(destination)
    guard()
    return report


def _compact(source, root, destination, prefix, *, guard, max_parts, read_remaining,
             index_cap, payload_cap, numeric_profile):
    """Reuse fixed-snapshot projection pattern: disk sort + two-page LRU.

    Only sorted canonical shards enter the public index. Temporary reconciliation
    locators/input hardlinks remain OUTSIDE that prefix; no implicit deletion.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    public = destination/'index.sqlite'
    parts = used = written = 0
    cache = OrderedDict()
    with closing(sqlite3.connect(public)) as out:
        out.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
            PRAGMA cache_size=-4096; PRAGMA temp_store=FILE;
            CREATE TABLE series(id INTEGER PRIMARY KEY,kind TEXT,instrument TEXT,bar TEXT,unit TEXT,
              rows INTEGER,first_ms INTEGER,last_ms INTEGER,max_gap_ms INTEGER,UNIQUE(kind,instrument,bar));
            CREATE TABLE coverage(series_id INTEGER,start_ms INTEGER,end_ms INTEGER,expected INTEGER,observed INTEGER,missing INTEGER);
            CREATE TABLE parts(series_id INTEGER,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER,
              first_ms INTEGER,first_len INTEGER,first_trade TEXT,first_event TEXT,
              last_ms INTEGER,last_len INTEGER,last_trade TEXT,last_event TEXT);
            CREATE INDEX part_order ON parts(series_id,first_ms,first_len,first_trade,first_event);
        ''')
        out.execute(f'PRAGMA max_page_count={index_cap//4096}')
        for series in source.execute('SELECT * FROM series ORDER BY id'):
            guard()
            out.execute('INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?)', series)
            sid = series[0]
            group, group_bytes = [], 0

            def key(row):
                trade = str(int(row['trade_id'] or '0'))
                return row['event_ts_ms'], len(trade), trade, row['event_key']

            def flush():
                nonlocal parts, written, group_bytes
                if not group:
                    return
                guard();parts += 1
                require(parts <= max_parts, 'NONBOOK_CANONICAL_PART_CAP')
                # Reject overflow/scale loss explicitly, including legacy amounts
                # at or above 1e14 when promoting a mixed-input snapshot.
                table = pa.Table.from_pylist([numeric_row(r, numeric_profile=numeric_profile) for r in group],
                                            schema=schema(numeric_profile))
                require(table.get_total_buffer_size() <= 8*MIB, 'NONBOOK_CANONICAL_ARROW_CAP')
                path = destination/f'part-{parts:08d}.parquet'
                # A bounded sink refuses BEFORE crossing the aggregate payload cap.
                from .nonbook_archive import BoundedSink
                with path.open('xb') as handle:
                    sink = BoundedSink(handle, min(16*MIB, payload_cap-written))
                    pq.write_table(table, sink, compression='zstd', compression_level=6,
                                   row_group_size=4096, write_statistics=True)
                    sink.flush();os.fsync(handle.fileno())
                written += path.stat().st_size
                with pq.ParquetFile(path) as part:
                    require(part.read(use_threads=False).equals(table, check_metadata=True), 'NONBOOK_CANONICAL_READBACK')
                out.execute('INSERT INTO parts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (sid, f'{prefix}/{path.name}', sha(path), path.stat().st_size, len(group), *key(group[0]), *key(group[-1])))
                group.clear();group_bytes = 0

            for event_key, part_id, row_no, digest in source.execute('SELECT event_key,part_id,row_no,digest '
                    'FROM events WHERE series_id=? ORDER BY event_ms,trade_len,trade_id,event_key', (sid,)):
                if part_id not in cache:
                    guard()
                    relative, expected, length = source.execute('SELECT path,sha,bytes FROM parts WHERE id=?', (part_id,)).fetchone()
                    used += 3*length
                    require(used <= read_remaining, 'NONBOOK_COMPACTION_READ_CAP')
                    path = safe(root, relative)
                    require(sha(path) == expected and path.stat().st_size == length, 'NONBOOK_COMPACTION_SOURCE_CHANGED')
                    with pq.ParquetFile(path) as part:
                        table = part.read(use_threads=False)
                    require(table.get_total_buffer_size() <= 8*MIB, 'NONBOOK_COMPACTION_ARROW_CAP')
                    cache[part_id] = table.to_pylist()
                    if len(cache) > 2:
                        cache.popitem(last=False)
                else:
                    cache.move_to_end(part_id)
                row = cache[part_id][row_no]
                require(row['event_key'] == event_key and market_digest(row) == digest,
                        'NONBOOK_COMPACTION_FROZEN_LOCATOR')
                size = len(json.dumps(row, default=str).encode())*2+1024
                require(size <= 4*MIB, 'NONBOOK_CANONICAL_SINGLE_ROW_CAP')
                if group and (len(group) == 4096 or group_bytes+size > 4*MIB):
                    flush()
                group.append(row);group_bytes += size
            flush()
        for interval in source.execute('SELECT * FROM coverage'):
            out.execute('INSERT INTO coverage VALUES (?,?,?,?,?,?)', interval)
        out.commit()
        require(out.execute('PRAGMA integrity_check').fetchone() == ('ok',), 'NONBOOK_PUBLIC_INDEX_INTEGRITY')
    return public, parts, used, written
