"""Lossless N2 venue projection into the already documented public profile.

No launcher, ACL, manifest write, networking or grant. The N203 caller owns
settled acceptance, immutable inputs, finite guards and the publication CAS.
"""
from collections import defaultdict
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from functools import lru_cache

from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_views import metrics_compatibility, _select, DAILY_PRESETS, ViewLimits
from loaders.okx_venue import (DAY, CONTRACT, OHLCV_ID, DAILY_ID, METRICS_ID,
    expected_schema, CryptoOKX1m, CryptoOKXSpot1m, CryptoOKXDelivery1m, OKXFuturesMetrics5m)
from tools.okx_overnight import night_n2 as n

STAMP = '20261114N2v1'


@lru_cache(maxsize=3)
def fields(kind, scale):
    return tuple(expected_schema(kind, scale).names)


def prefix(dataset):
    n.require(dataset in {OHLCV_ID, DAILY_ID, METRICS_ID}, 'N203_EXACT_VENUE_DATASET')
    family = 'metrics' if dataset == METRICS_ID else 'ohlcv'
    return f'crypto/okx/{family}/dataset={dataset}/snapshot={STAMP}'


def bar_projection(row):
    """Only map documented dimensions; never convert/fill native quantities."""
    names = fields('bars', 18 if row['interval'] == '1Dutc' else 24)
    result = {field: row.get(field) for field in names}
    result['base_currency'] = row['volume_unit']
    result['known_time_basis'] = (row.get('known_time_basis')
        or 'MODELED_CLOSED_BAR_NOT_OBSERVED_PUBLICATION')
    return result


def metrics_projection(rows):
    """Exact outer join plus an explicit, hash-addressed per-feature lineage.

    The canonical common source SHA addresses this lineage object, NOT a
    fictitious single exchange response. Original response hashes remain in
    every feature's provenance, availability and definition.
    """
    n.require(rows and len(rows) <= 40000, 'N203_METRIC_SINGLE_INSTRUMENT_BOUND')
    merged = metrics_compatibility(rows, start_ms=min(r['time'] for r in rows),
        end_ms=max(r['time'] for r in rows)+300000)
    native = {(r['time'], r['series_kind']): r for r in rows}
    n.require(len(native) == len(rows), 'N203_METRIC_NATIVE_KEYS_UNIQUE')
    output, provenance = [], []
    for row in merged:
        sources = row['feature_sources']
        lineage = dict(time=row['time'], symbol=row['symbol'], feature_sources=sources,
            metric_availability=row['metric_availability'])
        raw = encoded(lineage); digest = hashlib.sha256(raw).hexdigest()
        current = {field: row.get(field) for field in fields('metrics', 24)}
        current.update(base_currency=row['symbol'].split('-')[0],
            quote_currency=row['symbol'].split('-')[1], source='okx_native_metric_feature_join_v1',
            source_sha256=digest, known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
            ingested_at=max(value['ingested_at'] for value in sources.values()),
            metric_definition='OKX_NATIVE_FEATURE_OUTER_JOIN_NO_POPULATION_EQUIVALENCE')
        n.require(current['sum_taker_long_short_vol_ratio'] is None,
                  'N203_NO_UNQUALIFIED_TAKER_RATIO')
        provenance.append(dict(sha256=digest, lineage=lineage)); output.append(current)
    return output, provenance


def read_part(root, ref, *, guard, charge):
    import pyarrow.parquet as pq
    relative, digest, size = ref
    path = root/relative
    n.require(path.resolve() == path and path.is_file() and path.stat().st_dev == root.stat().st_dev
        and 0 < size == path.stat().st_size <= 16*n.MIB, 'N203_INPUT_PART_PHYSICAL_BOUND')
    guard(); charge(2*size)
    n.require(sha(path) == digest, 'N203_ACCEPTED_INPUT_HASH')
    with pq.ParquetFile(path) as reader:
        n.require(reader.metadata.num_rows <= 4096 and reader.num_row_groups <= 16,
                  'N203_INPUT_PART_ROWS')
        table = reader.read(use_threads=False)
    n.require(table.get_total_buffer_size() <= 32*n.MIB, 'N203_INPUT_ARROW_BOUND')
    return table.to_pylist()


def create_index(path):
    n.require(not path.exists(), 'N203_NEW_PUBLIC_SHARD_INDEX')
    db = sqlite3.connect(path)
    db.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
      PRAGMA cache_size=-4096; PRAGMA temp_store=FILE;
      CREATE TABLE series(id INTEGER PRIMARY KEY,market TEXT,instrument TEXT,kind TEXT,interval TEXT,
      rows INTEGER,first_ms INTEGER,last_ms INTEGER,base TEXT,quote TEXT,expiry_ms INTEGER,
      source_complete INTEGER,source_disposition TEXT);
      CREATE UNIQUE INDEX series_identity ON series(market,instrument,kind,interval);
      CREATE TABLE parts(series_id INTEGER,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER,first_ms INTEGER,last_ms INTEGER);
      CREATE INDEX part_range ON parts(series_id,last_ms,first_ms);
      CREATE TABLE coverage(series_id INTEGER,start_ms INTEGER,end_ms INTEGER,expected INTEGER,observed INTEGER,missing INTEGER);
      CREATE TABLE universe(preset TEXT,effective_from_ms INTEGER,effective_to_ms INTEGER,instrument TEXT,
      ranking_day_ms INTEGER,proof_verified INTEGER);
      CREATE UNIQUE INDEX membership_identity ON universe(preset,effective_from_ms,instrument);''')
    return db


def validate_row(row, kind):
    cls = OKXFuturesMetrics5m if kind == 'metrics' else {
        'SWAP': CryptoOKX1m, 'SPOT': CryptoOKXSpot1m, 'FUTURES': CryptoOKXDelivery1m}[row['market']]
    reader = object.__new__(cls)
    reader.INTERVAL = row['interval']
    series = (0, 0, 0, 0, row['base_currency'], row['quote_currency'], row['expiry_ms'])
    reader._validate_row(row, row['symbol'], series)


def write_series(root, db, dataset, number, rows, disposition, *, guard, charge):
    import pyarrow as pa
    import pyarrow.parquet as pq
    n.require(rows and len(rows) <= 100000, 'N203_BOUNDED_SINGLE_SERIES')
    rows.sort(key=lambda row: row['time'])
    stamps = [r['time'] for r in rows]
    n.require(stamps == sorted(set(stamps)), 'N203_CANONICAL_UNIQUE_TIMES')
    first = rows[0]; kind = 'metrics' if dataset == METRICS_ID else 'bars'
    schema = expected_schema(kind, 18 if dataset == DAILY_ID else 24)
    dimensions = ('market', 'symbol', 'interval', 'base_currency', 'quote_currency', 'expiry_ms')
    expected = tuple(first[k] for k in dimensions)
    for row in rows:
        n.require(tuple(row[k] for k in dimensions) == expected, 'N203_IMMUTABLE_NATIVE_DIMENSIONS')
        validate_row(row, kind)
    db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (number, first['market'], first['symbol'], kind, first['interval'], len(rows), stamps[0], stamps[-1],
         first['base_currency'], first['quote_currency'], first['expiry_ms'], 0, disposition))
    paths = []
    for ordinal, offset in enumerate(range(0, len(rows), 4096)):
        guard(); batch = rows[offset:offset+4096]
        table = pa.Table.from_pylist(batch, schema=schema)
        n.require(table.get_total_buffer_size() <= 16*n.MIB, 'N203_CANONICAL_GROUP_BOUND')
        relative = f'{prefix(dataset)}/part-{number:04d}-{ordinal:04d}.parquet'
        path = root/relative
        with path.open('xb') as handle:
            pq.write_table(table, handle, compression='zstd', compression_level=6,
                row_group_size=4096, write_statistics=True)
            handle.flush(); os.fsync(handle.fileno())
        n.require(path.stat().st_size <= 16*n.MIB, 'N203_CANONICAL_SHARD_BYTE_BOUND')
        charge(2*path.stat().st_size)
        with pq.ParquetFile(path) as reader:
            n.require(reader.read(use_threads=False).equals(table, check_metadata=True),
                      'N203_LOSSLESS_CANONICAL_READBACK')
        db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)', (number, relative, sha(path),
            path.stat().st_size, len(batch), batch[0]['time'], batch[-1]['time']))
        paths.append(str(path))
    step = DAY if dataset == DAILY_ID else 300000 if kind == 'metrics' else 60000
    expected_slots = (stamps[-1]-stamps[0])//step+1
    db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',
        (number, stamps[0], stamps[-1]+step, expected_slots, len(rows), expected_slots-len(rows)))
    db.commit()
    return dict(symbol=first['symbol'], market=first['market'], rows=len(rows), first_ms=stamps[0],
        last_ms=stamps[-1], internal_missing=expected_slots-len(rows), source_history_complete=False), paths


def membership(db, paths, out, *, guard, charge):
    """One sorted scan; day-sized ranking state, not one full scan per preset."""
    import duckdb
    count = 0
    with closing(duckdb.connect()) as query:
        query.execute("SET threads=1;SET memory_limit='256MB';SET preserve_insertion_order=false")
        query.execute('SET temp_directory=?', [str(out)])
        query.execute("SET max_temp_directory_size='512MB'")
        charge(3*sum(Path(path).stat().st_size for path in paths))
        stream = query.execute('SELECT * FROM read_parquet(?) ORDER BY time,symbol', [paths]).fetch_record_batch(4096)
        previous, day = [], None
        def emit():
            nonlocal count
            if not previous: return
            for preset in DAILY_PRESETS:
                guard()
                selection = _select(previous, preset=preset, effective_ms=day+DAY,
                    membership_basis='CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT',
                    strict_pit=False, limits=ViewLimits())
                records = [(preset, day+DAY, day+2*DAY, symbol, day, 0) for symbol in selection['symbols']]
                db.executemany('INSERT INTO universe VALUES(?,?,?,?,?,?)', records); count += len(records)
            db.commit()
        for batch in stream:
            guard()
            for row in batch.to_pylist():
                if row['time'] != day:
                    emit(); previous, day = [], row['time']
                previous.append(row)
                n.require(len(previous) <= 1000, 'N203_ONE_DAY_UNIVERSE_MEMORY_BOUND')
        emit()
    return count


def build(root, source_r2, source_minute, *, guard, charge):
    """Produce THREE private canonical shadows; acceptance is caller-pinned."""
    root, source_r2, source_minute = map(Path, (root, source_r2, source_minute))
    n.require(not root.exists() and root.parent.is_dir(), 'N203_NEW_PRIVATE_SHADOW_ONLY')
    root.mkdir(mode=0o750); reports = {}
    for dataset in (DAILY_ID, METRICS_ID, OHLCV_ID):
        (root/prefix(dataset)).mkdir(parents=True, mode=0o750)
    with closing(sqlite3.connect((source_r2/'private-index.sqlite').as_uri()+'?mode=ro&immutable=1', uri=True)) as index:
        index.row_factory = sqlite3.Row
        for dataset in (DAILY_ID, METRICS_ID):
            folder = root/prefix(dataset); summaries, paths = [], []; number = 0; provenance_count = 0
            with closing(create_index(folder/'index.sqlite')) as public, (folder/'provenance.jsonl').open('xb') as lineage:
                kinds = ('daily',) if dataset == DAILY_ID else ('open_interest', 'account_long_short',
                    'top_account_long_short', 'top_position_long_short')
                grouped = defaultdict(list)
                for series in index.execute('SELECT * FROM series WHERE rows>0 ORDER BY id'):
                    if series['kind'] in kinds: grouped[series['instrument']].append(dict(series))
                for symbol, selected in sorted(grouped.items()):
                    guard(); native = []
                    for series in selected:
                        for ref in index.execute('SELECT path,sha,bytes FROM parts WHERE series_id=? ORDER BY first_ms', (series['id'],)):
                            native.extend(read_part(source_r2, ref, guard=guard, charge=charge))
                    if dataset == DAILY_ID:
                        rows = [bar_projection(row) for row in native]
                    else:
                        rows, provenance = metrics_projection(native)
                        for record in provenance:
                            lineage.write(encoded(record)+b'\n'); provenance_count += 1
                    number += 1
                    summary, added = write_series(root, public, dataset, number, rows,
                        'ACCEPTED_OBSERVED_SUBSET_NOT_FULL_HISTORY', guard=guard, charge=charge)
                    summaries.append(summary); paths.extend(added)
                lineage.flush(); os.fsync(lineage.fileno())
                memberships = membership(public, paths, root.parent/'_scratch', guard=guard, charge=charge) if dataset == DAILY_ID else 0
                n.require(public.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'N203_PUBLIC_INDEX_INTEGRITY')
            reports[dataset] = dict(series=summaries, rows=sum(s['rows'] for s in summaries),
                memberships=memberships, provenance_rows=provenance_count)
    path = source_minute/'journal/journal.sqlite'
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)) as index, \
         closing(create_index(root/prefix(OHLCV_ID)/'index.sqlite')) as public:
        index.row_factory = sqlite3.Row; summaries = []
        for number, window in enumerate(index.execute('SELECT * FROM windows ORDER BY series'), 1):
            rows = []
            for ref in index.execute('SELECT part_path,part_sha FROM pages WHERE binding=? AND part_path IS NOT NULL ORDER BY min_ms', (window['binding'],)):
                p = source_minute/'journal'/ref[0]
                rows.extend(bar_projection(row) for row in read_part(source_minute/'journal',
                    (ref[0], ref[1], p.stat().st_size), guard=guard, charge=charge))
            summary, _ = write_series(root, public, OHLCV_ID, number, rows,
                'COMPLETE_CAPTURED_20261005_20261112_NOT_FULL_HISTORY', guard=guard, charge=charge)
            summaries.append(summary)
        reports[OHLCV_ID] = dict(series=summaries, rows=sum(s['rows'] for s in summaries))
    n.require(reports[DAILY_ID]['rows'] == 500452 and reports[OHLCV_ID]['rows'] == 273600,
              'N203_EXACT_ACCEPTED_SUBSET_COUNTS')
    sync_dir(root); guard()
    return reports
