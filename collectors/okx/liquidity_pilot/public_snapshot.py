"""Offline packet L snapshot builder. No publication, network or Store writes.

Build a new PUBLIC locator, never copy the private SQLite database. The source
transaction fixes both capture and materialization watermarks while live capture
continues. Same-volume links preserve exact qualified Parquet bytes and origin.
"""
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3

from loaders.okx_liquidity import DATASETS, CONTRACT, NUMBERS, TEXT, INTS, expected_schema, _path, _require, _digest, _sha
from .liquidity import atomic, encoded, sync_dir

QUALITY = dict(rfq='PUBLIC_EXECUTIONS_NOT_QUOTES_MODELED_15M_PUBLICATION',
    rfq_history='SEE_FROZEN_SOURCE_DISPOSITION_NOT_CERTIFIED_COMPLETE',
    nitro_book='OBSERVED_NATIVE_L5_WITH_EXPLICIT_CONNECTION_GAPS_NOT_HISTORICAL_L100',
    candles='CONFIRMED_NATIVE_BARS_NOT_BOOK_RECONSTRUCTION',
    metadata='OBSERVATION_VINTAGE_NOT_DATED_HISTORICAL_RULES',
    revisions='RETAIN_ALL_SOURCE_REVISIONS_NO_SILENT_LAST_WRITE_WINS',
    economic_conversion=False, continuity_certified=False,
    excluded_datasets=['nitro_sample_book_l5'])

SCHEMA = '''
PRAGMA journal_mode=DELETE;
PRAGMA synchronous=FULL;
PRAGMA cache_size=-8192;
CREATE TABLE parts(id INTEGER PRIMARY KEY,path TEXT UNIQUE,sha TEXT,bytes INTEGER,rows INTEGER);
CREATE TABLE series(id INTEGER PRIMARY KEY,dataset TEXT,instrument TEXT,bar TEXT,rows INTEGER,
    first_ms INTEGER,last_ms INTEGER,UNIQUE(dataset,instrument,bar));
CREATE TABLE events(row_id INTEGER PRIMARY KEY,series_id INTEGER,event_ms INTEGER,part_id INTEGER,
    payload_bytes INTEGER,revision BLOB);
CREATE INDEX event_range ON events(series_id,event_ms,row_id);
CREATE INDEX event_part ON events(part_id,row_id);
'''


def _privacy(payload):
    """Only normalized public-source rows; reject accidental host/credential data."""
    forbidden = {'apikey', 'api_key', 'apisecret', 'api_secret', 'passphrase', 'authorization', 'secret', 'password'}
    stack = [payload]; visited = 0
    while stack:
        visited += 1
        _require(visited <= 100000, 'public payload privacy complexity bound')
        value = stack.pop()
        if isinstance(value, dict):
            _require(not forbidden.intersection(k.lower() for k in value), 'private credential field in public row')
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
        elif isinstance(value, str):
            _require('/srv/primus/' not in value and '/home/' not in value and '/mnt/primus_' not in value,
                     'private host path in public row')
            if value.lstrip().startswith(('{', '[')):
                _require(len(value) <= 4*1024**2, 'nested public JSON bound')
                try: nested = json.loads(value)
                except (ValueError, RecursionError):
                    raise ValueError('invalid nested public JSON') from None
                stack.append(nested)


def _verify_value(value, dataset, expected):
    payload = json.loads(value['payload_json'])
    _privacy(payload)
    semantic = {k:v for k,v in payload.items() if k not in
                {'received_ts_ms', 'ingested_ts_ms', 'source_sha256', 'source_row'}}
    _require(expected == (value['row_id'], value['event_ts_ms'], value['instrument'], value['bar'] or '',
                          bytes.fromhex(_digest(semantic))), 'index/full-source revision mismatch')
    _require(payload.get('dataset') == dataset and payload.get('venue') == 'OKX' and
             payload.get('time_unit') == 'ms' and payload.get('timezone') == 'UTC', 'source identity/unit drift')
    for name in TEXT+INTS:
        _require(value[name] == payload.get(name), 'exact typed field mismatch: '+name)
    for name in NUMBERS:
        number = Decimal(payload[name]) if payload.get(name) is not None else None
        _require(value[name] == number and (number is None or number.is_finite()), 'exact decimal mismatch')
    for side in ('bids', 'asks'):
        native = payload.get(side)
        levels = [dict(price=Decimal(x[0]), quantity=Decimal(x[1]),
                       norders=int(x[2]) if x[2] is not None else None) for x in native] if native is not None else None
        _require(value[side] == levels, 'exact native depth mismatch')
        if levels is not None:
            _require(len(levels) <= 5 and all(x['price'].is_finite() and x['quantity'].is_finite()
                         and x['quantity'] >= 0 for x in levels), 'invalid L5 levels')


def write_public_descriptor(destination, report):
    """Bounded small descriptor; stream the full instrument catalogue separately.

    The SQLite series index remains authoritative for bounded coverage queries.
    This projection changes metadata only, never financial rows or locators.
    """
    destination=Path(destination)
    catalogue=destination/'coverage.jsonl';temporary=destination/'coverage.jsonl.partial'
    total=0;summary={}
    with temporary.open('wb') as stream:
        for series in report['coverage']:
            line=encoded(series)+b'\n';total+=len(line)
            _require(total<=16*1024**2,'public catalogue16MiB cap')
            stream.write(line)
            item=summary.setdefault(series['dataset'],dict(rows=0,series=0,first_ms=series['first_ms'],last_ms=series['last_ms']))
            item['rows']+=series['rows'];item['series']+=1
            item['first_ms']=min(item['first_ms'],series['first_ms']);item['last_ms']=max(item['last_ms'],series['last_ms'])
        stream.flush();os.fsync(stream.fileno())
    os.replace(temporary,catalogue);sync_dir(destination)
    public={k:v for k,v in report.items() if k!='coverage'}
    prefix=report['index']['path'].rsplit('/',1)[0]
    public['coverage_catalogue_reference']=dict(path=prefix+'/coverage.jsonl',bytes=total,
        sha256=_sha(catalogue,maximum=16*1024**2),format='jsonl-one-series-per-line')
    public['coverage_summary']=summary
    body=encoded(public);_require(len(body)<=1024**2,'public release descriptor1MiB cap')
    atomic(destination/'release.json',body)
    return public


def build_snapshot(pilot_root, shadow_root, *, prefix, snapshot_id, guard,
                   index_cap=240*1024**2, payload_cap=4*1024**3):
    """New shadow only, exact all-row/part audit; caller owns finite guards/locks.

    Never publishes/changes ACL/manifests. Partial output remains for diagnosis.
    The SQLite index stores typed bar/series locators, not raw/private payloads.
    """
    import pyarrow.parquet as pq
    pilot, shadow = Path(pilot_root).resolve(strict=True), Path(shadow_root)
    _require(not shadow.exists() and not shadow.is_symlink(), 'new shadow required')
    shadow.mkdir(parents=True)
    _require(shadow.stat().st_dev == pilot.stat().st_dev, 'same-volume snapshot required')
    destination = _path(shadow.resolve(), prefix)
    destination.mkdir(parents=True)
    index = destination/'locator.sqlite'
    source = pilot/'ledger.sqlite'
    with closing(sqlite3.connect(source.as_uri()+'?mode=ro', uri=True, timeout=2)) as db, \
         closing(sqlite3.connect(index)) as out:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-8192');db.execute('BEGIN')
        out.executescript(SCHEMA)
        watermarks = [db.execute('SELECT coalesce(max(id),0) FROM records').fetchone()[0],
                      db.execute('SELECT coalesce(max(rowid),0) FROM parts').fetchone()[0]]
        packet_identity = json.loads(db.execute("SELECT v FROM meta WHERE k='packet_identity'").fetchone()[0])
        disposition = {}
        allowed = {'status', 'pages', 'oldest_source_ms', 'newest_source_ms', 'cursor',
                   'observed_missing_buckets', 'coverage_quality', 'source_overlap_pages', 'empty_response_sha256'}
        for key, value in db.execute("SELECT k,v FROM meta WHERE k='rfq_history' OR k LIKE 'candles_history:%'"):
            state = json.loads(value)
            if isinstance(state, dict):
                disposition[key] = {k:v for k,v in state.items() if k in allowed and isinstance(v,(str,int,bool,type(None)))}
        _privacy(disposition)
        parts = db.execute('SELECT rowid,path,sha,bytes,rows,receipt FROM parts WHERE rowid<=? ORDER BY rowid',
                           (watermarks[1],)).fetchall()
        source_parts, bytes_total = {}, 0
        for ident, relative, digest, length, rows, receipt in parts:
            guard()
            dataset = Path(relative).parts[1].removeprefix('dataset=')
            if dataset not in DATASETS: continue
            _require(0 < length <= 32*1024**2 and 0 < rows <= 4096, 'qualified part bounds')
            receipt = json.loads(receipt)
            _require(receipt.get('path') == relative and receipt.get('sha256') == digest and
                     receipt.get('bytes') == length and receipt.get('rows') == rows and
                     receipt.get('exact_readback') is True, 'qualified receipt binding')
            original = _path(pilot, relative)
            _require(original.stat().st_size == length, 'part stat drift')
            public = prefix+'/parts/'+relative.removeprefix('parquet/')
            target = _path(shadow.resolve(), public);target.parent.mkdir(parents=True, exist_ok=True)
            os.link(original, target)
            bytes_total += length
            _require(bytes_total <= payload_cap, 'snapshot payload audit cap')
            out.execute('INSERT INTO parts VALUES(?,?,?,?,?)', (ident, public, digest, length, rows))
            source_parts[relative] = (ident, public, dataset, digest, length, rows)
        _require(bool(source_parts), 'no qualified materialized data')
        series = {};rows_total = 0
        selected = db.execute('''SELECT id,dataset,instrument,event_ms,part,length(payload),
            coalesce(json_extract(payload,'$.bar'),''),revision FROM records
            WHERE id<=? AND part IS NOT NULL ORDER BY id''', (watermarks[0],))
        for row_id, dataset, instrument, event, part, payload_bytes, bar, revision in selected:
            if dataset not in DATASETS: continue
            _require(part in source_parts and 0 < payload_bytes <= 4*1024**2, 'unbound source row/part')
            key = (dataset, instrument, bar)
            if key not in series:
                ident = len(series)+1
                out.execute('INSERT INTO series VALUES(?,?,?,?,0,NULL,NULL)', (ident, *key))
                series[key] = ident
            out.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',
                        (row_id, series[key], event, source_parts[part][0], payload_bytes, bytes.fromhex(revision)))
            rows_total += 1
            if rows_total % 4096 == 0:
                guard()
                _require(index.stat().st_size <= index_cap, 'public index output cap')
        selected.close()
        pending = db.execute('SELECT count(*) FROM records WHERE id<=? AND part IS NULL', (watermarks[0],)).fetchone()[0]
        db.rollback()  # release the live collector WAL before the immutable-part audit
        verified_rows = 0
        for ident, public, dataset, digest, length, rows in source_parts.values():
            guard()
            path = _path(shadow.resolve(), public)
            _require(_sha(path, maximum=32*1024**2) == digest, 'full part SHA256 mismatch')
            with pq.ParquetFile(path) as reader:
                _require(reader.schema_arrow.equals(expected_schema(dataset), check_metadata=True) and
                         reader.metadata.num_rows == rows and reader.num_row_groups <= 4 and
                         sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups)) <= 48*1024**2,
                         'exact schema/footer mismatch')
                table = reader.read(use_threads=False)
            _require(table.get_total_buffer_size() <= 16*1024**2, 'decoded part bound')
            locators = out.execute('''SELECT e.row_id,e.event_ms,s.instrument,s.bar,e.revision
                FROM events e JOIN series s ON s.id=e.series_id WHERE e.part_id=? ORDER BY e.row_id''',
                                   (ident,)).fetchall()
            _require(len(locators) == rows, 'index row completeness mismatch')
            for value, expected in zip(table.to_pylist(), locators):
                _verify_value(value, dataset, expected)
            verified_rows += rows
            del table,locators
        _require(verified_rows == rows_total, 'global all-row completeness mismatch')
        for key, ident in series.items():
            count, first, last = out.execute('SELECT count(*),min(event_ms),max(event_ms) FROM events WHERE series_id=?',
                                            (ident,)).fetchone()
            out.execute('UPDATE series SET rows=?,first_ms=?,last_ms=? WHERE id=?', (count, first, last, ident))
        out.commit()
        _require(out.execute('PRAGMA integrity_check').fetchone()[0] == 'ok', 'locator integrity failure')
        _require(index.stat().st_size <= index_cap, 'final public index cap')
        coverage = [dict(dataset=d, instrument=i, bar=b or None, rows=n, first_ms=a, last_ms=z)
                    for d,i,b,n,a,z in out.execute('SELECT dataset,instrument,bar,rows,first_ms,last_ms FROM series ORDER BY dataset,instrument,bar')]
    with index.open('rb') as handle: os.fsync(handle.fileno())
    descriptor = dict(status='ACCEPTED_PUBLIC_SNAPSHOT', contract=CONTRACT, snapshot_id=snapshot_id,
        index=dict(path=prefix+'/locator.sqlite', bytes=index.stat().st_size,
                   sha256=_sha(index, maximum=index_cap)), quality=QUALITY,
        watermarks=watermarks, source_packet_identity=packet_identity, source_disposition=disposition,
        selected_parts=len(source_parts), rows=rows_total, payload_bytes=bytes_total,
        pending_source_rows=pending, exact_all_row_readback=True, original_parquet_metadata_preserved=True,
        coverage=coverage, new_provider_requests=0, new_parquet_payload_bytes=0)
    write_public_descriptor(destination,descriptor)
    return descriptor
