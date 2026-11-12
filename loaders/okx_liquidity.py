"""Immutable public OKX RFQ/Nitro snapshots; bounded exact-numeric pages.

RFQ executions are not quotes. Native captured L5 is not historical L100.
No collector/private ledger, network, arbitrary SQL or eager range loading.
"""
from __future__ import annotations

import base64
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import sqlite3
import time

from storage_manifest import assert_loader_compatible
from .okx_snapshot_catalog import select_reference

CONTRACT = 'hmd-okx-liquidity-v1'
RFQ_ID = 'okx_rfq_public_executions_v1'
NITRO_ID = 'okx_nitro_market_history_v1'
RFQ_DATASETS = {'rfq_package', 'rfq_leg', 'rfq_cursor_anomaly'}
NITRO_DATASETS = {'nitro_candle', 'nitro_book_l5', 'nitro_trade', 'nitro_metadata', 'nitro_gap'}
DATASETS = RFQ_DATASETS | NITRO_DATASETS
NUMBERS = ('price', 'quantity', 'open', 'high', 'low', 'close', 'volume')
TEXT = ('record_id', 'instrument', 'source_sha256', 'availability_policy', 'profile', 'raw_json',
        'bar', 'side', 'trade_id', 'parent_id', 'quantity_unit', 'price_unit', 'connection_id', 'seq_id')
INTS = ('event_ts_ms', 'received_ts_ms', 'ingested_ts_ms', 'source_row', 'modeled_available_ts_ms',
        'source_event_ts_us', 'source_received_ts_us')


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _integer(value, low, high):
    return type(value) is int and low <= value <= high


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _path(root, relative):
    _require(isinstance(relative, str) and '\\' not in relative, 'invalid public relative path')
    p = PurePosixPath(relative)
    _require(p.parts and not p.is_absolute() and '..' not in p.parts and str(p) == relative,
             'escaping public path')
    path = root/relative
    for parent in (path, *path.parents):
        if parent == root: break
        _require(not parent.is_symlink(), 'public symlink refused')
    _require(path.resolve().is_relative_to(root), 'public path outside storage')
    return path


def _sha(path, *, maximum, deadline=None):
    _require(0 < path.stat().st_size <= maximum, 'file integrity size bound')
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        while True:
            _require(deadline is None or time.monotonic() < deadline, 'integrity deadline')
            block = stream.read(1024**2)
            if not block: break
            digest.update(block)
    return digest.hexdigest()


def expected_schema(dataset):
    import pyarrow as pa
    _require(dataset in DATASETS, 'unsupported dataset')
    level = pa.struct([('price', pa.decimal128(38, 18)), ('quantity', pa.decimal128(38, 18)), ('norders', pa.int64())])
    return pa.schema([('row_id', pa.int64())]+[(k, pa.string()) for k in TEXT]+
        [(k, pa.int64()) for k in INTS]+[(k, pa.decimal128(38, 18)) for k in NUMBERS]+
        [('bids', pa.list_(pa.field('element', level))), ('asks', pa.list_(pa.field('element', level))),
         ('payload_json', pa.string())], metadata={b'contract': b'hmd.okx.liquidity.v1',
        b'dataset': dataset.encode(), b'time_unit': b'ms', b'timezone': b'UTC',
        b'capability': b'PRIVATE_CANDIDATE_NOT_RELEASED', b'numeric': b'exact_decimal128_38_18'})


class _LiquidityReader:
    DATASET_ID = None
    ALLOWED = frozenset()

    def __init__(self, *, storage_root=None, release_snapshot_sha256=None):
        if storage_root is None:
            storage_root = os.getenv('HISTORICAL_MARKET_DATA_ROOT', os.getenv('DATA_ROOT',
                                      str(Path(__file__).resolve().parents[1]/'storage')))
        self.root = Path(storage_root).resolve(strict=True)
        entry = assert_loader_compatible(self.root, dataset_id=self.DATASET_ID, loader_contract_version=CONTRACT)
        ref = select_reference(self.root,entry,contract=CONTRACT,snapshot_id=release_snapshot_sha256)
        path = _path(self.root, ref['path'])
        _require(_sha(path, maximum=1024**2) == ref['sha256'], 'release descriptor checksum')
        self.release = json.loads(path.read_bytes())
        _require(self.release.get('contract') == CONTRACT and self.release.get('status') == 'ACCEPTED_PUBLIC_SNAPSHOT',
                 'unaccepted public liquidity snapshot')
        self.snapshot = self.release['snapshot_id']
        self.release_snapshot_sha256 = ref['sha256']
        self.index = _path(self.root, self.release['index']['path'])
        _require(self.index.stat().st_size == self.release['index']['bytes'] and
                 _sha(self.index, maximum=256*1024**2) == self.release['index']['sha256'], 'immutable index checksum')
        self.index_stat = self._signature()

    def _signature(self):
        s = self.index.stat()
        return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)

    def _db(self):
        _require(self._signature() == self.index_stat, 'immutable index changed')
        db = sqlite3.connect(self.index.as_uri()+'?mode=ro&immutable=1', uri=True, timeout=2)
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA cache_size=-8192')
        return db

    def coverage(self, *, dataset, instrument, bar=None):
        self._query(dataset, instrument, bar)
        with closing(self._db()) as db:
            row = db.execute('SELECT rows,first_ms,last_ms FROM series WHERE dataset=? AND instrument=? AND bar=?',
                             (dataset, instrument, bar or '')).fetchone()
        return dict(snapshot_id=self.snapshot, dataset=dataset, instrument=instrument, bar=bar,
                    rows=row[0] if row else 0, first_ms=row[1] if row else None, last_ms=row[2] if row else None,
                    quality=self.release['quality'], continuity_certified=False,
                    source_disposition=self.release.get('source_disposition', {}),
                    source_units='VENUE_NATIVE_NO_HISTORICAL_ECONOMIC_CONVERSION')

    def _query(self, dataset, instrument, bar):
        _require(dataset in self.ALLOWED and isinstance(instrument, str) and 0 < len(instrument) <= 160,
                 'explicit supported dataset/instrument required')
        _require((dataset == 'nitro_candle' and bar in ('1m', '1Dutc')) or
                 (dataset != 'nitro_candle' and bar is None), 'explicit native candle timeframe required')

    def page(self, *, dataset, instrument, start_ms, end_ms, bar=None, cursor=None,
             max_rows=512, max_bytes=1024**2):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self._query(dataset, instrument, bar)
        _require(_integer(start_ms, 0, 2**63-1) and _integer(end_ms, 1, 2**63-1) and start_ms < end_ms,
                 'bounded half-open UTC-ms range required')
        _require(_integer(max_rows, 1, 4096) and _integer(max_bytes, 256*1024, 8*1024**2), 'row AND byte bounds required')
        deadline = time.monotonic()+10
        query = _digest([self.release_snapshot_sha256, self.snapshot, self.release['index']['sha256'],
                         dataset, instrument, start_ms, end_ms, bar])
        last = [start_ms, 0]
        if cursor is not None:
            _require(isinstance(cursor, str) and len(cursor) <= 4096, 'bounded cursor required')
            try:
                state = json.loads(base64.urlsafe_b64decode(cursor.encode()))
            except (ValueError, UnicodeError):
                raise ValueError('invalid cursor') from None
            _require(isinstance(state, dict) and state.get('v') == 2 and state.get('query') == query,
                     'cursor bound to another query/snapshot')
            last = state.get('last')
            _require(isinstance(last, list) and len(last) == 2 and _integer(last[0], start_ms, end_ms-1)
                     and _integer(last[1], 1, 2**63-1), 'invalid keyset')
        with closing(self._db()) as db:
            db.set_progress_handler(lambda:time.monotonic() >= deadline, 10000)
            candidates = db.execute('''SELECT e.row_id,e.event_ms,p.path,p.sha,p.bytes,p.rows,e.payload_bytes
                FROM series s JOIN events e ON e.series_id=s.id JOIN parts p ON p.id=e.part_id
                WHERE s.dataset=? AND s.instrument=? AND s.bar=? AND e.event_ms>=? AND e.event_ms<?
                AND (e.event_ms,e.row_id)>(?,?) ORDER BY e.event_ms,e.row_id LIMIT ?''',
                (dataset, instrument, bar or '', start_ms, end_ms, *last, max_rows+1)).fetchall()
        selected, size = [], 0
        for row in candidates[:max_rows]:
            _require(row[6] <= max_bytes, 'single source record exceeds byte bound')
            if size+row[6] > max_bytes: break
            selected.append(row);size += row[6]
        if not selected:
            return dict(table=pa.Table.from_pylist([], schema=expected_schema(dataset)), cursor=None,
                        rows=0, bytes=0, snapshot_id=self.snapshot, quality=self.release['quality'],
                        order='EVENT_TIME_THEN_INGEST_ROW_ID_NOT_PUBLICATION_TIME')
        descriptors = {r[2]:r[3:6] for r in selected}
        wanted = {r[0] for r in selected}
        values, hashed = {}, 0
        for relative, (digest, length, rows) in descriptors.items():
            path = _path(self.root, relative)
            _require(path.stat().st_size == length and 0 < length <= 32*1024**2 and _integer(rows, 1, 4096), 'part bounds')
            hashed += length
            _require(hashed <= 128*1024**2, 'page checksum budget')
            _require(_sha(path, maximum=32*1024**2, deadline=deadline) == digest, 'part SHA256 mismatch')
            with pq.ParquetFile(path) as part:
                _require(part.schema_arrow.equals(expected_schema(dataset), check_metadata=True) and
                         part.metadata.num_rows == rows and part.num_row_groups <= 4 and
                         sum(part.metadata.row_group(i).total_byte_size for i in range(part.num_row_groups)) <= 48*1024**2,
                         'part schema/footer/decoded bound')
                table = part.read(use_threads=False)
            _require(table.get_total_buffer_size() <= 16*1024**2, 'part Arrow bound')
            ids = table.column('row_id').to_pylist()
            for value in table.take(pa.array([i for i, rowid in enumerate(ids) if rowid in wanted], type=pa.int64())).to_pylist():
                _require(value['row_id'] not in values and value['instrument'] == instrument and
                         start_ms <= value['event_ts_ms'] < end_ms and (bar is None or value['bar'] == bar),
                         'part/index row mismatch')
                _require(all(value[n] is None or isinstance(value[n], Decimal) for n in NUMBERS), 'numeric type drift')
                values[value['row_id']] = value
            del table
        _require(set(values) == wanted, 'part/index identity mismatch')
        _require(all(values[r[0]]['event_ts_ms'] == r[1] for r in selected), 'index timestamp mismatch')
        output = pa.Table.from_pylist([values[r[0]] for r in selected], schema=expected_schema(dataset))
        while output.get_total_buffer_size() > max_bytes:
            _require(len(selected) > 1, 'single typed row exceeds byte bound')
            selected = selected[:max(1, len(selected)//2)]
            output = pa.Table.from_pylist([values[r[0]] for r in selected], schema=expected_schema(dataset))
        more = len(candidates) > len(selected)
        state = dict(v=2, query=query, last=[selected[-1][1], selected[-1][0]])
        token = base64.urlsafe_b64encode(json.dumps(state, separators=(',', ':')).encode()).decode() if more else None
        return dict(table=output, cursor=token, rows=output.num_rows, bytes=output.nbytes,
                    snapshot_id=self.snapshot, checksum_bytes=hashed, quality=self.release['quality'],
                    order='EVENT_TIME_THEN_INGEST_ROW_ID_NOT_PUBLICATION_TIME')

    def iter_batches(self, **query):
        cursor = query.pop('cursor', None)
        while True:
            page = self.page(cursor=cursor, **query)
            if page['rows']: yield page['table'].to_batches()[0]
            cursor = page['cursor']
            if cursor is None: return


class HistoricalRfqExecutions(_LiquidityReader):
    DATASET_ID = RFQ_ID
    ALLOWED = RFQ_DATASETS


class HistoricalNitroHistory(_LiquidityReader):
    DATASET_ID = NITRO_ID
    ALLOWED = NITRO_DATASETS
