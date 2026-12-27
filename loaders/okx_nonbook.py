"""Additive S1/T1 reader contract, not yet installed/published.

Only immutable manifest-authorized storage. No private SQLite, HTTP, arbitrary
SQL, eager history load or implicit whole-chain discovery. Public locator index
uses covering time/keyset queries; Arrow reads one bounded Parquet part at a time.
"""
import base64
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import time

from storage_manifest import assert_loader_compatible
from .okx_liquidity import _path, _sha, _digest, _require, _integer
from .okx_nonbook_schema import LEGACY_NUMERIC_PROFILE, schema
from .okx_nonbook_io import read_verified_shard
from .okx_snapshot_catalog import select_reference

CONTRACT = 'hmd-okx-nonbook-history-v1'
DATASET_ID = 'okx_nonbook_history_v1'
MIB = 1024**2


class OkxNonbookHistory:
    """Explicit one-instrument trades/bars/mark/index, UTC-ms half-open ranges."""
    def __init__(self, *, storage_root=None, snapshot_id=None):
        if storage_root is None:
            storage_root = os.getenv('HISTORICAL_MARKET_DATA_ROOT', '/srv/primus/historical-market-data/storage')
        self.root = Path(storage_root).resolve(strict=True)
        entry = assert_loader_compatible(self.root, dataset_id=DATASET_ID, loader_contract_version=CONTRACT)
        ref = select_reference(self.root, entry, contract=CONTRACT, snapshot_id=snapshot_id)
        path = _path(self.root, ref['path'])
        _require(_sha(path, maximum=MIB) == ref['sha256'], 'release SHA256')
        self.release = json.loads(path.read_bytes())
        _require(self.release.get('contract') == CONTRACT
            and self.release.get('status') == 'ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT'
            and self.release.get('source_proof_verified') is True
            and self.release.get('consumer_released') is True, 'nonbook snapshot not accepted')
        self.snapshot_id = ref['sha256']
        self.output_schema = schema(self.release.get('numeric_profile', LEGACY_NUMERIC_PROFILE))
        self.index = _path(self.root, self.release['index']['path'])
        _require(self.index.stat().st_size == self.release['index']['bytes']
            and _sha(self.index, maximum=256*MIB) == self.release['index']['sha256'], 'public index SHA256')
        self.signature = self._signature()

    def _signature(self):
        s = self.index.stat()
        return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns

    def _db(self):
        _require(self._signature() == self.signature, 'public index changed')
        db = sqlite3.connect(self.index.as_uri()+'?mode=ro&immutable=1', uri=True, timeout=1)
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-4096')
        return db

    @staticmethod
    def _query(kind, instrument, bar):
        _require(kind in {'trades', 'bars', 'mark', 'index'}
            and isinstance(instrument, str) and 0 < len(instrument) <= 160
            and (bar == '1m' if kind != 'trades' else bar is None),
            'explicit supported instrument/kind/native bar required')

    def coverage(self, *, kind, instrument, bar=None):
        self._query(kind, instrument, bar)
        with closing(self._db()) as db:
            row = db.execute('SELECT id,rows,first_ms,last_ms,unit,max_gap_ms FROM series '
                             'WHERE kind=? AND instrument=? AND bar=?', (kind, instrument, bar or '')).fetchone()
            intervals = [] if not row else [dict(start_ms=a, end_ms=b, expected=n, observed=k, missing=g)
                for a, b, n, k, g in db.execute('SELECT start_ms,end_ms,expected,observed,missing FROM coverage '
                                               'WHERE series_id=? ORDER BY start_ms LIMIT 4096', (row[0],))]
        return dict(snapshot_id=self.snapshot_id, rows=row[1] if row else 0,
            first_ms=row[2] if row else None, last_ms=row[3] if row else None,
            native_quantity_unit=row[4] if row else None, max_observed_gap_ms=row[5] if row else None,
            intervals=intervals, continuity_certified=bool(intervals) and all(x['missing'] == 0 for x in intervals),
            continuous_between_intervals=False, quality=self.release['quality'], source_history_complete=False)

    def page(self, *, kind, instrument, start_ms, end_ms, bar=None, cursor=None,
             max_rows=512, max_bytes=MIB):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self._query(kind, instrument, bar)
        _require(_integer(start_ms, 0, 2**63-1) and _integer(end_ms, 1, 2**63-1) and start_ms < end_ms,
                 'explicit half-open UTC-ms range required')
        _require(_integer(max_rows, 1, 4096) and _integer(max_bytes, 65536, 8*MIB), 'row AND byte limits required')
        deadline = time.monotonic()+10
        query = _digest([self.snapshot_id, kind, instrument, bar, start_ms, end_ms])
        last = [start_ms, 0, '', '']
        if cursor is not None:
            _require(isinstance(cursor, str) and len(cursor) <= 4096, 'bounded cursor required')
            try:
                state = json.loads(base64.b64decode(cursor, altchars=b'-_', validate=True))
                last = state['last']
                _require(state['v'] == 1 and state['query'] == query and isinstance(last, list)
                    and len(last) == 4 and _integer(last[0], start_ms, end_ms-1)
                    and _integer(last[1], 1, 128) and isinstance(last[2], str) and len(last[2]) == last[1]
                    and last[2].isdigit() and isinstance(last[3], str) and len(last[3]) == 64, 'cursor query/key mismatch')
            except (ValueError, KeyError, TypeError, UnicodeError):
                raise ValueError('invalid cursor or another query/snapshot') from None
        with closing(self._db()) as db:
            db.set_progress_handler(lambda: time.monotonic() >= deadline, 10000)
            candidates = db.execute('''SELECT p.path,p.sha,p.bytes,p.rows,p.first_ms,p.last_ms
                FROM series s JOIN parts p ON p.series_id=s.id
                WHERE s.kind=? AND s.instrument=? AND s.bar=? AND p.last_ms>=? AND p.first_ms<?
                AND (p.last_ms,p.last_len,p.last_trade,p.last_event)>(?,?,?,?)
                ORDER BY p.first_ms,p.first_len,p.first_trade,p.first_event''',
                (kind, instrument, bar or '', start_ms, end_ms, *last))
            rows, keys, charged, weight, more = [], [], 0, 0, False
            previous = None
            for relative, digest, length, count, first_ms, last_ms in candidates:
                _require(_integer(length, 1, 16*MIB), 'part size bound')
                if charged+length > 64*MIB:
                    _require(bool(rows), 'page IO budget exhausted before any data')
                    more = True;break
                charged += length
                path = _path(self.root, relative)
                before = tuple(getattr(path.stat(), k) for k in ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns'))
                raw = read_verified_shard(path, length=length, sha256=digest, deadline=deadline)
                # Decode the SAME verified bytes: physical shard IO is charged
                # once, not hash-read + a second Parquet path read. This stays
                # one bounded16MiB compressed shard, never a range-sized load.
                with pq.ParquetFile(pa.BufferReader(raw)) as part:
                    _require(part.schema_arrow.equals(self.output_schema, check_metadata=True)
                        and part.num_row_groups == 1 and part.metadata.num_rows == count <= 4096
                        and part.metadata.row_group(0).total_byte_size <= 8*MIB, 'schema/footer byte cap')
                    table = part.read(use_threads=False)
                del raw
                _require(table.get_total_buffer_size() <= 8*MIB, 'decoded part byte cap')
                for row in table.to_pylist():
                    trade = str(int(row['trade_id'] or '0'))
                    key = [row['event_ts_ms'], len(trade), trade, row['event_key']]
                    _require(previous is None or key > previous, 'canonical shard order/duplicate')
                    previous = key
                    _require(row['instrument'] == instrument and row['series_kind'] == kind and row['venue'] == 'OKX'
                        and (row['bar'] or '') == (bar or '') and row['capacity_observed'] is False
                        and row['known_from_ms'] >= row['event_ts_ms'], 'canonical row identity/time/unit drift')
                    if not start_ms <= key[0] < end_ms or key <= last:
                        continue
                    size = len(json.dumps(row, default=str).encode())*2+1024
                    _require(size <= max_bytes, 'single row exceeds byte budget')
                    if len(rows) == max_rows or weight+size > max_bytes:
                        more = True;break
                    rows.append(row);keys.append(key);weight += size
                _require(tuple(getattr(path.stat(), k) for k in
                    ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')) == before, 'part changed during read')
                del table
                if more:
                    break
        table = pa.Table.from_pylist(rows, schema=self.output_schema)  # owned; never a retained source slice
        while table.get_total_buffer_size() > max_bytes:
            _require(len(rows) > 1, 'single typed row exceeds byte budget')
            rows, keys, more = rows[:len(rows)//2], keys[:len(keys)//2], True
            table = pa.Table.from_pylist(rows, schema=self.output_schema)
        _require(self._signature() == self.signature and time.monotonic() < deadline,
                 'public index changed/page deadline')
        state = dict(v=1, query=query, last=keys[-1]) if keys else None
        token = base64.urlsafe_b64encode(json.dumps(state, separators=(',', ':')).encode()).decode() if more and state else None
        return dict(table=table, cursor=token, rows=table.num_rows, bytes=table.get_total_buffer_size(),
                    snapshot_id=self.snapshot_id, quality=self.release['quality'])

    def iter_batches(self, **query):
        cursor = query.pop('cursor', None)
        while True:
            result = self.page(**query, cursor=cursor)
            yield from result['table'].to_batches()
            cursor = result['cursor']
            if cursor is None:
                return
