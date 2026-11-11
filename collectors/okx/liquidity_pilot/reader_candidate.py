"""Offline PRIVATE candidate Parquet reader, not a published data_loader API.

SQLite is a read-only range/receipt index; values come from hash-verified typed
Parquet. Fixed row AND materialization watermarks prevent moving-page results
while acquisition/backfill continues. No network, SQL input, writes or imports
of the collector's mutable Store. Public release must supply a public index;
never grant consumers access to operator state merely to use this prototype.
"""
import base64
from contextlib import closing
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import time

DATASETS = {'rfq_package', 'rfq_leg', 'rfq_cursor_anomaly', 'nitro_candle',
            'nitro_book_l5', 'nitro_trade', 'nitro_metadata', 'nitro_gap'}
CAPABILITY = 'PRIVATE_CANDIDATE_NOT_CONSUMER_RELEASE'
NUMBERS = ('price', 'quantity', 'open', 'high', 'low', 'close', 'volume')
TEXT = ('record_id', 'instrument', 'source_sha256', 'availability_policy', 'profile', 'raw_json',
        'bar', 'side', 'trade_id', 'parent_id', 'quantity_unit', 'price_unit', 'connection_id', 'seq_id')
INTS = ('event_ts_ms', 'received_ts_ms', 'ingested_ts_ms', 'source_row', 'modeled_available_ts_ms',
        'source_event_ts_us', 'source_received_ts_us')


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _int(value, low, high):
    return type(value) is int and low <= value <= high


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def expected_schema(dataset):
    import pyarrow as pa
    level = pa.struct([('price', pa.decimal128(38, 18)), ('quantity', pa.decimal128(38, 18)), ('norders', pa.int64())])
    return pa.schema([('row_id', pa.int64())]+[(k, pa.string()) for k in TEXT]+
        [(k, pa.int64()) for k in INTS]+[(k, pa.decimal128(38, 18)) for k in NUMBERS]+
        [('bids', pa.list_(pa.field('element', level))), ('asks', pa.list_(pa.field('element', level))),
         ('payload_json', pa.string())], metadata={b'contract': b'hmd.okx.liquidity.v1',
        b'dataset': dataset.encode(), b'time_unit': b'ms', b'timezone': b'UTC',
        b'capability': b'PRIVATE_CANDIDATE_NOT_RELEASED', b'numeric': b'exact_decimal128_38_18'})


class PrivateLiquidityParquetReader:
    """Operator-only preparation; page by event timestamp then ingest row ID.

    Prices are Decimal, revisions remain separate, [start,end) is UTC ms.
    Event ordering is NOT a historical availability guarantee: RFQ prints have
    modeled event+15m availability, not observed publication or firm quotes.
    """
    def __init__(self, root):
        self.root = Path(root).resolve(strict=True)
        self.ledger = self.root/'ledger.sqlite'
        _require(self.ledger.is_file() and not self.ledger.is_symlink(), 'existing private ledger required')

    def page(self, *, dataset, instrument, start_ms, end_ms, bar=None, cursor=None,
             max_rows=512, max_bytes=1024**2):
        import pyarrow as pa
        import pyarrow.parquet as pq
        _require(dataset in DATASETS and isinstance(instrument, str) and 0 < len(instrument) <= 160,
                 'explicit supported dataset/instrument required')
        _require(_int(start_ms, 0, 2**63-1) and _int(end_ms, 1, 2**63-1) and start_ms < end_ms,
                 'bounded half-open UTC-ms range required')
        _require(_int(max_rows, 1, 4096) and _int(max_bytes, 256*1024, 8*1024**2), 'row AND byte bounds required')
        _require((dataset == 'nitro_candle' and bar in ('1m', '1Dutc')) or
                 (dataset != 'nitro_candle' and bar is None), 'explicit candle timeframe required')
        deadline = time.monotonic()+10
        with closing(sqlite3.connect(self.ledger.as_uri()+'?mode=ro', uri=True, timeout=2)) as db:
            db.execute('PRAGMA query_only=ON')
            db.set_progress_handler(lambda: time.monotonic() >= deadline, 10000)
            db.execute('BEGIN')
            st = self.ledger.stat()
            packet = db.execute("SELECT v FROM meta WHERE k='packet_identity'").fetchone()
            _require(packet is not None, 'collection identity missing')
            identity = _digest([str(self.root), st.st_dev, st.st_ino, json.loads(packet[0])])
            query = _digest([identity, dataset, instrument, start_ms, end_ms, bar])
            if cursor is None:
                snapshot = [db.execute('SELECT coalesce(max(id),0) FROM records').fetchone()[0],
                            db.execute('SELECT coalesce(max(rowid),0) FROM parts').fetchone()[0]]
                last = [start_ms, 0]
            else:
                _require(isinstance(cursor, str) and len(cursor) <= 4096, 'bounded cursor required')
                try:
                    state = json.loads(base64.urlsafe_b64decode(cursor.encode()))
                except (ValueError, UnicodeError):
                    raise ValueError('invalid cursor') from None
                _require(isinstance(state, dict) and state.get('v') == 1 and state.get('query') == query,
                         'cursor bound to another query/collection')
                snapshot, last = state.get('snapshot'), state.get('last')
                _require(isinstance(snapshot, list) and len(snapshot) == 2
                         and all(_int(x, 0, 2**63-1) for x in snapshot)
                         and isinstance(last, list) and len(last) == 2
                         and _int(last[0], start_ms, end_ms-1) and _int(last[1], 0, snapshot[0]),
                         'invalid snapshot/keyset')
            sql = '''SELECT r.id,r.event_ms,r.part,p.sha,p.bytes,p.rows,p.receipt,length(r.payload)
                     FROM records r JOIN parts p ON r.part=p.path
                     WHERE r.dataset=? AND r.instrument=? AND r.event_ms>=? AND r.event_ms<?
                     AND (r.event_ms,r.id)>(?,?) AND r.id<=? AND p.rowid<=?'''
            params = [dataset, instrument, start_ms, end_ms, *last, *snapshot]
            if bar is not None:
                sql += " AND json_extract(r.payload,'$.bar')=?"
                params.append(bar)
            sql += ' ORDER BY r.event_ms,r.id LIMIT ?'
            params.append(max_rows+1)
            candidates = db.execute(sql, params).fetchall()
        selected, source_bytes = [], 0
        for row in candidates[:max_rows]:
            _require(row[7] <= max_bytes, 'one source record exceeds requested byte bound')
            if source_bytes+row[7] > max_bytes:
                break
            selected.append(row)
            source_bytes += row[7]
        if not selected:
            return dict(table=pa.Table.from_pylist([], schema=expected_schema(dataset)), cursor=None,
                        rows=0, bytes=0, snapshot=snapshot, capability=CAPABILITY)
        # Each part is processed then released; no eager concat of full-range data.
        descriptors = {r[2]: r[3:7] for r in selected}
        wanted = {r[0] for r in selected}
        values, hash_bytes = {}, 0
        for rel, (expected_sha, size, rows, receipt_body) in descriptors.items():
            relative = Path(rel)
            _require(not relative.is_absolute() and '..' not in relative.parts
                     and len(relative.parts) == 4 and relative.parts[0] == 'parquet'
                     and relative.parts[1] == 'dataset='+dataset and relative.suffix == '.parquet', 'unsafe part path')
            path = self.root/relative
            _require(not path.is_symlink() and path.resolve().is_relative_to(self.root/'parquet')
                     and path.stat().st_size == size and 0 < size <= 32*1024**2
                     and _int(rows, 1, 4096), 'part size/row/path bound')
            receipt = json.loads(receipt_body)
            _require(receipt.get('path') == rel and receipt.get('sha256') == expected_sha
                     and receipt.get('bytes') == size and receipt.get('rows') == rows
                     and receipt.get('exact_readback') is True, 'part receipt mismatch')
            hash_bytes += size
            _require(hash_bytes <= 128*1024**2 and time.monotonic() < deadline, 'page checksum/time budget exceeded')
            with path.open('rb') as stream:
                _require(hashlib.file_digest(stream, 'sha256').hexdigest() == expected_sha, 'part SHA256 mismatch')
            with pq.ParquetFile(path) as part:
                _require(part.schema_arrow.equals(expected_schema(dataset), check_metadata=True)
                         and part.metadata.num_rows == rows and part.num_row_groups <= 4
                         and sum(part.metadata.row_group(i).total_byte_size for i in range(part.num_row_groups)) <= 48*1024**2,
                         'part schema/footer/decoded input bound')
                table = part.read(use_threads=False)
            _require(table.nbytes <= 16*1024**2, 'part Arrow buffer bound')
            ids = table.column('row_id').to_pylist()
            indices = [i for i, rowid in enumerate(ids) if rowid in wanted]
            for value in table.take(pa.array(indices, type=pa.int64())).to_pylist():
                _require(value['row_id'] not in values, 'duplicate materialized row ID')
                _require(value['instrument'] == instrument and start_ms <= value['event_ts_ms'] < end_ms
                         and (bar is None or value['bar'] == bar), 'part/index query mismatch')
                for number in NUMBERS:
                    _require(value[number] is None or isinstance(value[number], Decimal), 'financial type drift')
                values[value['row_id']] = value
            del table
        _require(set(values) == wanted, 'part/index row identity mismatch')
        output = pa.Table.from_pylist([values[r[0]] for r in selected], schema=expected_schema(dataset))
        while output.nbytes > max_bytes:
            _require(len(selected) > 1, 'one typed row exceeds requested byte bound')
            selected = selected[:max(1, len(selected)//2)]
            output = output.slice(0, len(selected))
        more = len(candidates) > len(selected)
        after = [selected[-1][1], selected[-1][0]]
        state = dict(v=1, query=query, snapshot=snapshot, last=after)
        token = base64.urlsafe_b64encode(json.dumps(state, separators=(',', ':')).encode()).decode() if more else None
        return dict(table=output, cursor=token, rows=output.num_rows, bytes=output.nbytes,
                    snapshot=snapshot, checksum_bytes=hash_bytes, capability=CAPABILITY,
                    order='EVENT_TIME_THEN_INGEST_ROW_ID_NOT_PUBLICATION_TIME')
