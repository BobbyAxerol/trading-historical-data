"""Immutable private numeric projection; no promotion/install/canonical writes.

One part per dataset/day/multi-page bounded batch (not per tick/minute).
Each committed part has exact typed readback, full-file SHA and DB receipt.
Source JSON remains authoritative for all optional fields / nested package legs.
"""
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path

from liquidity import Stop, atomic, encoded, sync_dir

NUMBERS = ('price','quantity','open','high','low','close','volume')
TEXT = ('record_id','instrument','source_sha256','availability_policy','profile','raw_json',
        'bar','side','trade_id','parent_id','quantity_unit','price_unit','connection_id','seq_id')
INTS = ('event_ts_ms','received_ts_ms','ingested_ts_ms','source_row','modeled_available_ts_ms',
        'source_event_ts_us','source_received_ts_us')


def schema(dataset):
    import pyarrow as pa
    level = pa.struct([('price',pa.decimal128(38,18)),('quantity',pa.decimal128(38,18)),('norders',pa.int64())])
    return pa.schema([('row_id',pa.int64())] + [(k,pa.string()) for k in TEXT] +
        [(k,pa.int64()) for k in INTS] + [(k,pa.decimal128(38,18)) for k in NUMBERS] +
        [('bids',pa.list_(pa.field('element',level))),('asks',pa.list_(pa.field('element',level)))] +
        [('payload_json',pa.string())], metadata={b'contract':b'hmd.okx.liquidity.v1',
        b'dataset':dataset.encode(), b'time_unit':b'ms',b'timezone':b'UTC',
        b'capability':b'PRIVATE_CANDIDATE_NOT_RELEASED',b'numeric':b'exact_decimal128_38_18'})


def row_value(rowid, payload):
    return dict(row_id=rowid, **{k:payload.get(k) for k in TEXT+INTS},
                **{k:Decimal(payload[k]) if payload.get(k) is not None else None for k in NUMBERS},
                **{side:[dict(price=Decimal(x[0]),quantity=Decimal(x[1]),
                    norders=int(x[2]) if x[2] is not None else None) for x in payload[side]]
                    if payload.get(side) is not None else None for side in ('bids','asks')},
                payload_json=encoded(payload).decode())


def compact_once(store, guard, *, force=False, through_id=None):
    import pyarrow as pa
    import pyarrow.parquet as pq
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    with store.lock:
        watermark = through_id if through_id is not None else 9223372036854775807
        if isinstance(watermark, bool) or not isinstance(watermark, int) or not 0 <= watermark <= 9223372036854775807:
            raise ValueError('bounded materialization watermark required')
        group = store.db.execute('''SELECT dataset,event_ms/86400000,count(*) FROM records
            WHERE part IS NULL AND id<=? GROUP BY dataset,event_ms/86400000
            ORDER BY count(*) DESC LIMIT 1''', (watermark,)).fetchone()
        if group is None or group[2] < 1024 and not force:
            return False
        dataset, day, _ = group
        records = store.db.execute('''SELECT id,payload FROM records WHERE dataset=?
            AND event_ms>=? AND event_ms<? AND part IS NULL AND id<=? ORDER BY id LIMIT 4096''',
            (dataset,day*86400000,(day+1)*86400000,watermark))
        # The pending Python/Arrow window is bounded by BOTH rows and bytes.
        selected, size = [], 0
        for row in records:
            if size + len(row[1]) > 4*1024**2:
                break
            selected.append(row)
            size += len(row[1])
        records.close()
        if not selected:
            raise Stop('single normalized row exceeds part batch cap')
        start, end = selected[0][0], selected[-1][0]
    guard()
    from datetime import datetime, timezone
    date = datetime.fromtimestamp(day*86400,timezone.utc).strftime('%Y-%m-%d')
    directory = store.root/'parquet'/('dataset='+dataset)/('date='+date)
    directory.mkdir(parents=True,exist_ok=True)
    name = 'part-'+str(start)+'-'+str(end)+'.parquet'
    target = directory/name
    temp = directory/(name+'.partial')
    if target.exists() or temp.exists():
        raise Stop('unadopted existing part/partial; preserve and require review')
    table = pa.Table.from_pylist([row_value(i,json.loads(body)) for i,body in selected],schema=schema(dataset))
    if table.get_total_buffer_size() > 16*1024**2:
        raise Stop('typed materialization exceeds bounded Arrow buffer')
    pq.write_table(table,temp,compression='zstd',compression_level=6,row_group_size=4096,
                   write_statistics=True,write_page_index=True,data_page_version='2.0')
    with temp.open('rb') as handle:
        os.fsync(handle.fileno())
    with pq.ParquetFile(temp) as reader:
        check = reader.read(use_threads=False)
    if not check.equals(table,check_metadata=True):
        raise Stop('exact numeric Parquet readback mismatch')
    with temp.open('rb') as handle:
        sha = hashlib.file_digest(handle,'sha256').hexdigest()
    guard()
    os.replace(temp,target)
    sync_dir(directory)
    rel = str(target.relative_to(store.root))
    receipt = dict(path=rel,sha256=sha,bytes=target.stat().st_size,rows=len(selected),
                   exact_readback=True,min_row_id=start,max_row_id=end,
                   min_event_ms=min(json.loads(b)['event_ts_ms'] for _,b in selected),
                   max_event_ms=max(json.loads(b)['event_ts_ms'] for _,b in selected))
    atomic(target.with_suffix('.receipt.json'),encoded(receipt))
    with store.lock, store.db:
        store.db.execute('INSERT INTO parts VALUES(?,?,?,?,?)',(rel,sha,receipt['bytes'],len(selected),encoded(receipt)))
        store.db.executemany('UPDATE records SET part=? WHERE id=? AND part IS NULL',[(rel,i) for i,_ in selected])
    return True


def iter_private(store, *, dataset, instrument, start_ms, end_ms, after_id=0,
                 max_rows=512, max_bytes=1024*1024):
    """Private proof route, not a new data_loader endpoint or canonical release.

    Stable ingest order/keyset; revision rows stay explicit. No eager history
    materialization, arbitrary SQL, or unbounded concat. Consumer R is separate.
    """
    if not (0 < max_rows <= 4096 and 256*1024 <= max_bytes <= 8*1024**2 and start_ms < end_ms):
        raise ValueError('bounded half-open query required')
    last = after_id
    while True:
        chunk, size = [], 0
        with store.lock:
            cursor = store.db.execute('''SELECT id,payload,revision FROM records WHERE dataset=?
                AND instrument=? AND event_ms>=? AND event_ms<? AND id>? ORDER BY id LIMIT ?''',
                (dataset,instrument,start_ms,end_ms,last,max_rows))
            for rowid, body, revision in cursor:
                if len(body) > max_bytes:
                    raise Stop('one record exceeds requested byte batch')
                if chunk and size+len(body)>max_bytes:
                    break
                chunk.append(dict(row_id=rowid,revision_sha256=revision,record=json.loads(body)))
                size+=len(body)
                last=rowid
            cursor.close()
        if not chunk:
            return
        yield dict(rows=chunk,after_id=last,payload_bytes=size,
                   capability='PRIVATE_CANDIDATE_NOT_CONSUMER_RELEASE')
