"""Offline private probe only. Fixed /input read-only and /result new output.

Run inside the already-installed pinned maintenance image; no network/install.
"""
import csv
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path
import resource
import struct
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

pa.set_cpu_count(1)
pa.set_io_thread_count(1)
START = time.monotonic()
INPUT = Path('/input')
OUTPUT = Path('/result')
SCALE = 10**9
SCHEMA = pa.schema([
    ('source_row',pa.uint64()), ('timestamp',pa.int64()),
    ('local_timestamp',pa.int64()), ('is_snapshot',pa.bool_()),
    ('is_bid',pa.bool_()), ('price_i64',pa.int64()), ('amount_i64',pa.int64()),
],metadata={b'profile':b'PRIVATE_TARDIS_NITRO_MEASUREMENT_NOT_RELEASED',
    b'time_unit':b'us', b'price_scale':b'1000000000', b'amount_scale':b'1000000000',
    b'units':b'venue_native_no_economic_conversion',b'source_order':b'physical_CSV_row'})


def scaled(text):
    value=Decimal(text)*SCALE
    if not value.is_finite() or value != value.to_integral_value() or not -(2**63) <= value < 2**63:
        raise ValueError('scale9/i64 not lossless')
    return int(value)


def digest_update(digest, row):
    digest.update(struct.pack('<Qqq??qq',*row))


def measure(sample):
    target=OUTPUT/f'{sample["request_number"]:03}.parquet'
    count=0
    digest=hashlib.sha256()
    batch=[]
    snapshot_counts=[0,0]
    max_snapshot=[0,0]
    group=None
    schema=SCHEMA.with_metadata(dict(SCHEMA.metadata, symbol=sample['symbol'],
        exchange='okex-spreads',date=sample['date']))
    with pq.ParquetWriter(target,schema,compression='zstd',compression_level=6,
                          use_dictionary=True,write_statistics=True,
                          write_page_index=True,data_page_version='2.0') as writer:
        with gzip.open(INPUT/sample['body_file'],'rt',newline='') as handle:
            for item in csv.DictReader(handle):
                if item['side'] not in {'bid','ask'} or item['is_snapshot'] not in {'true','false'}:
                    raise ValueError('invalid side/snapshot')
                if item['symbol'] != sample['symbol'] or item['exchange'] != 'okex-spreads':
                    raise ValueError('source identity mismatch')
                row=(count,int(item['timestamp']),int(item['local_timestamp']),
                    item['is_snapshot']=='true',item['side']=='bid',
                    scaled(item['price']),scaled(item['amount']))
                if row[-1] < 0:
                    raise ValueError('negative quantity')
                if row[2] != group:
                    max_snapshot=[max(a,b) for a,b in zip(max_snapshot,snapshot_counts)]
                    snapshot_counts=[0,0]
                    group=row[2]
                if row[3]:
                    snapshot_counts[0 if row[4] else 1]+=1
                digest_update(digest,row)
                batch.append(row)
                count+=1
                if len(batch)==8192:
                    writer.write_table(pa.Table.from_arrays(
                        [pa.array(c,type=f.type) for c,f in zip(zip(*batch),schema)],schema=schema))
                    batch.clear()
            if batch:
                writer.write_table(pa.Table.from_arrays(
                    [pa.array(c,type=f.type) for c,f in zip(zip(*batch),schema)],schema=schema))
    max_snapshot=[max(a,b) for a,b in zip(max_snapshot,snapshot_counts)]
    # Stream readback in physical order: exact normalized numeric values, no float casts.
    readback=hashlib.sha256()
    read_count=0
    parquet=pq.ParquetFile(target)
    for data in parquet.iter_batches(batch_size=8192):
        for row in zip(*(column.to_pylist() for column in data.columns)):
            digest_update(readback,row)
            read_count+=1
    if read_count != count or readback.digest() != digest.digest() or count != sample['rows']:
        raise ValueError('lossless readback/count mismatch')
    con=duckdb.connect(':memory:')
    con.execute("SET threads=1")
    con.execute("SET memory_limit='128MB'")
    before=time.monotonic()
    aggregate=con.execute('SELECT count(*), min(timestamp), max(timestamp), min(price_i64), max(price_i64) FROM read_parquet(?)',[str(target)]).fetchone()
    query_seconds=time.monotonic()-before
    # Half-open bounded time range/projection returned through a small cursor batch.
    first,last=aggregate[1:3]
    before=time.monotonic()
    cursor=con.execute('SELECT local_timestamp, price_i64, amount_i64 FROM read_parquet(?) WHERE timestamp >= ? AND timestamp < ? ORDER BY source_row LIMIT 4096',
                       [str(target),first,min(last+1,first+3600*1000000)])
    chunks=selected=0
    while True:
        rows=cursor.fetchmany(512)
        if not rows:
            break
        chunks+=1
        selected+=len(rows)
    range_seconds=time.monotonic()-before
    con.close()
    return dict(request_number=sample['request_number'],date=sample['date'],symbol=sample['symbol'],
        rows=count,gzip_bytes=sample['compressed_bytes'],csv_bytes=sample['csv_bytes'],
        parquet_bytes=target.stat().st_size,lossless_readback=True,numeric_sha256=digest.hexdigest(),
        schema=str(SCHEMA),max_snapshot_rows_per_side=max_snapshot,
        full_count_query_seconds=query_seconds,range_query_seconds=range_seconds,
        range_selected_rows=selected,range_chunks_512=chunks,
        sha256=hashlib.sha256(target.read_bytes()).hexdigest())


def main():
    report=json.loads((INPUT/'report.json').read_text())
    if report['status'] != 'complete':
        raise RuntimeError('source probe incomplete')
    samples=[sample for sample in report['samples'] if sample['kind']=='incremental_book_L2'
             and sample.get('rows',0)>0 and sample.get('http_status')==200]
    # All measured files combined remain small; never scan an arbitrary source tree.
    if sum(item['csv_bytes'] for item in samples)>128*1024**2:
        raise RuntimeError('finite expanded budget')
    results=[]
    for sample in samples:
        result=measure(sample)
        results.append(result)
        if sum(path.stat().st_size for path in OUTPUT.glob('*.parquet'))>32*1024**2:
            raise RuntimeError('32 MiB output cap')
        print(json.dumps({k:v for k,v in result.items() if k!='schema'}),flush=True)
    value=dict(status='PASS',files=results,wall_seconds=time.monotonic()-START,
        cpu_seconds=time.process_time(),max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        pyarrow=pa.__version__,duckdb=duckdb.__version__,
        caveat='Private sampled L5; no release, disconnect proof, native L100 or fill/queue guarantee.')
    with (OUTPUT/'parquet-report.json').open('x') as handle:
        json.dump(value,handle,indent=2)
    print(json.dumps(dict(status=value['status'],files=len(results),wall_seconds=value['wall_seconds'],
                         cpu_seconds=value['cpu_seconds'],max_rss_kib=value['max_rss_kib'])),flush=True)


if __name__=='__main__':
    main()
