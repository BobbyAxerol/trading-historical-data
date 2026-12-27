"""Real-data checks for the accepted native-only profile, installed reader only."""
from __future__ import annotations
import datetime as dt
import gc
import hashlib
import json
from pathlib import Path
import resource
import time

from .numeric_archive import atomic_json, sha, schema_for
from loaders.okx_books import _levels_at
from loaders.okx_replay import HistoricalDataCoverage, HistoricalOrderBook, BookReplayUnavailable, _utc_ms


def schemas_equivalent(actual, expected):
    # Parquet's compliant LIST encoding names the anonymous child "element";
    # Arrow's in-memory list_ defaults to "item". This is not a data-field
    # rename. Compare structure/types/nullability and top-level provenance
    # separately, as the pre-existing CORE30 acceptance already does.
    return actual.equals(expected, check_metadata=False) and actual.metadata == expected.metadata


def run(candidate, output, parts, *, guard):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    pa.set_cpu_count(1); pa.set_io_thread_count(1)
    candidate, output = Path(candidate), Path(output)
    started = time.monotonic(); verified = []; queries = []
    for part in parts:
        guard(); path = candidate/part['path']
        if path.is_symlink() or path.stat().st_size != part['bytes'] or sha(path) != part['sha256']:
            raise RuntimeError('real publication full-part hash failed')
        doc = json.loads(path.with_name('receipt.json').read_text())
        with pq.ParquetFile(path) as reader:
            if (not schemas_equivalent(reader.schema_arrow, schema_for())
                    or reader.metadata.num_rows != doc['rows'] or reader.num_row_groups != len(doc['row_groups'])):
                raise RuntimeError('footer/schema/count failed')
        if (doc['diagnostics']['first_failure'] or doc['diagnostics']['metrics'].get('crossed_candidate_states')
                or doc['diagnostics']['metrics'].get('updates_without_bootstrap')):
            raise RuntimeError('recorded whole-source structural failure')
        verified.append(dict(path=part['path'], bytes=part['bytes'], rows=doc['rows'], sha256=part['sha256']))
        atomic_json(output/'progress.json', dict(status='VERIFYING_PARTS', verified=len(verified), total=120))

    def request(product, start, end):
        return dict(venue='OKX', instruments=[product], start_date=start, end_date=end,
                    end_exclusive=True, depth=100, check_val=True)

    def reference(product, day, *, cap=None):
        """Independent straightforward maps, not QualifiedBookState/BookEvidence."""
        selected=[p for p in parts if f'instrument={product}/' in p['path'] and f'year={day[:4]}/month={day[5:7]}/day={day[8:]}/' in p['path']]
        if len(selected)!=1: raise RuntimeError('reference scope')
        sides=None; count=0
        with pq.ParquetFile(candidate/selected[0]['path']) as reader:
            for group in range(reader.num_row_groups):
                guard(); table=reader.read_row_group(group,use_threads=False)
                columns=[table.column(i) for i in range(7)]
                for row in range(table.num_rows):
                    record=[col[row].as_py() for col in columns[:5]]
                    entries=[_levels_at(columns[i],row) for i in (5,6)]
                    if record[3]==0: sides=[{},{}]
                    if sides is None: raise RuntimeError('reference missing bootstrap')
                    for side,changes in zip(sides,entries):
                        for price,quantity,orders in changes:
                            if price==quantity==orders==0: continue
                            if quantity==0: side.pop(price,None)
                            else: side[price]=(quantity,orders)
                    projected=[[(p,*s[p]) for p in sorted(s,reverse=i==0)[:100]] for i,s in enumerate(sides)]
                    yield (record[0],record[1],record[2],record[3],record[4],*projected)
                    count+=1
                    if cap is not None and count==cap: return

    def canonical_row(row):
        return (row['member_ordinal'],row['row_offset'],row['instrument'],row['action'],row['event_ts_ms'],
                *[[(v['price'],v['quantity'],v['order_count']) for v in row[s]] for s in ('bids','asks')])

    # Complete sparse source across all30days; dense products use pinned4096-
    # event prefixes on three separated days. Do not call the latter full replay.
    for product in ('BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'):
        days=[(dt.date(2026,10,5)+dt.timedelta(days=d)).isoformat() for d in range(30)] if product=='BETH-ETH' else ['2026-10-05','2026-10-20','2026-11-03']
        for day in days:
            guard(); expected=reference(product,day,cap=None if product=='BETH-ETH' else 4096)
            first=next(expected)
            start=dt.datetime.fromtimestamp(first[4]/1000,dt.timezone.utc).isoformat()
            end=(dt.date.fromisoformat(day)+dt.timedelta(days=1)).isoformat()+'T00:00:00Z'
            count=0; digest=hashlib.sha256(); maximum=0
            tick=time.monotonic()
            with HistoricalOrderBook(storage_root=candidate).open_replay(**request(product,start,end), target_bytes=256*1024) as replay:
                iterator=replay.iter_batches(max_rows=64)
                try:
                    stop=False
                    for batch in iterator:
                        guard(); maximum=max(maximum,batch.get_total_buffer_size())
                        for row in batch.to_pylist():
                            item=first if count==0 else next(expected,None)
                            if item is None: stop=True; break
                            actual=canonical_row(row)
                            if actual!=item: raise RuntimeError('installed production reader differs from independent real reference')
                            if row['bid_count']!=len(item[5]) or row['ask_count']!=len(item[6]): raise RuntimeError('actual depth mismatch')
                            digest.update(json.dumps(actual,separators=(',',':')).encode()+b'\n'); count+=1
                            if product!='BETH-ETH' and count==4096: stop=True; break
                        if stop: break
                finally: iterator.close(); expected.close()
                if product!='BETH-ETH' and count!=4096: raise RuntimeError('prefix acceptance incomplete')
                stats=dict(replay.stats)
            if product=='BETH-ETH':
                selected=next(p for p in parts if f'instrument={product}/' in p['path'] and f'year={day[:4]}/month={day[5:7]}/day={day[8:]}/' in p['path'])
                if count!=json.loads((candidate/selected['path']).with_name('receipt.json').read_text())['rows']:
                    raise RuntimeError('whole BETH day replay incomplete')
            queries.append(dict(kind='REAL_REFERENCE_MATCH',product=product,day=day,rows=count,
                scope='WHOLE_DAY' if product=='BETH-ETH' else 'FIRST_4096_MESSAGES',digest=digest.hexdigest(),
                max_backing_bytes=maximum,seconds=time.monotonic()-tick,stats=stats))
            atomic_json(output/'progress.json',dict(status='REAL_REFERENCE_REPLAY',verified=len(verified),queries=len(queries)))

    for product in ('BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'):
        req=request(product,'2026-10-19T23:59:59Z','2026-10-20T00:00:02Z')
        def scan(*,after=None,first_only=False,target=256*1024,digest=None):
            digest=digest or hashlib.sha256(); count=0
            with HistoricalOrderBook(storage_root=candidate).open_replay(**req,after=after,target_bytes=target) as replay:
                for batch in replay.iter_batches(max_rows=32):
                    guard()
                    if batch.get_total_buffer_size()>target: raise RuntimeError('batch backing cap')
                    for row in batch.to_pylist():
                        if not _utc_ms(req['start_date'])<=row['event_ts_ms']<_utc_ms(req['end_date']): raise RuntimeError('range leakage')
                        digest.update(json.dumps(row,sort_keys=True,separators=(',',':')).encode()+b'\n');count+=1
                    if first_only: break
                return dict(rows=count,digest=digest,token=replay.continuation,stats=dict(replay.stats))
        whole=scan(); first=scan(first_only=True,target=64*1024)
        rest=scan(after=first['token'],digest=first['digest']) if first['token'] else first
        if whole['digest'].hexdigest()!=rest['digest'].hexdigest() or whole['rows']!=first['rows']+(rest['rows'] if first['token'] else 0):
            raise RuntimeError('real cross-day cursor resume differs')
        queries.append(dict(kind='CROSS_DAY_RESUME_MATCH',product=product,rows=whole['rows'],digest=whole['digest'].hexdigest()))
        coverage=HistoricalDataCoverage(storage_root=candidate).check(req)
        coverage.require('book_replay').require('native_quantity')
        for capability in ('economic_conversion','venue_sequence_continuity','queue_observability','multi_leg_merge'):
            try: coverage.require(capability)
            except BookReplayUnavailable: pass
            else: raise RuntimeError('capability falsely upgraded')
        part=next(p for p in parts if f'instrument={product}/' in p['path'] and '/month=10/day=20/' in p['path'])
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='128MB'"); connection.execute('SET threads=1')
            count=connection.execute('SELECT count(*) FROM read_parquet(?) WHERE event_ts_ms >= ? AND event_ts_ms < ?',
                [str(candidate/part['path']),_utc_ms('2026-10-20T00:00:00Z'),_utc_ms(req['end_date'])]).fetchone()[0]
        queries.append(dict(kind='DUCKDB_SCALAR_PROJECTION',product=product,rows=count))
    guard(); collected=gc.collect(); pa.default_memory_pool().release_unused()
    report=dict(status='PASS_NATIVE_PRICE_LEVEL_REPLAY',producer_certified=False,
        verified_parts=len(verified),verified_bytes=sum(x['bytes'] for x in verified),native_rows=sum(x['rows'] for x in verified),
        independent_replay_rows=sum(q['rows'] for q in queries if q['kind']=='REAL_REFERENCE_MATCH'),
        queries=queries,parts=verified,seconds=time.monotonic()-started,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        continuity='UNVERIFIABLE_NO_SEQUENCE',economic_conversion=False,engine_integration=False,raw_deleted=0,
        cleanup=dict(gc_collected=collected,arrow_allocated_bytes=pa.total_allocated_bytes()))
    atomic_json(output/'real-reader-result.json',report)
    return report
