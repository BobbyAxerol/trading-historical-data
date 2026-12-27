"""Offline core5 source acceptance and bounded PRIVATE query harness.

No release manifest is forged to bypass the public SDK's compatibility gate.
All native pages are compared to their original response before benchmarking.
"""
from contextlib import closing
from decimal import Decimal,localcontext
import json
from pathlib import Path
import sqlite3
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_native_rest import NativeMinuteJournal
from collectors.okx.venue_v03r_packet import CORE5,START_MS,END_MS,coverage
from tools.okx_overnight import packet_c as c

COLUMNS=('time','symbol','open','high','low','close','volume','quote_volume','volume_native','volume_ccy')


def reference(rows,minutes):
    groups={}
    with localcontext() as ctx:
        ctx.prec=80
        for row in rows:
            stamp=row['time']//(minutes*60000)*(minutes*60000)
            if stamp not in groups:
                groups[stamp]=dict(time=stamp,open=row['open'],high=row['high'],low=row['low'],
                    close=row['close'],volume=Decimal(0),quote_volume=Decimal(0))
            item=groups[stamp];item['high']=max(item['high'],row['high']);item['low']=min(item['low'],row['low'])
            item['close']=row['close'];item['volume']+=row['volume'];item['quote_volume']+=row['quote_volume']
    return [groups[t] for t in sorted(groups)]


def benchmark(paths,symbol,out,*,guard,charge):
    import duckdb
    queries=[];owned_peak=0;bytes_peak=0
    with closing(duckdb.connect()) as db:
        db.execute("SET threads=1;SET memory_limit='256MB';SET preserve_insertion_order=false")
        db.execute('SET temp_directory=?',[str(out/'_scratch')])
        projection=','.join('"'+k+'"' for k in COLUMNS)
        for span in (300000,3600000,86400000):
            start=START_MS+86400000;end=start+span;last=start-60000;rows=[];pages=0;began=time.monotonic()
            while last<end-60000:
                guard()
                table=db.execute(f'SELECT {projection} FROM read_parquet(?) '
                    'WHERE time>=? AND time<? AND time>? ORDER BY time LIMIT 512',
                    [paths,start,end,last]).fetch_arrow_table()
                require(len(table)<=512 and table.get_total_buffer_size()<=c.MIB,'C_V04_OWNED_PAGE_BOUND')
                owned_peak=max(owned_peak,len(table));bytes_peak=max(bytes_peak,table.get_total_buffer_size())
                batch=table.to_pylist();require(batch and all(r['symbol']==symbol for r in batch),'C_V04_CURSOR_SCOPE')
                require([r['time'] for r in batch]==list(range(last+60000,batch[-1]['time']+60000,60000)),
                    'C_V04_KEYSET_ORDER_NO_DUPLICATE_GAP')
                rows.extend(batch);last=batch[-1]['time'];pages+=1
                require(pages<=3 and len(rows)<=1440,'C_V04_FINITE_BENCHMARK_ROWS')
            require(len(rows)==span//60000,'C_V04_BENCHMARK_EXACT_WINDOW')
            resamples=[]
            for minutes in (5,15):
                guard();step=minutes*60000
                actual=db.execute('SELECT (time//?)*? AS time,arg_min(open,time) AS open,'
                    'max(high) AS high,min(low) AS low,arg_max(close,time) AS close,'
                    'sum(volume) AS volume,sum(quote_volume) AS quote_volume FROM read_parquet(?) '
                    'WHERE time>=? AND time<? GROUP BY 1 ORDER BY 1',[step,step,paths,start,end]).fetch_arrow_table()
                require(actual.to_pylist()==reference(rows,minutes),'C_V04_EXACT_RESAMPLE_BASE_QUOTE')
                resamples.append(dict(minutes=minutes,rows=len(actual),exact=True))
            queries.append(dict(span_ms=span,rows=len(rows),cursor_pages=pages,cursor_resumed=pages>1,
                seconds=time.monotonic()-began,resamples=resamples))
    return dict(symbol=symbol,queries=queries,owned_rows_peak=owned_peak,owned_bytes_peak=bytes_peak,
        harness='PRIVATE_CAPTURE_QUERY_NOT_PUBLIC_ENDPOINT',all_exact=True)


def audit(root,out,*,guard,charge):
    for name,pin in c.V_PINS.items():
        path=root/name;charge(path.stat().st_size);require(sha(path)==pin,'C_V04_EXACT_SOURCE_PIN')
    report=c.bounded(root/'result.json');declared=c.bounded(root/'coverage.json')
    require(report['status']=='V03R_FINITE_PRIVATE_CAPTURE_FINISHED' and report['failure'] is None
        and report['budget']['pending'] is None and report['budget']['reserved_bytes']==0
        and declared['requested_window_complete'] is True,'C_V04_COMPLETE_CAPTURE_NO_RESERVATION')
    path=root/'journal/journal.sqlite'
    require(not any(Path(str(path)+s).exists() for s in ('-wal','-journal')),'C_V04_SETTLED_SQLITE')
    charge(path.stat().st_size);before=sha(path)
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        db.row_factory=sqlite3.Row
        require(db.execute('SELECT count(*) FROM pending').fetchone()[0]==0
            and db.execute('SELECT count(*) FROM revisions').fetchone()[0]==0,'C_V04_NO_PENDING_REVISION')
        journal=object.__new__(NativeMinuteJournal);journal.root=root/'journal';journal.db=db;journal.guard=guard
        windows=db.execute('SELECT * FROM windows ORDER BY series').fetchall()
        require(len(windows)==5,'C_V04_EXACT_FIVE_WINDOWS')
        audits=[];benchmarks=[]
        for window in windows:
            request=json.loads(window['request']);symbol=request['instrument']['inst_id']
            require(request['kind']=='minute' and symbol in CORE5 and request['start_ms']==START_MS
                and request['end_ms']==END_MS,'C_V04_EXACT_REQUESTED_SCOPE')
            binding=window['binding'];guard()
            paths=[]
            for page in db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)):
                for key in ('raw_path','part_path'):
                    relative=page[key]
                    if relative is None:continue
                    p=journal.root/relative
                    require(p.resolve()==p and p.is_relative_to(journal.root),'C_V04_PHYSICAL_REFERENCED_FILE')
                    charge(2*p.stat().st_size)
                if page['part_path'] is not None:paths.append(str(journal.root/page['part_path']))
            result=journal.audit(binding);slots=coverage(journal,binding)
            require(result['rows']==54720 and slots['observed_unique_slots']==54720
                and slots['requested_window_complete'] is True and slots['missing_slots']==0
                and slots['gap_intervals']==[] and slots['pages']==183,'C_V04_EXACT_COMPLETE_NATIVE_SLOTS')
            audits.append(dict(symbol=symbol,source_audit=result,coverage=slots))
            benchmarks.append(benchmark(paths,symbol,out,guard=guard,charge=charge))
        require({r['symbol'] for r in audits}==set(CORE5),'C_V04_NO_DUPLICATE_SYMBOL_SUBSTITUTION')
    guard();charge(path.stat().st_size);require(sha(path)==before,'C_V04_READONLY_JOURNAL_UNCHANGED')
    return dict(status='C_V04_CORE5_NATIVE_ACCEPTANCE_AND_PRIVATE_BENCHMARK_PASS',
        rows=273600,instruments=audits,benchmark=benchmarks,journal_sha256=before,
        native_units_and_all_fields_exact=True,consumer_released=False,full_history_verified=False,
        network_requests=0,raw_deleted=0,manifest_unchanged=True)
