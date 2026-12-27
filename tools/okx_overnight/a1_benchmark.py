"""Private A1 harness over unchanged bounded reader methods, NOT an endpoint.

Never instantiate the public reader, forge an accepted manifest, set release
flags or install packages. Caller must pass the full private A1 candidate pin
after real audit, hold the approved phase locks and meter global resources.
UNDEPLOYED until matching codecs/fixtures pass after the N01 clean-exit gate.
"""
from contextlib import closing,ExitStack
import json
from pathlib import Path
import resource
import sqlite3
import threading
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from loaders.okx_nonbook import OkxNonbookHistory,CONTRACT,DATASET_ID
from loaders.okx_nonbook_schema import schema
from loaders.okx_liquidity import _path

MIB=1024**2


class PrivateA1Harness:
    """Intentionally not an OkxNonbookHistory instance/public authorization."""
    _signature=OkxNonbookHistory._signature
    _db=OkxNonbookHistory._db
    _query=staticmethod(OkxNonbookHistory._query)
    coverage=OkxNonbookHistory.coverage
    page=OkxNonbookHistory.page

    def __init__(self,root,relative,expected_sha256):
        self.root=Path(root)
        require(self.root.is_absolute() and self.root.resolve()==self.root,'A1_BENCH_PHYSICAL_ROOT')
        path=_path(self.root,relative)
        require(path.stat().st_size<=MIB and sha(path)==expected_sha256,'A1_BENCH_PRIVATE_RECEIPT_PIN')
        self.release=json.loads(path.read_bytes())
        require(self.release['status']=='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
            and self.release['contract']==CONTRACT and self.release['dataset_id']==DATASET_ID
            and self.release['consumer_released'] is False
            and self.release['source_proof_verified'] is False,'A1_BENCH_NOT_PUBLIC_AUTHORITY')
        self.snapshot_id='PRIVATE_A1_UNPUBLISHED_'+expected_sha256
        self.output_schema=schema(self.release['numeric_profile'])
        self.index=_path(self.root,self.release['index']['path'])
        require(self.index.stat().st_size==self.release['index']['bytes']<=256*MIB
            and sha(self.index)==self.release['index']['sha256'],'A1_BENCH_PUBLIC_INDEX_PIN')
        self.signature=self._signature()


def cpu():
    used=resource.getrusage(resource.RUSAGE_SELF)
    return used.ru_utime+used.ru_stime


def benchmark(root,relative,pin,*,scratch,guard,charge,max_pages=32,interrupts=None,
              reader_factory=PrivateA1Harness):
    """Dense/sparse 5m,1h,24h SQL count + exact bounded cursor sample.

    SHA every selected canonical shard, no cache drop. Count only projected
    columns; materialize at most1024 exact rows per query, never the whole day.
    Device/logical process IO and cgroup peak are supplied separately by caller.
    A conservative64MiB source allowance is charged per public-reader page.
    """
    import duckdb
    require(type(max_pages) is int and 1<=max_pages<=32,'A1_BENCH_PAGE_CAP')
    root=Path(root);scratch=Path(scratch)
    require(scratch.resolve()==scratch and scratch.is_dir() and
        scratch.stat().st_dev==root.stat().st_dev,'A1_BENCH_VOLUME_SPILL')
    guard();reader=reader_factory(root,relative,pin)
    charge(3*reader.index.stat().st_size+2*_path(root,relative).stat().st_size)
    with closing(reader._db()) as index:
        dense=index.execute("SELECT id,instrument,first_ms,last_ms,rows FROM series WHERE kind='trades' "
            "AND instrument='ETH-USDT-SWAP' AND bar='' ORDER BY rows DESC LIMIT 1").fetchone()
        sparse=index.execute("SELECT id,instrument,first_ms,last_ms,rows FROM series WHERE kind='trades' "
            "AND instrument GLOB 'ETH-USD-*-*-?' AND bar='' AND rows>0 ORDER BY rows,instrument LIMIT 1").fetchone()
        require(dense is not None and sparse is not None and dense[4]>=1024,'A1_BENCH_DENSE_SPARSE_REAL_SERIES')
        output=[]
        with ExitStack() as stack:
            db=stack.enter_context(duckdb.connect(':memory:'))
            if interrupts is not None:stack.enter_context(interrupts.connection(db))
            db.execute('SET threads=2');db.execute("SET memory_limit='1GB'")
            db.execute("SET temp_directory='"+str(scratch).replace("'","''")+"'")
            db.execute("SET max_temp_directory_size='512MB'")
            for label,series in (('dense',dense),('sparse',sparse)):
                for span in (300000,3600000,86400000):
                    guard();sid,instrument,first,last,total=series
                    start=first//60000*60000;end=start+span
                    refs=index.execute('SELECT path,sha,bytes,rows FROM parts WHERE series_id=? '
                        'AND last_ms>=? AND first_ms<? ORDER BY first_ms,first_len,first_trade,first_event',
                        (sid,start,end)).fetchall()
                    require(0<len(refs)<=8192,'A1_BENCH_PRUNED_SHARD_CAP')
                    paths=[];before=[];source_bytes=0
                    for name,digest,length,rows in refs:
                        guard();require(0<length<=16*MIB and 0<rows<=4096,'A1_BENCH_SHARD_BOUNDS')
                        path=_path(root,name);stat=path.stat()
                        require(stat.st_size==length,'A1_BENCH_SHARD_SIZE')
                        charge(4*length);source_bytes+=length
                        require(sha(path)==digest,'A1_BENCH_SHARD_HASH')
                        paths.append(str(path));before.append((stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns))
                    begun=time.monotonic();cpu_start=cpu();timed_out=threading.Event()
                    def interrupt():timed_out.set();db.interrupt()
                    timer=threading.Timer(30,interrupt);timer.daemon=True;timer.start()
                    try:
                        where=' FROM read_parquet(?) WHERE event_ts_ms>=? AND event_ts_ms<?'
                        count=db.execute('SELECT count(*)'+where,[paths,start,end]).fetchone()[0]
                        expected=db.execute('SELECT *'+where+' ORDER BY event_ts_ms,length(coalesce(trade_id,\'0\')),'
                            'coalesce(trade_id,\'0\'),event_key LIMIT 1024',[paths,start,end]).fetch_arrow_table()
                        require(not timed_out.is_set(),'A1_BENCH_QUERY_WALL')
                    finally:timer.cancel();timer.join(timeout=1)
                    require(0<expected.num_rows<=1024 and count>=expected.num_rows
                        and expected.get_total_buffer_size()<=8*MIB,'A1_BENCH_SQL_MATERIALIZATION_CAP')
                    for path,stamp in zip(paths,before):
                        stat=Path(path).stat();require((stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns)==stamp,
                            'A1_BENCH_SQL_INPUT_CHANGED')
                    want=expected.to_pylist();got=[];cursor=None;pages=0;owned_peak=0;owned_rows_peak=0
                    resumed=False;page_seconds=[]
                    while len(got)<len(want):
                        guard();pages+=1;require(pages<=max_pages,'A1_BENCH_CURSOR_PAGE_CAP');charge(64*MIB)
                        wall=time.monotonic()
                        page=reader.page(kind='trades',instrument=instrument,start_ms=start,end_ms=end,
                            cursor=cursor,max_rows=min(512,len(want)-len(got)),max_bytes=MIB)
                        page_seconds.append(time.monotonic()-wall)
                        require(page['rows']>0 and page['rows']<=512 and page['bytes']<=MIB,
                            'A1_BENCH_READER_OWNED_BOUNDS')
                        got.extend(page['table'].to_pylist());owned_peak=max(owned_peak,page['bytes'])
                        owned_rows_peak=max(owned_rows_peak,page['rows']);next_cursor=page['cursor']
                        require(next_cursor is None or next_cursor!=cursor,'A1_BENCH_CURSOR_ADVANCES')
                        if cursor is not None:resumed=True
                        cursor=next_cursor
                        if cursor is None:break
                    require(got==want,'A1_BENCH_EXACT_SQL_CURSOR_AGREEMENT')
                    if label=='dense' and count>=1024:require(resumed,'A1_BENCH_DENSE_RESUME_ACTUALLY_TESTED')
                    output.append(dict(series_density=label,instrument=instrument,start_ms=start,end_ms=end,
                        span_ms=span,matching_rows=count,exact_rows_compared=len(got),cursor_pages=pages,
                        cursor_resume_tested=resumed,owned_rows_peak=owned_rows_peak,owned_bytes_peak=owned_peak,
                        page_seconds=page_seconds,wall_seconds=time.monotonic()-begun,cpu_seconds=cpu()-cpu_start,
                        selected_shards=len(refs),selected_compressed_bytes=source_bytes,
                        total_series_rows=total,pruning='EXACT_INSTRUMENT_AND_SHARD_TIME_METADATA_PLUS_PARQUET_PREDICATE',
                        cache_state='UNCONTROLLED_HOST_CACHE_AFTER_AUDIT_NOT_COLD'))
        require(reader._signature()==reader.signature,'A1_BENCH_INDEX_UNCHANGED')
    return dict(status='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION',queries=output,
        process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_peak_source='CALLER_REQUIRED_NOT_FABRICATED',raw_deleted=0,network_requests=0,
        consumer_released=False,accepted_manifest_fabricated=False)
