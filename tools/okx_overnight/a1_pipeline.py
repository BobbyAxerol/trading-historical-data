"""Prepared A1 bounded DuckDB compactor; no CLI, capture, release or deletion.

Full native re-normalization uses the existing authoritative parser for EVERY
row. Prepare its immutable CSV profile once per artifact, then bulk-append each
bounded Arrow group instead of three SQLite point queries per event. DuckDB
sorts full exact rows on the approved volume, avoiding a two-page locator LRU
that can repeatedly reread interleaved option source parts.

UNDEPLOYED until matching real-codec fixtures PASS and clean248/A1 admission.
"""
from contextlib import closing,ExitStack
import json
import os
from pathlib import Path,PurePosixPath
import sqlite3
import time

from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE,schema
from collectors.okx.nonbook_acceptance import CONTRACT,DATASET_ID
from collectors.okx.nonbook_archive import BoundedSink,market_digest
from collectors.okx.nonbook_input import groups, layout
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from collectors.okx.history_snapshot import safe
from tools.okx_overnight.a1_exact import exact_checker
from tools.okx_overnight.a1_meter import process_io

MIB=1024**2
PUBLIC_DDL='''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA cache_size=-4096;
CREATE TABLE series(id INTEGER PRIMARY KEY,kind TEXT,instrument TEXT,bar TEXT,unit TEXT,
 rows INTEGER,first_ms INTEGER,last_ms INTEGER,max_gap_ms INTEGER,UNIQUE(kind,instrument,bar));
CREATE TABLE coverage(series_id INTEGER,start_ms INTEGER,end_ms INTEGER,expected INTEGER,observed INTEGER,missing INTEGER);
CREATE TABLE parts(series_id INTEGER,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER,
 first_ms INTEGER,first_len INTEGER,first_trade TEXT,first_event TEXT,
 last_ms INTEGER,last_len INTEGER,last_trade TEXT,last_event TEXT);
CREATE INDEX part_order ON parts(series_id,first_ms,first_len,first_trade,first_event);
'''


def allocated_bytes(root):
    total=0
    for directory,folders,files in os.walk(root,followlinks=False):
        require(not any((Path(directory)/name).is_symlink() for name in folders+files),'A1_TEMP_SYMLINK')
        total+=sum((Path(directory)/name).stat().st_size for name in files)
    return total


def promote_checked_table(table, source_profile):
    """Promote an already row-checked Arrow group without rebuilding Python rows.

    This does NOT replace exact_checker: build calls it for every original row
    before reaching here. V2 can share its original buffers. Legacy decimal18
    amounts use Arrow's safe decimal24 cast, which refuses overflow/truncation.
    Unknown profiles or metadata are never a permissive cast fallback.
    """
    require(source_profile in {LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE}
        and table.schema.equals(schema(source_profile), check_metadata=True),
        'A1_EXACT_PROMOTION_SOURCE_SCHEMA')
    if source_profile == NONBOOK_NUMERIC_PROFILE:
        return table
    return table.cast(schema(NONBOOK_NUMERIC_PROFILE), safe=True)


def build(artifacts,output,*,prefix,guard,expected=(),read_cap=8*1024**3,
          temp_cap=8*1024**3,payload_cap=8*1024**3,index_cap=256*MIB,
          max_rows=100000000,max_parts=100000,measurement_parts=None,interrupts=None,recovery=None):
    """Private-only full pipeline or explicitly labelled ≤16part pilot.

    measurement_parts is an exact set of (reportSHA,path), or (reportSHA,path,
    row_group) for a bounded batch-shard pilot. Never mix whole/group selectors
    for one part. Original receipts are NEVER rewritten for sampling.
    No measurement output gets candidate.json or an accepted/source-proof flag.
    Caller owns clean writer, immutable artifact list, phase accounting and
    source/overlap proof. This function cannot publish or activate itself.
    """
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    require(all(type(n) is int and n>0 for n in (read_cap,temp_cap,payload_cap,index_cap,max_rows,max_parts))
        and index_cap<=256*MIB and temp_cap>=MIB and payload_cap>index_cap+8*MIB,'A1_FINITE_PIPELINE_CAPS')
    sample=measurement_parts is not None
    require(recovery is None or not sample,'A1_RECOVERY_NOT_MEASUREMENT')
    require(not sample or (isinstance(measurement_parts,set) and 1<=len(measurement_parts)<=16),
        'A1_MEASUREMENT16_PARTS')
    require(not sample or all(isinstance(key,tuple) and len(key) in (2,3)
        and (len(key)==2 or type(key[2]) is int and key[2]>=0) for key in measurement_parts),
        'A1_MEASUREMENT_SELECTOR')
    require(isinstance(prefix,str) and prefix==str(PurePosixPath(prefix))
        and not PurePosixPath(prefix).is_absolute() and '..' not in PurePosixPath(prefix).parts
        and '\\' not in prefix and prefix not in ('','.','..'),'A1_PUBLIC_RELATIVE_PREFIX')
    target=Path(output)
    require(not target.exists() and target.resolve()==target.absolute(),'A1_NEW_PHYSICAL_SHADOW')
    guard();target.mkdir(parents=True);scratch=target/'_scratch';scratch.mkdir()
    spill=scratch/'spill';spill.mkdir();destination=target/prefix;destination.mkdir(parents=True)
    used=source_rows=source_parts=artifact_count=0;selected=set();physical_inputs=set();temp_peak=0
    source_part_read_bytes=0
    read_start=process_io()['rchar']
    cpu_start=time.process_time()
    # This ADDITIVE A1 engine targets V2. Legacy endpoint/default schemas are
    # untouched; every legacy input must promote losslessly or stop explicitly.
    column_names=schema(NONBOOK_NUMERIC_PROFILE).names
    quoted=','.join('"'+name+'"' for name in column_names)
    expected_by_key={}
    for interval in expected:
        require(interval['kind'] in {'bars','mark','index'} and interval['bar']=='1m'
            and type(interval['start_ms']) is int and type(interval['end_ms']) is int
            and 0<=interval['start_ms']<interval['end_ms']
            and interval['start_ms']%60000==interval['end_ms']%60000==0,'A1_EXPECTED_CADENCE')
        key=(interval['kind'],interval['instrument'],interval['bar'])
        own=expected_by_key.setdefault(key,[])
        require(len(own)<4096 and all(interval['end_ms']<=prior['start_ms'] or
            interval['start_ms']>=prior['end_ms'] for prior in own),'A1_DISJOINT_INTERVALS')
        own.append(dict(interval,observed=0))
    def charge(count):
        nonlocal used
        used+=count;require(max(used,process_io()['rchar']-read_start)<=read_cap,'A1_LOGICAL_READ_CAP');guard()
    def budget(reserve=0):
        nonlocal temp_peak
        guard();size=allocated_bytes(scratch);temp_peak=max(temp_peak,size)
        require(size+reserve<=temp_cap,'A1_TEMP_CAP')
    def sql_text(value):return "'"+str(value).replace("'","''")+"'"
    with ExitStack() as stack:
        if recovery is not None:recovery.prepare(scratch)
        db=stack.enter_context(duckdb.connect(str(scratch/'reconciliation.duckdb')))
        if interrupts is not None:stack.enter_context(interrupts.connection(db))
        db.execute('SET threads=2');db.execute("SET memory_limit='1GB'")
        db.execute('SET temp_directory='+sql_text(spill))
        db.execute('SET max_temp_directory_size='+sql_text(str(temp_cap//2)+'B'))
        created=recovery is not None
        if recovery is not None:recovery.open(db,stack,interrupts)
        for artifact in artifacts:
            artifact_count+=1;require(artifact_count<=8192,'A1_ARTIFACT_CAP')
            root=Path(artifact['root'])
            require(root.is_absolute() and root.resolve()==root and root.is_dir(),'A1_ARTIFACT_PHYSICAL')
            receipt=safe(root,'candidate.json');require(receipt.stat().st_size<=4*MIB,'A1_RECEIPT_CAP')
            charge(2*receipt.stat().st_size);raw=receipt.read_bytes()
            require(__import__('hashlib').sha256(raw).hexdigest()==artifact['report_sha256'],'A1_RECEIPT_PIN')
            report=json.loads(raw);check=exact_checker(report)
            source_profile=report.get('numeric_profile',LEGACY_NUMERIC_PROFILE)
            count=0
            for ref in report['parts']:
                identity=(artifact['report_sha256'],ref['path'])
                selectors=sorted((key for key in measurement_parts if key[:2]==identity),key=len) if sample else []
                if sample and not selectors:continue
                require(not sample or len(selectors)==1,'A1_AMBIGUOUS_PART_SELECTION')
                selector=selectors[0] if sample else identity
                selected_group=selector[2] if len(selector)==3 else None
                physical=(str(root),*identity)
                require(physical not in physical_inputs,'A1_DUPLICATE_INPUT_PART_REFERENCE')
                physical_inputs.add(physical);selected.add(selector)
                source_parts+=1;require(source_parts<=max_parts
                    and (not sample or source_parts<=len(measurement_parts)),'A1_PART_COUNT_CAP');budget(32*MIB)
                path=safe(root,ref['path']);size=path.stat().st_size
                require(0<size<=16*MIB and size==ref['bytes'],'A1_PART_SIZE');charge(3*size)
                source_part_read_bytes+=3*size
                before=tuple(getattr(path.stat(),key) for key in ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns'))
                require(sha(path)==ref['sha256'],'A1_PART_HASH')
                with pq.ParquetFile(path) as part:
                    for table in groups(report,part,ref,numeric_profile=source_profile,selected=selected_group):
                        values=table.to_pylist();digests=[]
                        for ordinal,row in enumerate(values):
                            if ordinal%256==0:guard()
                            check(row);digests.append(market_digest(row))
                        # All original rows were checked above. Reuse V2
                        # buffers, or safe-cast legacy amounts, before DuckDB.
                        promoted=promote_checked_table(table,source_profile)
                        promoted=promoted.append_column('_market_digest',pa.array(digests,pa.string()))
                        promoted=promoted.append_column('_ingest_ordinal',pa.array(range(source_rows,source_rows+len(values)),pa.int64()))
                        promoted=promoted.append_column('_trade_digits',pa.array([str(int(row['trade_id'] or '0')) for row in values],pa.string()))
                        promoted=promoted.append_column('_trade_len',pa.array([len(str(int(row['trade_id'] or '0'))) for row in values],pa.int32()))
                        retained=recovery is not None and recovery.consume(db,promoted,source_rows)
                        if not retained:
                            db.register('_incoming',promoted)
                            if not created:db.execute('CREATE TABLE events AS SELECT * FROM _incoming');created=True
                            else:db.execute('INSERT INTO events SELECT * FROM _incoming')
                            db.unregister('_incoming')
                        source_rows+=len(values);count+=len(values)
                        require(source_rows<=max_rows and (not sample or source_rows<=65536),'A1_ROW_CAP')
                        del promoted,values;budget()
                require(before==tuple(getattr(path.stat(),key) for key in
                    ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')),'A1_SOURCE_CHANGED')
            if not sample:
                require(count==report[layout(report)[2]],'A1_AUTHENTIC_FILE_ROW_COUNT')
            require(sha(receipt)==artifact['report_sha256'],'A1_RECEIPT_CHANGED')
        require(created and source_rows>0 and (not sample or selected==measurement_parts),'A1_EXACT_INPUT_SELECTION')
        if recovery is not None:recovery.finish()
        db.execute('CHECKPOINT');budget()
        ingest_cpu=time.process_time()-cpu_start
        ingest_reads=max(used,process_io()['rchar']-read_start)
        # Reserve one whole private DB read and meter actual syscall bytes
        # throughout. Do not invent a10-pass multiplier that inflates the fit
        # model; repeated SQL reads are captured by actual rchar/phase watchdog.
        # Device IO remains separately reported, never confused with cached IO.
        database_bytes=allocated_bytes(scratch);charge(database_bytes)
        require(db.execute('SELECT 1 FROM events GROUP BY series_kind,instrument,coalesce(bar,\'\'),event_key '
            'HAVING count(DISTINCT _market_digest)>1 LIMIT 1').fetchone() is None,
            'A1_CONFLICTING_REVISION_REQUIRES_POLICY')
        require(db.execute('SELECT 1 FROM events GROUP BY series_kind,instrument,coalesce(bar,\'\') '
            'HAVING count(DISTINCT coalesce(native_quantity_unit,\'NO_QUANTITY_FIELD\'))>1 LIMIT 1').fetchone() is None,
            'A1_NATIVE_UNIT_REVISION')
        # Sort spill plus durable DB must fit the SAME private-temp ceiling.
        remaining=temp_cap-allocated_bytes(scratch)-8*MIB
        require(remaining>0,'A1_SORT_RESERVE');db.execute('SET max_temp_directory_size='+sql_text(str(remaining)+'B'))
        stream=db.execute('SELECT '+quoted+' FROM events QUALIFY row_number() OVER '
            '(PARTITION BY series_kind,instrument,coalesce(bar,\'\'),event_key ORDER BY _ingest_ordinal)=1 '
            'ORDER BY series_kind,instrument,coalesce(bar,\'\'),event_ts_ms,_trade_len,_trade_digits,event_key')
        output_rows=parts=written=series_count=0;active=None;group=[];weight=0;stats=None;seen=set()
        final_profile=NONBOOK_NUMERIC_PROFILE
        output_schema=schema(final_profile)
        with closing(sqlite3.connect(destination/'index.sqlite')) as public:
            public.executescript(PUBLIC_DDL);public.execute(f'PRAGMA max_page_count={index_cap//4096}')
            def rowkey(row):
                trade=str(int(row['trade_id'] or '0'))
                return row['event_ts_ms'],len(trade),trade,row['event_key']
            def flush():
                nonlocal parts,written,weight
                if not group:return
                budget();parts+=1;require(parts<=max_parts,'A1_CANONICAL_PART_CAP')
                table=pa.Table.from_pylist(group,schema=output_schema)
                require(table.get_total_buffer_size()<=8*MIB,'A1_CANONICAL_ARROW_CAP')
                path=destination/f'part-{parts:08d}.parquet'
                with path.open('xb') as handle:
                    sink=BoundedSink(handle,min(16*MIB,payload_cap-index_cap-8*MIB-written))
                    pq.write_table(table,sink,compression='zstd',compression_level=6,row_group_size=4096,write_statistics=True)
                    sink.flush();os.fsync(handle.fileno())
                written+=path.stat().st_size;charge(2*path.stat().st_size)
                with pq.ParquetFile(path) as part:
                    require(part.read(use_threads=False).equals(table,check_metadata=True),'A1_EXACT_CANONICAL_READBACK')
                public.execute('INSERT INTO parts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (series_count,f'{prefix}/{path.name}',sha(path),path.stat().st_size,len(group),*rowkey(group[0]),*rowkey(group[-1])))
                group.clear();weight=0
            def finish_series():
                if active is None:return
                flush();public.execute('INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?)',
                    (series_count,*active,stats['unit'],stats['rows'],stats['first'],stats['last'],stats['gap']))
                for interval in expected_by_key.get(active,()):
                    total=(interval['end_ms']-interval['start_ms'])//60000
                    require(interval['observed']<=total,'A1_EXPECTED_MINUTES')
                    public.execute('INSERT INTO coverage VALUES (?,?,?,?,?,?)',(series_count,interval['start_ms'],
                        interval['end_ms'],total,interval['observed'],total-interval['observed']))
            previous=None
            while True:
                guard();batch=stream.fetchmany(1024)
                if not batch:break
                for values in batch:
                    row=dict(zip(column_names,values));key=(row['series_kind'],row['instrument'],row['bar'] or '')
                    if active!=key:
                        finish_series();series_count+=1;active=key;seen.add(key)
                        stats=dict(unit=row['native_quantity_unit'] or 'NO_QUANTITY_FIELD',rows=0,
                            first=row['event_ts_ms'],last=row['event_ts_ms'],gap=0);previous=None
                    current=rowkey(row);require(previous is None or current>previous,'A1_CANONICAL_ORDER')
                    previous=current;stamp=row['event_ts_ms']
                    stats['rows']+=1;stats['gap']=max(stats['gap'],stamp-stats['last']);stats['last']=stamp
                    for interval in expected_by_key.get(key,()):
                        if interval['start_ms']<=stamp<interval['end_ms']:
                            require(stamp%60000==0,'A1_EXPECTED_MINUTE_GRID');interval['observed']+=1
                    size=len(json.dumps(row,default=str).encode())*2+1024
                    require(size<=4*MIB,'A1_SINGLE_ROW_CAP')
                    if group and (len(group)==4096 or weight+size>4*MIB):flush()
                    group.append(row);weight+=size;output_rows+=1
                budget()
            finish_series();require(set(expected_by_key)<=seen,'A1_EXPECTED_SERIES_MISSING')
            public.commit();require(public.execute('PRAGMA integrity_check').fetchone()==('ok',),'A1_PUBLIC_INDEX_INTEGRITY')
        budget()
    used=max(used,process_io()['rchar']-read_start);require(used<=read_cap,'A1_LOGICAL_READ_CAP')
    index=destination/'index.sqlite'
    with index.open('rb') as handle:os.fsync(handle.fileno())
    require(index.stat().st_size<=index_cap and written+index.stat().st_size+8*MIB<=payload_cap,'A1_OUTPUT_METADATA_RESERVE')
    missing=sum((i['end_ms']-i['start_ms'])//60000-i['observed'] for intervals in expected_by_key.values() for i in intervals)
    report=dict(status='MEASUREMENT_ONLY_NOT_ACCEPTANCE' if sample else 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE',
        contract=CONTRACT,dataset_id=DATASET_ID,index=dict(path=f'{prefix}/index.sqlite',sha256=sha(index),bytes=index.stat().st_size),
        rows=output_rows,source_rows=source_rows,parts=parts,source_parts=source_parts,artifacts=artifact_count,
        same_value_duplicates=source_rows-output_rows,conflicting_revisions=0,gap_buckets=missing,
        expected_intervals=sum(len(x) for x in expected_by_key.values()),
        expected_intervals_complete=bool(expected_by_key) and missing==0,
        source_proof_verified=False,consumer_released=False,raw_deleted=0,network_requests=0,
        read_charged_bytes=used,source_part_read_bytes=source_part_read_bytes,
        ingest_cpu_seconds=ingest_cpu,finalize_cpu_seconds=max(0,time.process_time()-cpu_start-ingest_cpu),
        ingest_read_bytes=ingest_reads,finalize_read_bytes=max(0,used-ingest_reads),
        recovered_prefix_rows=0 if recovery is None else recovery.count,
        canonical_payload_bytes=written,temp_peak_bytes=temp_peak,
        public_index_granularity='ONE_RECORD_PER_SORTED_SHARD_NOT_PER_EVENT',numeric_profile=final_profile,
        pipeline='A1_EXACT_PYTHON_NORMALIZE_ARROW_REUSE_DUCKDB_SORT_V2',
        quality=['MODELED_KNOWN_TIME_NOT_OBSERVED_PUBLICATION','NATIVE_UNITS_NO_HISTORICAL_FACTOR_CONVERSION',
            'NO_IMPLIED_TRADE_MINUTE_CONTINUITY','SOURCE_OVERLAP_AND_COMPLETE_INVENTORY_PROOF_REQUIRED'])
    atomic_json(destination/('measurement.json' if sample else 'candidate.json'),report);sync_dir(destination);guard()
    return report
