"""Combined private A1 candidate; NOT imported by any worker/controller.

Original pipeline stays an independent oracle. Keep its source/hash/row,
prefix/revision/unit/dedupe semantics while combining bounded transactions,
prepared incoming and native Arrow finalization. Native qualification and
all-stage resource/wall fit MUST precede any real successor activation.
"""
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path,PurePosixPath
import time

from collectors.okx.history_snapshot import safe
from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE,schema
from collectors.okx.nonbook_acceptance import CONTRACT,DATASET_ID
from collectors.okx.nonbook_input import groups,layout
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from tools.okx_overnight.a1_arrow_finalize import finalize
from tools.okx_overnight.a1_digest_measurement import PreparedIncoming
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.a1_pipeline import allocated_bytes
from tools.okx_overnight.a1_prepared_exact import prepared_checker
from tools.okx_overnight.a1_stage_profile import StageProfile,TimedStream
from tools.okx_overnight.a1_transaction_batch import TransactionBatch

MIB=1024**2


class Incoming(PreparedIncoming):
    """Explicit source choice; parent still checks EVERY row and all columns."""
    def __init__(self,report,*,prepared_exact):
        require(type(prepared_exact) is bool,'A1_BATCH_EXPLICIT_CHECKER_CHOICE')
        super().__init__(report)
        if prepared_exact:self.check=prepared_checker(report)


def append_bounded(writer,table):
    """Added digest columns must not push staging beyond8MiB/group.

    A rare large checked group splits natively, preserving ordinals/values.
    Prefix authentication happens on the ORIGINAL group BEFORE this function.
    No growing buffer or whole-row Python reconstruction is introduced.
    """
    import pyarrow as pa
    if table.num_rows<=65536 and table.get_total_buffer_size()<=8*MIB:
        writer.append(table);return
    start=0
    while start<table.num_rows:
        count=min(65536,table.num_rows-start)
        while True:
            piece=table.take(pa.array(range(start,start+count),type=pa.int32()))
            if piece.get_total_buffer_size()<=8*MIB:break
            require(count>1,'A1_BATCH_SINGLE_STAGING_ROW_CAP');count=max(1,count//2)
        writer.append(piece);start+=count


def build(artifacts,output,*,prefix,guard,prepared_exact=False,expected=(),
          read_cap=8*1024**3,temp_cap=8*1024**3,payload_cap=8*1024**3,
          index_cap=256*MIB,max_rows=100000000,max_parts=100000,
          measurement_parts=None,interrupts=None,recovery=None):
    """Same private-only A1 contract; no publication/source-proof authority.

    A measurement requires exact1..16 complete physical part selectors and
    <=131072rows. Whole parts are not silently clipped to old row-group samples.
    Original receipts stay immutable. Full mode and any recovery still require
    a separately qualified caller's prefix/fit/profile/source proof and caps.
    """
    require(type(prepared_exact) is bool and callable(guard)
        and all(type(n) is int and n>0 for n in (read_cap,temp_cap,payload_cap,index_cap,max_rows,max_parts))
        and index_cap<=256*MIB and temp_cap>=MIB and payload_cap>index_cap+8*MIB,
        'A1_BATCH_FINITE_CAPS')
    sample=measurement_parts is not None
    require(recovery is None or not sample,'A1_RECOVERY_NOT_MEASUREMENT')
    require(not sample or (type(measurement_parts) is set and 1<=len(measurement_parts)<=16
        and all(type(key) is tuple and len(key)==2 for key in measurement_parts)),
        'A1_BATCH_EXACT_WHOLE_PART_SELECTORS')
    require(type(prefix) is str and prefix==str(PurePosixPath(prefix))
        and not PurePosixPath(prefix).is_absolute() and '..' not in PurePosixPath(prefix).parts
        and '\\' not in prefix and prefix not in ('','.','..'),'A1_PUBLIC_RELATIVE_PREFIX')
    target=Path(output)
    require(not target.exists() and target.resolve()==target.absolute(),'A1_NEW_PHYSICAL_SHADOW')
    import duckdb
    import pyarrow.parquet as pq
    profile=StageProfile()
    used=source_rows=source_parts=artifact_count=source_part_read_bytes=temp_peak=0
    selected=set();physical_inputs=set();expected_by_key={}
    read_start=process_io()['rchar'];cpu_start=time.process_time();wall_start=time.monotonic()
    for interval in expected:
        require(interval['kind'] in {'bars','mark','index'} and interval['bar']=='1m'
            and type(interval['start_ms']) is int and type(interval['end_ms']) is int
            and 0<=interval['start_ms']<interval['end_ms']
            and interval['start_ms']%60000==interval['end_ms']%60000==0,'A1_EXPECTED_CADENCE')
        key=(interval['kind'],interval['instrument'],interval['bar']);own=expected_by_key.setdefault(key,[])
        require(len(own)<4096 and all(interval['end_ms']<=prior['start_ms'] or
            interval['start_ms']>=prior['end_ms'] for prior in own),'A1_DISJOINT_INTERVALS')
        own.append(dict(interval,observed=0))
    guard();target.mkdir(parents=True);scratch=target/'_scratch';scratch.mkdir()
    spill=scratch/'spill';spill.mkdir();destination=target/prefix;destination.mkdir(parents=True)

    def charge(count):
        nonlocal used
        require(type(count) is int and count>=0,'A1_BATCH_INTEGER_READ_CHARGE')
        used+=count;require(max(used,process_io()['rchar']-read_start)<=read_cap,'A1_LOGICAL_READ_CAP');guard()

    def budget(reserve=0):
        nonlocal temp_peak
        guard();size=allocated_bytes(scratch);temp_peak=max(temp_peak,size)
        require(size+reserve<=temp_cap,'A1_TEMP_CAP')

    def sql_text(value):return "'"+str(value).replace("'","''")+"'"
    def signature(path):
        st=path.stat();return st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns

    with ExitStack() as stack:
        with profile.stage('prefix_authentication'):
            if recovery is not None:recovery.prepare(scratch)
        db=stack.enter_context(duckdb.connect(str(scratch/'reconciliation.duckdb')))
        if interrupts is not None:stack.enter_context(interrupts.connection(db))
        db.execute('SET threads=2');db.execute("SET memory_limit='1GB'")
        db.execute('SET temp_directory='+sql_text(spill))
        db.execute('SET max_temp_directory_size='+sql_text(str(temp_cap//2)+'B'))
        with profile.stage('prefix_authentication'):
            if recovery is not None:recovery.open(db,stack,interrupts)
        with TransactionBatch(db,guard=guard,created=recovery is not None) as writer:
            for artifact in artifacts:
                artifact_count+=1;require(artifact_count<=8192,'A1_ARTIFACT_CAP')
                root=Path(artifact['root'])
                require(root.is_absolute() and root.resolve()==root and root.is_dir(),'A1_ARTIFACT_PHYSICAL')
                with profile.stage('input_verification'):
                    receipt=safe(root,'candidate.json');require(0<receipt.stat().st_size<=4*MIB,'A1_RECEIPT_CAP')
                    charge(2*receipt.stat().st_size);raw=receipt.read_bytes()
                    require(hashlib.sha256(raw).hexdigest()==artifact['report_sha256'],'A1_RECEIPT_PIN')
                    report=json.loads(raw);incoming=Incoming(report,prepared_exact=prepared_exact)
                source_profile=report.get('numeric_profile',LEGACY_NUMERIC_PROFILE);count=0
                for ref in report['parts']:
                    identity=(artifact['report_sha256'],ref['path'])
                    if sample and identity not in measurement_parts:continue
                    physical=(str(root),*identity)
                    require(physical not in physical_inputs,'A1_DUPLICATE_INPUT_PART_REFERENCE')
                    physical_inputs.add(physical);selected.add(identity);source_parts+=1
                    require(source_parts<=max_parts,'A1_PART_COUNT_CAP');budget(32*MIB)
                    with profile.stage('input_verification'):
                        path=safe(root,ref['path']);before=signature(path);size=before[2]
                        require(0<size<=16*MIB and size==ref['bytes'],'A1_PART_SIZE');charge(3*size)
                        source_part_read_bytes+=3*size
                        require(sha(path)==ref['sha256'],'A1_PART_HASH')
                        part=pq.ParquetFile(path)
                    with part:
                        stream=iter(groups(report,part,ref,numeric_profile=source_profile))
                        while True:
                            with profile.stage('input_verification'):
                                try:table=next(stream)
                                except StopIteration:break
                                charge(table.get_total_buffer_size())
                            require(source_rows+table.num_rows<=max_rows and
                                (not sample or source_rows+table.num_rows<=131072),'A1_ROW_CAP')
                            with profile.stage('normalization'):
                                promoted=incoming(table,source_rows,guard)
                            with profile.stage('prefix_authentication'):
                                retained=recovery is not None and recovery.consume(db,promoted,source_rows)
                            if not retained:
                                with profile.stage('staging_append'):append_bounded(writer,promoted)
                            source_rows+=table.num_rows;count+=table.num_rows
                            del promoted,table;budget()
                    with profile.stage('input_verification'):
                        require(before==signature(path),'A1_SOURCE_CHANGED')
                require(sample or count==report[layout(report)[2]],'A1_AUTHENTIC_FILE_ROW_COUNT')
                with profile.stage('input_verification'):
                    require(sha(receipt)==artifact['report_sha256'],'A1_RECEIPT_CHANGED')
            require(writer.created and source_rows>0 and (not sample or selected==measurement_parts),
                'A1_EXACT_INPUT_SELECTION')
            with profile.stage('prefix_authentication'):
                if recovery is not None:recovery.finish()
            with profile.stage('staging_append'):writer.flush()
        with profile.stage('staging_append'):db.execute('CHECKPOINT');budget()
        ingest_cpu=time.process_time()-cpu_start;ingest_reads=max(used,process_io()['rchar']-read_start)
        charge(allocated_bytes(scratch))
        with profile.stage('reconciliation_checks'):
            require(db.execute("SELECT 1 FROM events GROUP BY series_kind,instrument,coalesce(bar,''),event_key "
                'HAVING count(DISTINCT _market_digest)>1 LIMIT 1').fetchone() is None,
                'A1_CONFLICTING_REVISION_REQUIRES_POLICY')
            require(db.execute("SELECT 1 FROM events GROUP BY series_kind,instrument,coalesce(bar,'') "
                "HAVING count(DISTINCT coalesce(native_quantity_unit,'NO_QUANTITY_FIELD'))>1 LIMIT 1").fetchone() is None,
                'A1_NATIVE_UNIT_REVISION')
        remaining=temp_cap-allocated_bytes(scratch)-8*MIB
        require(remaining>0,'A1_SORT_RESERVE');db.execute('SET max_temp_directory_size='+sql_text(str(remaining)+'B'))
        quoted=','.join('"'+name+'"' for name in schema(NONBOOK_NUMERIC_PROFILE).names)
        with profile.stage('reconciliation_sort'):
            stream=db.execute('SELECT '+quoted+" FROM events QUALIFY row_number() OVER "
                "(PARTITION BY series_kind,instrument,coalesce(bar,''),event_key ORDER BY _ingest_ordinal)=1 "
                "ORDER BY series_kind,instrument,coalesce(bar,''),event_ts_ms,_trade_len,_trade_digits,event_key")
        with profile.stage('canonical_write_readback'):
            result=finalize(TimedStream(stream,profile),destination,prefix=prefix,expected=expected_by_key,
                guard=guard,charge=charge,budget=budget,index_cap=index_cap,
                payload_cap=payload_cap,max_parts=max_parts)
    used=max(used,process_io()['rchar']-read_start);require(used<=read_cap,'A1_LOGICAL_READ_CAP')
    index=destination/'index.sqlite'
    result.update(status='MEASUREMENT_ONLY_NOT_ACCEPTANCE' if sample else 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE',
        contract=CONTRACT,dataset_id=DATASET_ID,index=dict(path=f'{prefix}/index.sqlite',sha256=sha(index),bytes=index.stat().st_size),
        source_rows=source_rows,source_parts=source_parts,artifacts=artifact_count,
        same_value_duplicates=source_rows-result['rows'],conflicting_revisions=0,
        raw_deleted=0,network_requests=0,read_charged_bytes=used,source_part_read_bytes=source_part_read_bytes,
        ingest_cpu_seconds=ingest_cpu,finalize_cpu_seconds=max(0,time.process_time()-cpu_start-ingest_cpu),
        ingest_read_bytes=ingest_reads,finalize_read_bytes=max(0,used-ingest_reads),
        recovered_prefix_rows=0 if recovery is None else recovery.count,temp_peak_bytes=temp_peak,
        public_index_granularity='ONE_RECORD_PER_SORTED_SHARD_NOT_PER_EVENT',numeric_profile=NONBOOK_NUMERIC_PROFILE,
        pipeline='A1_BATCHED_CHECKED_ARROW_DUCKDB_NATIVE_FINALIZER_CANDIDATE',
        prepared_exact_checker=prepared_exact,transaction_commits=writer.commits,
        transaction_checkpoint_is_source_proof=False,stage_measurements=profile.report(),
        observed_pipeline_wall_seconds=time.monotonic()-wall_start,
        stage_timing='EXCLUSIVE;SORT_INCLUDES_DEFERRED_NATIVE_ARROW_PULLS;NO_CPU_CAP_DIVISOR',
        benchmark_measured=False,controller_settlement_measured=False,
        quality=['MODELED_KNOWN_TIME_NOT_OBSERVED_PUBLICATION','NATIVE_UNITS_NO_HISTORICAL_FACTOR_CONVERSION',
            'NO_IMPLIED_TRADE_MINUTE_CONTINUITY','SOURCE_OVERLAP_AND_COMPLETE_INVENTORY_PROOF_REQUIRED'])
    atomic_json(destination/('measurement.json' if sample else 'candidate.json'),result)
    sync_dir(destination);guard()
    return result
