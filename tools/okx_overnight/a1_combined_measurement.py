"""Paired WHOLE-part pipeline oracle; fresh private DBs, never retained DBs.

Every source row still checked, all staging columns and canonical rows match.
No clipped receipt, manufactured source proof, full-history or release claim.
Native qualification and ordinary slot required before calling this module.
"""
from contextlib import closing
import hashlib
from itertools import zip_longest
import json
from pathlib import Path
import sqlite3
import time

from collectors.okx.history_snapshot import safe
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_acceptance import CONTRACT,DATASET_ID
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from loaders.okx_nonbook_schema import schema
from tools.okx_overnight.a1_benchmark import PrivateA1Harness,benchmark
from tools.okx_overnight.a1_batched_pipeline import build as combined
from tools.okx_overnight.a1_pipeline import build as reference
from tools.okx_overnight.a1_digest_measurement import identity
from tools.okx_overnight.a1_meter import process_io

MIB=1024**2


def descriptor(root,result):
    path=safe(root,result['index']['path'])
    require(path.stat().st_size==result['index']['bytes'] and sha(path)==result['index']['sha256'],
        'M3_PRIVATE_INDEX_PIN')
    return path


def rows(root,result,*,guard,charge):
    """One canonical batch, never a complete whole-part/history Python list."""
    import pyarrow.parquet as pq
    with closing(sqlite3.connect(descriptor(root,result).as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        for relative,pin,length,count in db.execute('SELECT path,sha,bytes,rows FROM parts '
                'ORDER BY series_id,first_ms,first_len,first_trade,first_event'):
            guard();path=safe(root,relative);charge(2*length)
            require(path.stat().st_size==length and sha(path)==pin,'M3_CANONICAL_SHA')
            seen=0
            with pq.ParquetFile(path) as part:
                for batch in part.iter_batches(batch_size=256,use_threads=False):
                    require(batch.num_rows<=256 and batch.get_total_buffer_size()<=8*MIB,'M3_BOUNDED_COMPARE_BATCH')
                    charge(batch.get_total_buffer_size());guard()
                    for row in batch.to_pylist():seen+=1;yield row
            require(seen==count,'M3_CANONICAL_COMPARE_ROW_COUNT')


def compare(left_root,left,right_root,right,*,guard,charge):
    """All original staging columns AND all final values; fail on extra rows."""
    import duckdb
    sentinel=object();count=0
    with closing(rows(left_root,left,guard=guard,charge=charge)) as a, \
            closing(rows(right_root,right,guard=guard,charge=charge)) as b:
        for one,two in zip_longest(a,b,fillvalue=sentinel):
            if count%256==0:guard()
            require(one is not sentinel and two is not sentinel and one==two,'M3_ALL_CANONICAL_FIELDS_EQUAL')
            count+=1
    require(count==left['rows']==right['rows'],'M3_CANONICAL_DENOMINATOR')
    db_paths=[root/'_scratch/reconciliation.duckdb' for root in (left_root,right_root)]
    for path in db_paths:
        require(path.resolve()==path and path.is_file(),'M3_ONLY_NEW_PHYSICAL_MEASUREMENT_DB')
        charge(2*path.stat().st_size)
    with duckdb.connect(str(db_paths[0]),read_only=True) as a,duckdb.connect(str(db_paths[1]),read_only=True) as b:
        a.execute('SET threads=2');b.execute('SET threads=2')
        a.execute("SET memory_limit='128MB'");b.execute("SET memory_limit='128MB'")
        require(a.execute('DESCRIBE events').fetchall()==b.execute('DESCRIBE events').fetchall(),
            'M3_ALL_STAGING_SCHEMA_EQUAL')
        a.execute('SELECT * FROM events ORDER BY _ingest_ordinal')
        b.execute('SELECT * FROM events ORDER BY _ingest_ordinal');staged=0
        while True:
            guard();one=a.fetchmany(256);two=b.fetchmany(256)
            require(one==two,'M3_ALL_STAGING_FIELDS_DIGEST_ORDINAL_EQUAL')
            if not one:break
            staged+=len(one)
    require(staged==left['source_rows']==right['source_rows'],'M3_ALL_STAGING_ROW_COUNT')
    return dict(canonical_rows=count,staging_rows=staged,all_canonical_fields_compared=True,
        all_staging_fields_digest_ordinal_compared=True)


def measure(item,*,guard,charge,output):
    root=Path(item['artifact']['root']);ref=item['part'];receipt=safe(root,'candidate.json')
    charge(3*receipt.stat().st_size)
    require(sha(receipt)==item['artifact']['report_sha256'],'M3_ORIGINAL_RECEIPT_PIN')
    report=json.loads(receipt.read_bytes())
    matches=[part for part in report['parts'] if part['path']==ref['path']]
    require(len(matches)==1 and all(matches[0][k]==ref[k] for k in ('path','sha256','bytes','rows')),
        'M3_AUTHENTIC_WHOLE_PART')
    source=safe(root,ref['path']);before=identity(source);output=Path(output)
    require(not output.exists() and output.resolve()==output.absolute(),'M3_NEW_PRIVATE_MEASUREMENT_ROOT')
    output.mkdir(parents=True)
    selector={(item['artifact']['report_sha256'],ref['path'])};results={};comparisons={}
    for label in ('reference','batched_original_checker','batched_prepared_checker'):
        target=output/label;start=time.monotonic();cpu=time.process_time();reads=process_io()['rchar']
        kwargs=dict(prefix='r',guard=guard,measurement_parts=selector,read_cap=1024**3,
            temp_cap=256*MIB,payload_cap=64*MIB,index_cap=4*MIB,max_rows=65536,max_parts=2048)
        result=(reference([item['artifact']],target,**kwargs) if label=='reference' else
            combined([item['artifact']],target,prepared_exact=label.endswith('prepared_checker'),**kwargs))
        elapsed=dict(wall_seconds=time.monotonic()-start,cpu_seconds=time.process_time()-cpu,
            rchar_bytes=process_io()['rchar']-reads)
        # Debit logical AND decoded reads reported by each pipeline, not just
        # its compressed files. Global guard also meters actual process rchar.
        charge(result['read_charged_bytes'])
        require(result['source_rows']==ref['rows'] and result['status']=='MEASUREMENT_ONLY_NOT_ACCEPTANCE'
            and result['source_proof_verified'] is result['consumer_released'] is False
            and not (target/'r/candidate.json').exists(),'M3_WHOLE_PART_NEVER_ACCEPTANCE')
        results[label]=dict(result=result,measurement=elapsed)
        if label!='reference':
            comparisons[label]=compare(output/'reference',results['reference']['result'],target,result,
                guard=guard,charge=charge)
    require(identity(source)==before and sha(receipt)==item['artifact']['report_sha256'],
        'M3_FINAL_ORIGINAL_SOURCE_IDENTITY')
    return dict(status='WHOLE_PART_COMBINED_PIPELINE_PARITY_NOT_ACCEPTANCE',rows=ref['rows'],
        part=dict(ref),report_sha256=item['artifact']['report_sha256'],physical_identity=before,
        variants=results,comparisons=comparisons,data_accepted=False,consumer_released=False,
        original_db_access=False,measurement_databases_created=True,measurement_source_receipt_unchanged=True)


class PartialA1Harness(PrivateA1Harness):
    """Explicit partial-measurement view over the SAME bounded reader methods.

    Never relabel measurement as a full acceptance candidate, instantiate the
    public endpoint, forge an accepted manifest or modify any input receipt.
    """
    def __init__(self,root,relative,pin):
        self.root=Path(root)
        require(self.root.is_absolute() and self.root.resolve()==self.root,'M3_BENCH_PHYSICAL_ROOT')
        path=safe(self.root,relative)
        require(path.stat().st_size<=MIB and sha(path)==pin,'M3_BENCH_PARTIAL_RECEIPT_PIN')
        self.release=json.loads(path.read_bytes())
        require(self.release['status']=='MEASUREMENT_ONLY_NOT_ACCEPTANCE'
            and self.release['contract']==CONTRACT and self.release['dataset_id']==DATASET_ID
            and self.release['numeric_profile']==NONBOOK_NUMERIC_PROFILE
            and self.release['source_proof_verified'] is self.release['consumer_released'] is False,
            'M3_PARTIAL_BENCH_NOT_ACCEPTANCE')
        self.snapshot_id='PRIVATE_WHOLE_PART_MEASUREMENT_'+pin
        self.output_schema=schema(self.release['numeric_profile'])
        self.index=descriptor(self.root,self.release);self.signature=self._signature()


def measure_joint(items,*,guard,charge,output):
    """Eight WHOLE parts for a private dense/sparse cursor benchmark only."""
    artifacts=[];selectors=set();seen=set()
    for item in items:
        artifact=item['artifact'];key=(str(artifact['root']),artifact['report_sha256'])
        if key not in seen:artifacts.append(artifact);seen.add(key)
        selectors.add((artifact['report_sha256'],item['part']['path']))
    output=Path(output);start=time.monotonic();cpu=time.process_time()
    result=combined(artifacts,output,prefix='r',guard=guard,prepared_exact=True,
        measurement_parts=selectors,read_cap=1024**3,temp_cap=256*MIB,payload_cap=64*MIB,
        index_cap=4*MIB,max_rows=131072,max_parts=2048)
    charge(result['read_charged_bytes'])
    require(result['source_rows']==sum(item['part']['rows'] for item in items),
        'M3_JOINT_WHOLE_PART_DENOMINATOR')
    scratch=output/'_scratch/query';scratch.mkdir()
    query=benchmark(output,'r/measurement.json',sha(output/'r/measurement.json'),scratch=scratch,
        guard=guard,charge=charge,reader_factory=PartialA1Harness)
    require(len(query['queries'])==6 and not (output/'r/candidate.json').exists(),
        'M3_SIX_PARTIAL_QUERIES_NOT_FULL_CANDIDATE')
    return dict(status='JOINT_WHOLE_PART_CURSOR_BENCHMARK_NOT_ACCEPTANCE',pipeline=result,benchmark=query,
        wall_seconds=time.monotonic()-start,cpu_seconds=time.process_time()-cpu,
        original_db_access=False,source_history_complete=False,data_accepted=False,consumer_released=False,
        cache_state='UNCONTROLLED_AFTER_AUDIT_NOT_COLD',full_day_density_not_represented=True)
