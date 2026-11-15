"""Exact prepared incoming batches and bounded paired whole-part measurement.

No A1 pipeline integration/DB/capture/publication. Original exact_checker runs
on EVERY row; original incoming() is the independent full-table oracle.
"""
import json
from pathlib import Path
import time

from collectors.okx.history_snapshot import safe
from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE
from collectors.okx.nonbook_input import groups
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_exact import exact_checker
from tools.okx_overnight.a1_normalization import incoming as reference
from tools.okx_overnight.a1_pipeline import promote_checked_table
from tools.okx_overnight.a1_prepared_digest import PreparedMarketDigest

MIB=1024**2


class PreparedIncoming:
    def __init__(self,report):
        self.check=exact_checker(report)
        self.numeric_profile=report.get('numeric_profile',LEGACY_NUMERIC_PROFILE)
        self.digest=None

    def __call__(self,table,ordinal,guard):
        import pyarrow as pa
        require(type(ordinal) is int and ordinal>=0,'M2_EXACT_START_ORDINAL')
        require(0<table.num_rows<=65536 and table.get_total_buffer_size()<=8*MIB,
            'M2_BOUNDED_INPUT_GROUP')
        promoted=promote_checked_table(table,self.numeric_profile)
        values=table.to_pylist();digests=[];digits=[]
        for number,row in enumerate(values):
            if number%256==0:guard()
            self.check(row)
            if self.digest is None:self.digest=PreparedMarketDigest(row)
            digests.append(self.digest(row));digits.append(str(int(row['trade_id'] or '0')))
        for key,array in (
            ('_market_digest',pa.array(digests,pa.string())),
            ('_ingest_ordinal',pa.array(range(ordinal,ordinal+len(values)),pa.int64())),
            ('_trade_digits',pa.array(digits,pa.string())),
            ('_trade_len',pa.array([len(value) for value in digits],pa.int32()))):
            promoted=promoted.append_column(key,array)
        return promoted


def identity(path):
    info=Path(path).stat(follow_symlinks=False)
    return [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]


def measure(item,*,guard,charge):
    """Read one exact whole part, compare every output column, emit metadata."""
    import pyarrow.parquet as pq
    root=Path(item['artifact']['root']);ref=item['part']
    require(root.is_absolute() and root.resolve()==root,'M2_PHYSICAL_INPUT_ROOT')
    receipt=safe(root,'candidate.json')
    require(0<receipt.stat().st_size<=4*MIB,'M2_RECEIPT_BOUND')
    charge(3*receipt.stat().st_size)
    require(sha(receipt)==item['artifact']['report_sha256'],'M2_RECEIPT_HASH')
    report=json.loads(receipt.read_bytes())
    matches=[part for part in report['parts'] if part['path']==ref['path']]
    require(len(matches)==1 and all(matches[0][key]==ref[key]
        for key in ('path','sha256','bytes','rows')),'M2_EXACT_WHOLE_PART')
    path=safe(root,ref['path']);before=identity(path)
    require(0<ref['rows']<=65536 and 0<before[2]==ref['bytes']<=16*MIB,
        'M2_PART_BOUNDS')
    charge(3*before[2]);guard()
    require(sha(path)==ref['sha256'],'M2_PART_HASH')
    compiled=PreparedIncoming(report);rows=batches=0
    timing={name:dict(cpu_seconds=0.0,wall_seconds=0.0) for name in ('reference','prepared')}
    start=time.monotonic()
    with pq.ParquetFile(path) as part:
        # Resolve bounds from the whole pinned receipt, not a compact selector.
        # Never synthesize metadata or weaken decoder row/byte/footer checks.
        for table in groups(report,part,matches[0],numeric_profile=compiled.numeric_profile):
            guard();charge(3*table.get_total_buffer_size())
            output={}
            # Alternate order to avoid treating first-pass cache advantage as
            # a real speedup. File decode is shared/excluded from these times.
            order=('reference','prepared') if batches%2==0 else ('prepared','reference')
            for name in order:
                cpu=time.process_time();wall=time.monotonic()
                output[name]=(reference(table,report,rows,guard) if name=='reference'
                              else compiled(table,rows,guard))
                timing[name]['cpu_seconds']+=time.process_time()-cpu
                timing[name]['wall_seconds']+=time.monotonic()-wall
            require(output['reference'].equals(output['prepared'],check_metadata=True),
                'M2_ALL_FIELDS_DIGEST_ORDINAL_PREPARATION_EQUAL')
            rows+=table.num_rows;batches+=1
            del output,table
    require(rows==ref['rows'] and identity(path)==before
        and sha(receipt)==item['artifact']['report_sha256'],'M2_WHOLE_PART_FINAL_PINS')
    return dict(status='PAIRED_WHOLE_PART_INCOMING_PARITY_NOT_ACCEPTANCE',
        rows=rows,batches=batches,wall_seconds=time.monotonic()-start,timing=timing,
        report_sha256=item['artifact']['report_sha256'],part=dict(ref),
        physical_identity=before,all_output_columns_compared=True,
        original_exact_checker_on_every_row=True,source_accepted=False,
        db_opened=False,payload_written=False)
