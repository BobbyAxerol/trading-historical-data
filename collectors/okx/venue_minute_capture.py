"""Offline bounded V03 archive conversion; transport/authority stay in caller.

No GET, mutable source binding, raw deletion or canonical publication. One
immutable source archive -> one bounded multi-row-group Parquet candidate.
The receipt is committed only after ZIP CRC/EOF and exact Parquet readback.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat
import struct
import zipfile

from .catalog import QualificationError, exact_decimal
from .nonbook_archive import BoundedSink
from .nonbook_t1_capture import PROFILES
from .numeric_archive import atomic_json, sha, sync_dir
from .venue_bars import Instrument, MINUTE, require
from .venue_journal import encoded, schema as prior_schema
from .venue_minute_plan import (_file_interval, archive_native_amounts, minute_scope,
                               normalize_archive_minute)

MIB=1024**2


@dataclass(frozen=True)
class CaptureLimits:
    raw_bytes: int = 512*MIB
    expanded_bytes: int = 2*1024**3
    output_bytes: int = 2*1024**3
    ledger_bytes: int = 128*MIB
    records: int = 2000000
    line_bytes: int = 65536
    members: int = 32
    group_rows: int = 8192
    group_bytes: int = 8*MIB

    def validate(self):
        require(all(type(value) is int and value > 0 for value in self.__dict__.values()),
                'V03_POSITIVE_FINITE_FILE_LIMITS')
        require(self.raw_bytes <= 512*MIB and self.expanded_bytes <= 2*1024**3
                and self.output_bytes <= 2*1024**3 and self.ledger_bytes <= 128*MIB
                and self.records <= 2000000 and self.line_bytes <= 65536
                and self.members <= 32 and self.group_rows <= 65536
                and self.group_bytes <= 8*MIB and self.output_bytes > 2*self.ledger_bytes,
                'V03_FILE_LIMITS_WITHIN_EXECUTION_PACKET')
        return self


def minute_schema():
    old=prior_schema()
    return old.with_metadata({b'contract':b'hmd-okx-venue-private-minute-v1',
        b'precision':b'exact-decimal128-price18-amount24-no-rounding',
        b'consumer_release':b'false',b'interval':b'1m',
        b'universe_basis':b'explicit-ids-not-historical-PIT'})


def _zip_directory(path, limits):
    """Refuse huge/ZIP64 central directories BEFORE zipfile eager allocation."""
    size=path.stat().st_size
    require(22 <= size <= limits.raw_bytes, 'V03_COMPRESSED_FILE_CAP')
    with path.open('rb') as handle:
        handle.seek(max(0,size-65557));tail=handle.read(65557)
    index=tail.rfind(b'PK\x05\x06')
    require(index >= 0 and len(tail)-index >= 22, 'V03_ZIP_EOCD_REQUIRED')
    fields=struct.unpack('<4s4H2LH',tail[index:index+22])
    _,disk,central_disk,disk_entries,entries,central_bytes,central_offset,comment=fields
    require(disk == central_disk == 0 and disk_entries == entries
            and 0 < entries <= limits.members and entries != 65535
            and central_bytes <= 2*MIB and central_offset+central_bytes <= size
            and index+22+comment == len(tail), 'V03_BOUNDED_NON_ZIP64_DIRECTORY')


def _safe_member(info, limits):
    name=PurePosixPath(info.filename)
    require(not name.is_absolute() and info.filename and '\\' not in info.filename
            and '\x00' not in info.filename and '..' not in name.parts
            and not stat.S_ISLNK(info.external_attr >> 16)
            and not info.flag_bits & 1
            and info.compress_type in {zipfile.ZIP_STORED,zipfile.ZIP_DEFLATED}
            and info.file_size <= limits.expanded_bytes, 'V03_SAFE_ZIP_MEMBER')
    require(info.is_dir() or info.filename.lower().endswith('.csv'), 'V03_ONLY_EXPLICIT_CSV_MEMBERS')


def _check_generic(values, item, file_start, file_end, observed_ms):
    """Audit even unknown/unused delivery rows; never invent expiry metadata."""
    require(len(values)==len(PROFILES['2'].header) and all(isinstance(v,str) for v in values),
            'V03_CSV_ROW_WIDTH')
    row=dict(zip(PROFILES['2'].header,values));identity=row['instrument_name']
    kind,scope=item['inst_type'],item['scope']
    valid=identity==scope if kind=='SPOT' else identity==scope+'-SWAP' if kind=='SWAP' else bool(
        re.fullmatch(re.escape(scope)+r'-[0-9]{6}',identity))
    require(valid and kind in {'SPOT','SWAP','FUTURES'}, 'V03_ARCHIVE_FAMILY_ID')
    if kind=='FUTURES':
        import datetime as dt
        try:dt.datetime.strptime(identity.rsplit('-',1)[1],'%y%m%d')
        except ValueError:raise QualificationError('V03_ARCHIVE_DELIVERY_DATE') from None
    require(row['open_time'].isdigit() and len(row['open_time'])==13,
            'V03_ARCHIVE_MILLISECOND_TIME')
    stamp=int(row['open_time'])
    require(file_start<=stamp<file_end and stamp%MINUTE==0
            and stamp+MINUTE<=observed_ms and row['confirm']=='1', 'V03_CLOSED_FILE_MINUTE')
    o,h,l,c=[exact_decimal(row[k],positive=True) for k in ('open','high','low','close')]
    require(l<=min(o,c)<=max(o,c)<=h, 'V03_ARCHIVE_INVALID_OHLC')
    amounts=archive_native_amounts(row)
    require(min(amounts)>=0, 'V03_ARCHIVE_NEGATIVE_NATIVE_VOLUME')
    return identity,stamp


def _digest(row):
    def value(v):
        if isinstance(v,Decimal):
            text=format(v,'f')
            return text.rstrip('0').rstrip('.') if '.' in text else text
        return v
    return hashlib.sha256(encoded({k:value(row[k]) for k in (
        'symbol','time','open','high','low','close','volume_native','volume_ccy','quote_volume')})).digest()


def convert_archive(path, item, output, *, instruments, selections, observed_ms,
                    raw_sha256, guard, limits=CaptureLimits(), fault=lambda point:None):
    """Convert a budgeted, retained ZIP; caller owns GET/global resource ledger.

    ``item`` is an exact re-decoded module2 catalogue row plus ``aggregation``.
    ``selections`` contain explicit symbol/start_ms/end_ms gaps from plan_backfill.
    Unknown concrete delivery IDs are audited/retained in raw and reported, not
    converted using guessed expiry/listing/factor values. This is not acceptance.
    """
    limits.validate();guard()
    import pyarrow as pa
    import pyarrow.parquet as pq
    path,output=Path(path),Path(output)
    require(not path.is_symlink() and path.is_file() and not output.exists(),
            'V03_IMMUTABLE_INPUT_EXCLUSIVE_OUTPUT')
    require(type(observed_ms) is int and observed_ms>0 and item['module']=='2'
            and isinstance(raw_sha256,str) and re.fullmatch('[a-f0-9]{64}',raw_sha256)
            and isinstance(item['logical_file_key'],str)
            and re.fullmatch('[a-f0-9]{64}',item['logical_file_key']), 'V03_SOURCE_CONTEXT')
    _zip_directory(path,limits)
    require(sha(path)==raw_sha256, 'V03_SOURCE_HASH_BEFORE_DECODE')
    source_stat=path.stat()
    file_start,file_end=_file_interval(item)
    mapping={inst.inst_id:inst for inst in minute_scope(instruments)}
    require(isinstance(selections,(list,tuple)) and 0<len(selections)<=1024,
            'V03_EXPLICIT_BOUNDED_SELECTIONS')
    windows={}
    for selection in selections:
        symbol=selection['symbol'];start,end=selection['start_ms'],selection['end_ms']
        require(symbol in mapping and selection['inst_type']==mapping[symbol].inst_type
                and mapping[symbol].inst_type==item['inst_type']
                and (symbol if item['inst_type']=='SPOT' else
                     mapping[symbol].base+'-'+mapping[symbol].quote)==item['scope']
                and type(start) is int and type(end) is int and start%MINUTE==end%MINUTE==0
                and file_start<=start<end<=file_end,'V03_SELECTION_WITHIN_SOURCE_FILE')
        windows.setdefault(symbol,[]).append((start,end))
    require(len(windows)<=64,'V03_BOUNDED_PER_ID_SOURCE_PROOF')
    for intervals in windows.values():
        ordered=sorted(intervals)
        require(all(left[1]<=right[0] for left,right in zip(ordered,ordered[1:])),
                'V03_DISJOINT_SELECTION_WINDOWS')
    output.mkdir(mode=0o750)
    ledger_path=output/'ledger.sqlite'
    db=sqlite3.connect(ledger_path)
    db.execute('PRAGMA journal_mode=DELETE');db.execute('PRAGMA synchronous=FULL')
    db.execute('PRAGMA cache_size=-4096');db.execute('PRAGMA temp_store=FILE')
    db.execute('PRAGMA max_page_count='+str(limits.ledger_bytes//4096))
    db.execute('CREATE TABLE events(symbol TEXT,time INTEGER,digest BLOB,PRIMARY KEY(symbol,time)) WITHOUT ROWID')
    part=output/'part.parquet';partial=output/'part.partial'
    counts=dict(source_rows=0,selected_rows=0,duplicate_rows=0,unselected_rows=0,
                expanded_bytes=0,row_groups=0,peak_arrow_bytes=0)
    summaries={};unknown=set();buffers=[];writer=None;handle=None;sink=None;samples=[];sample_counts={}
    expected_groups=[];source_order=0
    schema=minute_schema()
    def flush(rows):
        nonlocal writer,handle,sink
        if not rows:return
        guard()
        table=pa.Table.from_pylist(rows,schema=schema)
        if table.get_total_buffer_size()>limits.group_bytes:
            require(len(rows)>1,'V03_SINGLE_ROW_ARROW_BYTE_CAP')
            middle=len(rows)//2;flush(rows[:middle]);flush(rows[middle:]);return
        if writer is None:
            handle=partial.open('xb')
            sink=BoundedSink(handle,limits.output_bytes-2*limits.ledger_bytes-MIB)
            writer=pq.ParquetWriter(sink,schema,compression='zstd',compression_level=6,
                                    write_statistics=True)
        writer.write_table(table,row_group_size=len(rows))
        expected_groups.append(_table_hash(table))
        counts['row_groups']+=1
        counts['peak_arrow_bytes']=max(counts['peak_arrow_bytes'],table.get_total_buffer_size())
        db.commit();guard()
    try:
        with zipfile.ZipFile(path) as archive:
            infos=archive.infolist()
            require(len(infos)<=limits.members and len({x.filename for x in infos})==len(infos),
                    'V03_DUPLICATE_OR_MANY_ZIP_MEMBERS')
            require(sum(x.file_size for x in infos)<=limits.expanded_bytes,'V03_DECLARED_EXPANDED_CAP')
            for info in infos:
                guard();_safe_member(info,limits)
                if info.is_dir():continue
                with archive.open(info) as source:
                    first=True
                    def lines():
                        nonlocal first
                        while True:
                            guard()
                            line=source.readline(limits.line_bytes+1)
                            if not line:return
                            counts['expanded_bytes']+=len(line)
                            require(len(line)<=limits.line_bytes
                                    and counts['expanded_bytes']<=limits.expanded_bytes,'V03_EXPANDED_LINE_CAP')
                            yield line.decode('utf-8-sig' if first else 'utf-8');first=False
                    reader=csv.reader(lines(),strict=True)
                    header=tuple(next(reader,()))
                    require(header==PROFILES['2'].header,'V03_SOURCE_SCHEMA_CHANGED')
                    for member_ordinal,values in enumerate(reader,1):
                        source_order+=1;counts['source_rows']+=1
                        require(counts['source_rows']<=limits.records,'V03_SOURCE_RECORD_CAP')
                        identity,stamp=_check_generic(values,item,file_start,file_end,observed_ms)
                        if identity not in mapping:
                            require(item['inst_type']=='FUTURES','V03_UNREVIEWED_CORE_ID')
                            unknown.add(identity);require(len(unknown)<=256,'V03_UNKNOWN_DELIVERY_ID_CAP')
                            counts['unselected_rows']+=1;continue
                        normalized=normalize_archive_minute(values,header,mapping[identity],
                            observed_ms=observed_ms,source_sha256=raw_sha256,
                            file_start_ms=file_start,file_end_ms=file_end)
                        if not any(a<=stamp<b for a,b in windows.get(identity,())):
                            counts['unselected_rows']+=1;continue
                        digest=_digest(normalized)
                        old=db.execute('SELECT digest FROM events WHERE symbol=? AND time=?',(identity,stamp)).fetchone()
                        if old:
                            require(old[0]==digest,'V03_SOURCE_CONFLICTING_DUPLICATE_RETAINED')
                            counts['duplicate_rows']+=1;continue
                        db.execute('INSERT INTO events VALUES(?,?,?)',(identity,stamp,digest))
                        normalized.update(series_kind='minute',raw_json=encoded(dict(
                            original=dict(zip(header,values)),member=info.filename,
                            member_row_ordinal=member_ordinal,source_row_ordinal=source_order,
                            logical_file_key=item['logical_file_key'])).decode())
                        if sample_counts.get(identity,0)<3:
                            require(len(samples)<256,'V03_OVERLAP_SAMPLE_CAP')
                            source_row=dict(zip(header,values))
                            samples.append(dict(symbol=identity,market=item['inst_type'],
                                native_candle=[source_row[key] for key in ('open_time','open','high','low',
                                    'close','vol','vol_ccy','vol_quote','confirm')],
                                base_volume=str(normalized['volume']),quote_volume=str(normalized['quote_volume'])))
                            sample_counts[identity]=sample_counts.get(identity,0)+1
                        buffers.append(normalized);counts['selected_rows']+=1
                        summary=summaries.setdefault(identity,dict(rows=0,min_ms=stamp,max_ms=stamp))
                        summary.update(rows=summary['rows']+1,min_ms=min(summary['min_ms'],stamp),max_ms=max(summary['max_ms'],stamp))
                        if len(buffers)>=limits.group_rows:flush(buffers);buffers=[]
                    # Exhaustion above forces ZipExtFile CRC/EOF validation.
        flush(buffers);buffers=[]
        if writer is not None:
            writer.close();writer=None;sink.flush();os.fsync(handle.fileno());handle.close();handle=None
        db.commit();fault('after_part_before_readback');guard()
        if partial.exists():
            with pq.ParquetFile(partial) as reader:
                require(reader.schema_arrow.equals(schema,check_metadata=True)
                        and reader.num_row_groups==len(expected_groups),'V03_EXACT_PARQUET_SCHEMA_GROUPS')
                for index,digest in enumerate(expected_groups):
                    guard();table=reader.read_row_group(index,use_threads=False)
                    require(_table_hash(table)==digest,'V03_ALL_GROUP_EXACT_READBACK')
            os.rename(partial,part);sync_dir(output)
        require(sha(path)==raw_sha256 and path.stat().st_size==source_stat.st_size
                and path.stat().st_mtime_ns==source_stat.st_mtime_ns,'V03_SOURCE_UNCHANGED_AFTER_DECODE')
        db.close();db=None
        require(sum(p.stat().st_size for p in output.iterdir() if p.is_file())+MIB<=limits.output_bytes,
                'V03_ALL_FILE_OUTPUT_CAP')
        guard();fault('before_receipt')
        gaps={}
        # Bounded SQLite timestamp iteration, not an eager all-row Python set.
        with sqlite3.connect(f'file:{ledger_path}?mode=ro',uri=True) as audit_db:
            for symbol,intervals in windows.items():
                examples=[];missing=0
                for start,end in intervals:
                    cursor=start
                    for (stamp,) in audit_db.execute('SELECT time FROM events WHERE symbol=? AND time>=? AND time<? ORDER BY time',
                                                     (symbol,start,end)):
                        guard()
                        if stamp>cursor:
                            missing+=(stamp-cursor)//MINUTE
                            if len(examples)<32:examples.append([cursor,stamp])
                        cursor=stamp+MINUTE
                    if cursor<end:
                        missing+=(end-cursor)//MINUTE
                        if len(examples)<32:examples.append([cursor,end])
                gaps[symbol]=dict(missing_minutes=missing,first_gaps=examples,examples_capped=len(examples)==32)
        receipt=dict(status='PRIVATE_NUMERIC_CANDIDATE_NOT_CONSUMER_ACCEPTANCE',
            logical_file_key=item['logical_file_key'],raw_sha256=raw_sha256,
            raw_bytes=source_stat.st_size,archive_aggregation=item['aggregation'],
            archive_timezone='UTC+08:00',archive_start_ms=file_start,archive_end_ms=file_end,
            schema_contract='hmd-okx-venue-private-minute-v1',numeric_profile='price18_amount24_exact',
            counts=counts,selected_instruments=summaries,coverage=gaps,
            unresolved_delivery_ids=sorted(unknown),selections=selections,
            parts=[dict(path=part.name,sha256=sha(part),bytes=part.stat().st_size,
                        rows=counts['selected_rows'],min_ms=min(x['min_ms'] for x in summaries.values()),
                        max_ms=max(x['max_ms'] for x in summaries.values()))] if part.exists() else [],
            overlap_samples=samples,overlap_sample_counts=sample_counts,
            required_rest_proof_ids=sorted(summaries),native_rest_overlap_verified=False,
            source_eof_crc_verified=True,all_group_exact_readback=True,
            historical_universe_proof_verified=False,full_history_verified=False,
            current_ctval_conversion=False,consumer_released=False,raw_deleted=0)
        atomic_json(output/'result.json',receipt);sync_dir(output)
        return receipt
    finally:
        if writer is not None:writer.close()
        if handle is not None and not handle.closed:handle.close()
        if db is not None:db.close()


def _table_hash(table):
    """Canonical exact row values; chunk layout of readback is not semantic."""
    return hashlib.sha256(encoded(table.to_pylist())).hexdigest()
