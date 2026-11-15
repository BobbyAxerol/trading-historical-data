"""Pinned CURRENT venue SDK tail proof for F4, never a publication/grant.

Last indexed time only proposes a <=5-minute/one-day query. Every actual tail
row/grid/feature is then verified through the unchanged public SDK and exact
physical shards. No min/max-only continuity, private state or float view.
Lazy native IO; no import-time work. Host predecessor/profile/scope/whole-work
admission and independent terminal/user/reader release gates remain mandatory.
"""
from contextlib import closing
from dataclasses import asdict
import hashlib
import json
from pathlib import Path

from collectors.okx.venue_bars import DAY,MINUTE,Instrument,require
from collectors.okx.venue_canonical_writer import canonical_encoded
from collectors.okx.venue_journal import encoded
from loaders.okx_liquidity import _path
from loaders.okx_venue import (CryptoOKX1m,CryptoOKXSpot1m,CryptoOKXDelivery1m,
    OKXDailyMatrix,OKXFuturesMetrics5m,_VenueReader)
from tools.okx_overnight.f_finish_f4_venue import DATASETS,Frontier
from tools.okx_overnight.f_finish_f4_venue_group import METRIC_FIELDS,group
from tools.okx_overnight.f_finish_f4_worker import pinned
from tools.okx_overnight.night_n2_release_data import validate_row

MIB=1024**2


def _range(kind,series):
    require(kind in DATASETS and type(series) in {tuple,list} and len(series)==9
        and all(type(series[k]) is int and series[k]>=0 for k in (0,1,2,3))
        and series[0]>0 and series[1]>0 and 0<series[2]<=series[3],
        'F4_PUBLIC_BOUNDED_ORIGINAL_SERIES_METADATA')
    step=DAY if kind=='daily' else MINUTE if kind=='minute' else 5*MINUTE
    require(series[2]%step==series[3]%step==0,'F4_PUBLIC_ORIGINAL_SERIES_GRID')
    end=series[3]+step;start=max(series[2],end-(DAY if kind=='daily' else 5*MINUTE))
    require(0<start<end and (end-start)//step<=min(5,series[1])
        and series[1]<=(end-series[2])//step,'F4_PUBLIC_ONLY_BOUNDED_EXISTING_TAIL_QUERY')
    return start,end,step


def _certificate(kind,instrument,series,rows,*,snapshot,index,witness):
    """Pure binding validation. Only probe() supplies actual SDK/physical proof."""
    require(type(instrument) is Instrument,'F4_PUBLIC_EXACT_NATIVE_IDENTITY');instrument.validate()
    start,end,step=_range(kind,series)
    require((instrument.base,instrument.quote,instrument.expiry_ms)==tuple(series[4:7])
        and type(rows) is list and [row.get('time') for row in rows]==list(range(start,end,step)),
        'F4_PUBLIC_ALL_EXISTING_TAIL_GRID_ROWS_NOT_MAX_TIME_ONLY')
    for row in rows:
        validate_row(row,'bars' if kind in {'daily','minute'} else 'metrics')
        require(row['symbol']==instrument.inst_id and row['market']==instrument.inst_type
            and row['interval']==('1Dutc' if kind=='daily' else '1m' if kind=='minute' else '5m')
            and (row['base_currency'],row['quote_currency'],row['expiry_ms'])==tuple(series[4:7]),
            'F4_PUBLIC_EXACT_EXISTING_NATIVE_PRODUCT')
        if kind not in {'daily','minute'}:
            require(all(row[field] is not None for field in METRIC_FIELDS)
                and row['sum_taker_long_short_vol_ratio'] is None,
                'F4_PUBLIC_CURRENT_JOINED_NATIVE_TAIL_HAS_EVERY_SUPPORTED_FEATURE')
    digest=hashlib.sha256()
    for row in rows:
        raw=canonical_encoded(row);digest.update(len(raw).to_bytes(8,'big'));digest.update(raw)
    body=dict(schema='HMD_F4_PINNED_PUBLIC_BOUNDED_TAIL_V1',dataset_id=DATASETS[kind],kind=kind,
        instrument=asdict(instrument),snapshot_sha256=snapshot,index=index,series_summary=list(series),
        covered_from_ms=start,certified_end_exclusive_ms=end,rows=len(rows),row_sha256=digest.hexdigest(),
        physical_witness_sha256=hashlib.sha256(encoded(witness)).hexdigest(),
        scope_lifecycle_predecessor_authentication_still_required=True,full_history_certified=False)
    frontier=Frontier(kind,instrument,start,end,snapshot,hashlib.sha256(encoded(body)).hexdigest())
    frontier.validate();return frontier,body


def _reader(kind,instrument,root):
    if kind=='daily':return OKXDailyMatrix(market=instrument.inst_type,storage_root=root)
    if kind=='minute':
        cls={'SWAP':CryptoOKX1m,'SPOT':CryptoOKXSpot1m,'FUTURES':CryptoOKXDelivery1m}[instrument.inst_type]
        return cls(storage_root=root)
    return OKXFuturesMetrics5m(storage_root=root)


def _rows(reader,instrument,start,end,*,guard,charge):
    """Preflight ALL touched groups before original SDK decoding.

    Keep one <=16MiB compressed shard at a time. Charge conservative complete
    touched row-group decode, not only the tiny returned table. SDK then uses
    its own original verified-shard path; final identities are checked again.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    guard();refs=[]
    with closing(_VenueReader._db(reader)) as db:
        series=_VenueReader._series(reader,db,instrument)
        values=db.execute('SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts '
            'WHERE series_id=? AND last_ms>=? AND first_ms<? ORDER BY first_ms,path LIMIT 301',
            (series[0],start,end)).fetchall()
    require(0<len(values)<=300,'F4_PUBLIC_BOUNDED_ALL_TOUCHED_SHARD_REFERENCES')
    compressed=decoded=0;previous=None
    signature=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    for relative,digest,size,count,first,last in values:
        guard();require(type(relative) is str and relative.startswith(
            'crypto/okx/'+('metrics' if reader.KIND=='metrics' else 'ohlcv')+'/')
            and all(type(v) is int for v in (size,count,first,last))
            and 0<size<=16*MIB and 0<count<=65536 and first<=last
            and (previous is None or first>previous),'F4_PUBLIC_ORIGINAL_ORDERED_SHARD_METADATA')
        previous=last;compressed+=size
        require(compressed<=64*MIB,'F4_PUBLIC_AGGREGATE_COMPRESSED_IO_CAP_BEFORE_DECODE')
        path=_path(reader.root,relative)
        require(path.stat().st_dev==reader.root.stat().st_dev and path.stat().st_size==size,
            'F4_PUBLIC_SAME_PHYSICAL_STORAGE_SHARD')
        charge('read_bytes',size);raw=pinned(path,digest,16*MIB)
        with pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as part:
            require(part.schema_arrow.equals(reader.schema,check_metadata=True)
                and part.metadata.num_rows==count and 0<part.num_row_groups<=16,
                'F4_PUBLIC_EXACT_EXISTING_PUBLIC_SCHEMA_AND_FOOTER')
            for ordinal in range(part.num_row_groups):
                size_decoded=part.metadata.row_group(ordinal).total_byte_size
                require(type(size_decoded) is int and 0<size_decoded<=16*MIB,'F4_PUBLIC_NATIVE_GROUP_DECODE_CAP')
                decoded+=size_decoded
                require(decoded<=64*MIB,'F4_PUBLIC_ALL_TOUCHED_DECODE_CAP_BEFORE_ORIGINAL_SDK')
        refs.append(dict(path=relative,sha256=digest,bytes=size,identity=list(signature(path.stat()))));del raw
    # Preflight and unchanged SDK each read their OWN compressed copy. Never
    # report a single read for two passes; the Session also measures rchar.
    charge('read_bytes',compressed);charge('decode_bytes',decoded);guard()
    value=_VenueReader.page(reader,instrument,start_ms=start,end_ms=end,max_rows=300,max_bytes=8*MIB)
    table=value['table']
    require(value['snapshot_id']==reader.snapshot_id and value['cursor'] is None
        and value['read_bytes']==compressed and table.schema.equals(reader.schema,check_metadata=True)
        and table.num_rows<=300 and table.get_total_buffer_size()<=8*MIB,
        'F4_PUBLIC_FULL_ORIGINAL_SDK_PAGE_NO_UNCONSUMED_CURSOR')
    charge('decode_bytes',table.get_total_buffer_size());rows=table.to_pylist()
    require(sum(len(canonical_encoded(row)) for row in rows)<=8*MIB,
        'F4_PUBLIC_BOUNDED_OWNED_EXACT_ROWS')
    require(all(list(signature(_path(reader.root,ref['path']).stat()))==ref['identity'] for ref in refs)
        and _VenueReader._signature(reader)==reader.index_signature,'F4_PUBLIC_PHYSICAL_INPUT_CHANGED_DURING_SDK')
    guard();return rows,dict(parts=refs,compressed_bytes=compressed,conservative_decode_bytes=decoded,
        original_sdk_exercised=True,index_identity=list(reader.index_signature))


def probe(storage,kind,instrument,*,manifest_sha256,guard,charge):
    """Read-only CURRENT SDK tail/certificate. No accepted-source admission.

    Call only inside the original qualified Session/host scope and quota.
    Supplied pins or this certificate alone never authorize a GET or release.
    """
    require(kind in DATASETS and type(instrument) is Instrument and callable(guard) and callable(charge),
        'F4_PUBLIC_EXACT_SCOPE_AND_METERED_READER');instrument.validate()
    root=Path(storage);require(root.is_absolute() and root.resolve()==root,'F4_PUBLIC_PHYSICAL_CANONICAL_ROOT')
    guard();manifest=root/'_primus_metadata/release_manifest.json'
    before=pinned(manifest,manifest_sha256,4*MIB);charge('read_bytes',len(before))
    entries=[item for item in json.loads(before)['datasets'] if item['dataset_id']==DATASETS[kind]]
    require(len(entries)==1,'F4_PUBLIC_CURRENT_DATASET_ALREADY_RELEASED')
    reference=entries[0]['release_index_reference'];descriptor=_path(root,reference['path'])
    raw=pinned(descriptor,reference['sha256'],MIB);charge('read_bytes',len(raw))
    index=json.loads(raw)['index']
    require(type(index['bytes']) is int and 0<index['bytes']<=256*MIB,'F4_PUBLIC_EXISTING_INDEX_HASH_READ_CAP')
    charge('read_bytes',index['bytes']);guard();reader=_reader(kind,instrument,root)
    require(type(reader) in {CryptoOKX1m,CryptoOKXSpot1m,CryptoOKXDelivery1m,OKXDailyMatrix,OKXFuturesMetrics5m}
        and reader.DATASET_ID==DATASETS[kind] and reader.MARKET==instrument.inst_type
        and reader.snapshot_id==reference['sha256'] and reader.release['index']==index
        and reader.release['amount_scale']==(18 if kind=='daily' else 24),
        'F4_PUBLIC_EXACT_CURRENT_NATIVE_PRODUCT_SNAPSHOT_NOT_RETAINED_LATEST_REPIN')
    with closing(_VenueReader._db(reader)) as db:series=_VenueReader._series(reader,db,instrument.inst_id)
    start,end,step=_range(kind,series)
    rows,witness=_rows(reader,instrument.inst_id,start,end,guard=guard,charge=charge)
    require(pinned(manifest,manifest_sha256,4*MIB)==before,'F4_PUBLIC_MANIFEST_CHANGED_DURING_TAIL_READ')
    frontier,certificate=_certificate(kind,instrument,series,rows,snapshot=reader.snapshot_id,index=index,witness=witness)
    return dict(frontier=frontier,certificate=certificate,rows=rows,physical=witness,
        report=dict(status='F4_CURRENT_PUBLIC_PHYSICAL_TAIL_NOT_WORKER_ACCEPTANCE',
            full_history_certified=False,actual_terminal_required=True,actual_user_release_required=True,
            accepted_frontier_advanced=False,consumer_released=False,provider_requests=0))


def overlap(storage,windows,*,manifest_sha256,guard,charge):
    """ONE original SDK read, even for four feature windows; no latest repin.

    Must exactly reproduce each frozen native certificate from the actual
    current public tail. The returned canonical rows can then be compared to
    the already fully audited/projected group, not to one partial feature.
    """
    shape=group(windows);first=windows[0]
    actual=probe(storage,first.frontier.kind,first.frontier.instrument,
        manifest_sha256=manifest_sha256,guard=guard,charge=charge)
    certificate=actual['certificate'];proofs=[]
    for window in windows:
        guard();frontier,proof=_certificate(window.frontier.kind,window.frontier.instrument,
            certificate['series_summary'],actual['rows'],snapshot=certificate['snapshot_sha256'],
            index=certificate['index'],witness=actual['physical'])
        require(frontier==window.frontier,'F4_PUBLIC_EXACT_FROZEN_CERTIFICATE_NO_LATEST_REPIN')
        proofs.append(proof)
    require(first.start_ms<first.frontier.certified_end_ms,'F4_PUBLIC_NONEMPTY_FROZEN_OVERLAP_REQUIRED')
    rows=[row for row in actual['rows'] if first.start_ms<=row['time']<first.frontier.certified_end_ms]
    require([row['time'] for row in rows]==list(range(first.start_ms,first.frontier.certified_end_ms,
        first.frontier.validate())),'F4_PUBLIC_FULL_FROZEN_OVERLAP_GRID')
    return dict(rows=rows,certificates=proofs,physical=actual['physical'],
        report=dict(status='F4_ORIGINAL_PUBLIC_SDK_FROZEN_OVERLAP_NOT_CANDIDATE_ACCEPTANCE',
            group_sha256=shape['group_sha256'],snapshot_sha256=first.frontier.snapshot_sha256,
            candidate_source_audit_and_exact_comparison_still_required=True,actual_terminal_required=True,
            accepted_frontier_advanced=False,consumer_released=False,provider_requests=0))
