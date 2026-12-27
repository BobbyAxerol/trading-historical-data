"""Audit retained public venue probe, stdout only. Never fetch or publish.

Use --parquet-measure ONLY via the normal primus-build slot. It encodes <=1200
confirmed sampled bars in memory, not canonical/private market-data writes.
"""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import (DAY,Instrument,normalize_candle,normalize_open_interest,
    normalize_ratio,METRIC_ROUTES,RATIO_FIELDS,require)
from collectors.okx.venue_inventory import inventory
from tools.okx_venue_probe import ROOT


def inspect_capture(root=ROOT,*,parquet_measure=False):
    root=Path(root);result_path=root/'result.json'
    require(root.resolve()==root and result_path.stat().st_size<=1024**2,'VENUE_AUDIT_ROOT_REPORT_CAP')
    report=strict_json(result_path.read_bytes())
    require(report['status']=='CAPABILITY_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE'
        and report['failure'] is None and report['attempts']==len(report['results'])==24,
        'VENUE_AUDIT_EXACT_RETAINED_PROBE')
    observed=int(dt.datetime.fromisoformat(report['at_utc']).timestamp()*1000)
    registries={};series=[];bars=[];read_bytes=0
    for index,ref in enumerate(report['results'],1):
        path=root/f'response-{index:02d}.json'
        require(path.resolve()==path and not path.is_symlink() and 0<path.stat().st_size<=2*1024**2,
            'VENUE_AUDIT_REGULAR_BOUNDED_SOURCE')
        raw=path.read_bytes();read_bytes+=len(raw)
        require(read_bytes<=8*1024**2 and len(raw)==ref['bytes']
            and hashlib.sha256(raw).hexdigest()==ref['response_sha256'],'VENUE_AUDIT_IMMUTABLE_RESPONSE')
        body=strict_json(raw);require(body.get('code')=='0','VENUE_AUDIT_API_STATUS')
        request=ref['request'];data=body['data'];kind=request['kind']
        if kind=='registry':registries[request['params']['instType']]=data
        elif kind in {'bars','oi','ratio'}:
            identity=request['params']['instId'];base,quote,_=identity.split('-')
            inst=Instrument(identity,'SWAP',base,quote)
            if kind=='bars':
                rows=[row for value in data if (row:=normalize_candle(value,inst,
                    interval=request['params']['bar'],observed_ms=observed,
                    source_sha256=ref['response_sha256'])) is not None]
                bars.extend(rows)
            elif kind=='oi':rows=[normalize_open_interest(value,inst,period=request['params']['period'],
                observed_ms=observed,source_sha256=ref['response_sha256']) for value in data]
            else:
                ratio=next(name for name in RATIO_FIELDS if METRIC_ROUTES[name]==request['path'])
                rows=[normalize_ratio(value,inst,kind=ratio,period=request['params']['period'],
                    observed_ms=observed,source_sha256=ref['response_sha256']) for value in data]
            series.append(dict(kind=kind,request=request['params'],validated_rows=len(rows),
                first_ms=min((r['time'] for r in rows),default=None),last_ms=max((r['time'] for r in rows),default=None),
                full_history_verified=False,continuity_audited=False))
    result=dict(status='RETAINED_SAMPLE_SCHEMA_UNIT_HASH_PASS_NOT_RELEASE',validated_series=series,
        observed_at_ms=observed,read_bytes=read_bytes,raw_deleted=0,network_requests=0,
        source_result_sha256=hashlib.sha256(result_path.read_bytes()).hexdigest(),
        scope=inventory(registries,floor_ms=1483228800000,end_ms=observed//DAY*DAY),
        consumer_released=False,runtime_writes=0)
    if parquet_measure:
        import pyarrow as pa
        import pyarrow.parquet as pq
        require(0<len(bars)<=1200,'VENUE_AUDIT_FINITE_CODEC_SAMPLE')
        # Numeric scales match existing exact non-book profiles; no float cast.
        fields=[('time',pa.int64()),('symbol',pa.string())]
        fields.extend((name,pa.decimal128(38,18)) for name in ('open','high','low','close'))
        fields.extend((name,pa.decimal128(38,24)) for name in ('volume','quote_volume','volume_native','volume_ccy'))
        fields.extend((name,pa.string()) for name in ('volume_unit','volume_native_unit','quote_volume_unit','source_sha256'))
        table=pa.Table.from_pylist(bars,schema=pa.schema(fields));sink=pa.BufferOutputStream()
        require(table.get_total_buffer_size()<=8*1024**2,'VENUE_AUDIT_DECODED_SAMPLE_CAP')
        pq.write_table(table,sink,compression='zstd',compression_level=6,row_group_size=4096,write_statistics=True)
        raw=sink.getvalue();readback=pq.read_table(pa.BufferReader(raw),use_threads=False)
        require(readback.equals(table,check_metadata=True),'VENUE_AUDIT_EXACT_CODEC_READBACK')
        result['sample_codec']=dict(rows=len(bars),arrow_bytes=table.get_total_buffer_size(),
            parquet_bytes=raw.size,exact_readback=True,
            basis='SMALL_MIXED_DAILY_SAMPLES_NOT_1M_OR_FULL_UNIVERSE_DISK_FORECAST')
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--parquet-measure',action='store_true')
    args=parser.parse_args();result=inspect_capture(parquet_measure=args.parquet_measure)
    # Keep operator output bounded. Full IDs are derived from the retained
    # registry; output current counts/presets, not a 600-instrument wall of text.
    result['scope'].pop('daily_instruments');print(json.dumps(result,sort_keys=True))
