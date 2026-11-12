"""T1 exact observed CSV profiles and finite source-overlap gates, private only."""
import csv
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request
import zipfile

from .client import decode_envelope
from .history_ingest import exclusive_file, encoded
from .nonbook_archive import CsvProfile,normalize_record
from .nonbook_t1 import require
from .numeric_archive import atomic_json, sha

PROFILES={
 '1':CsvProfile('OKX_T1_OBSERVED_20261112_TRADES_V1','1',
    ('instrument_name','trade_id','side','price','size','created_time','source'),
    ('instrument','trade_id','aggressor_side','price','quantity','event_ts_ms','raw:source')),
 '2':CsvProfile('OKX_T1_OBSERVED_20261112_BARS_V1','2',
    ('instrument_name','open','high','low','close','vol','vol_ccy','vol_quote','open_time','confirm'),
    ('instrument','open','high','low','close','volume','volume_ccy','volume_quote','event_ts_ms','confirm'))}


def select_overlap_sample(path, item, *, guard):
    """Bounded one-row selection; prefer an unexpired dated product, no metadata vintage."""
    profile=PROFILES[item['module']];best=None;rank=None;total=0;count=0
    with zipfile.ZipFile(path) as z:
        for info in z.infolist():
            with z.open(info) as f:
                def lines():
                    nonlocal total
                    first=True
                    while True:
                        line=f.readline(65537)
                        if not line:return
                        total+=len(line)
                        require(len(line)<=65536 and total<=2*1024**3,'T1_SAMPLE_STREAM_CAP')
                        yield line.decode('utf-8-sig' if first else 'utf-8');first=False
                reader=csv.reader(lines(),strict=True)
                require(tuple(next(reader,()))==profile.header,'SOURCE_SCHEMA_CHANGED')
                for values in reader:
                    require(len(values)==len(profile.header),'T1_SAMPLE_ROW_WIDTH')
                    count+=1;require(count<=10000000,'T1_SAMPLE_ROW_CAP')
                    if count%4096==0:guard()
                    row=dict(zip(profile.header,values));inst=row['instrument_name']
                    expiry=inst.split('-')[2] if item['inst_type'] in {'FUTURES','OPTION'} else ''
                    volume=Decimal(row['size'] if item['module']=='1' else row['vol'])
                    current=(volume>0,expiry)
                    if rank is None or current>rank:
                        best,rank=row,current
    require(best is not None,'T1_NO_OVERLAP_SAMPLE')
    import time
    normalize_record([best[k] for k in profile.header],profile,item,observed_ms=int(time.time()*1000),
        raw_sha256=sha(path),member_name='qualification-sample',member_row_ordinal=1,source_row_ordinal=1)
    return best


def crosscheck_params(item, sample):
    if item['module']=='1':
        require(sample['trade_id'].isdigit(),'T1_SAMPLE_TRADE_ID')
        return '/api/v5/market/history-trades',dict(instId=sample['instrument_name'],type='1',
            after=str(int(sample['trade_id'])+1),limit='100')
    require(sample['open_time'].isdigit(),'T1_SAMPLE_BAR_TIME')
    return '/api/v5/market/history-candles',dict(instId=sample['instrument_name'],bar='1m',
        after=str(int(sample['open_time'])+1),limit='100')


def compare_overlap(item,sample,data):
    """At least one EXACT identity/value match, never matching on close alone."""
    if item['module']=='1':
        found=[r for r in data if isinstance(r,dict) and r.get('instId')==sample['instrument_name']
            and r.get('tradeId')==sample['trade_id']]
        require(len(found)==1,'T1_REST_TRADE_ID_NOT_UNIQUE_OR_ABSENT')
        row=found[0]
        require(row.get('ts')==sample['created_time'] and row.get('side')==sample['side']
            and Decimal(row['px'])==Decimal(sample['price']) and Decimal(row['sz'])==Decimal(sample['size'])
            and row.get('source')==sample['source'],'T1_REST_TRADE_VALUE_MISMATCH')
    else:
        found=[r for r in data if isinstance(r,list) and len(r)==9 and r[0]==sample['open_time']]
        require(len(found)==1,'T1_REST_BAR_ID_NOT_UNIQUE_OR_ABSENT')
        row=found[0]
        require(row[8]==sample['confirm']=='1' and all(Decimal(row[i+1])==Decimal(sample[k])
            for i,k in enumerate(('open','high','low','close','vol','vol_ccy','vol_quote'))),
            'T1_REST_BAR_VALUE_MISMATCH')
    return dict(status='EXACT_NATIVE_REST_OVERLAP_PASS',instrument=sample['instrument_name'],
        native_quantity_unit=sample['instrument_name'].split('-')[0] if item['inst_type']=='SPOT' else 'CONTRACTS',
        actual_archive_sample=sample,matched_records=1,source_mechanism_not_inferred=True,
        historical_factors_known=False,economic_conversion=False,observed_publication_latency_known=False)


def rest_crosscheck(root,item,sample,ledger,*,opener,guard):
    path,params=crosscheck_params(item,sample)
    # Same persistent 600-request/2GiB ledger, not a second client quota.
    ident,cap=ledger.reserve_external('rest_crosscheck',max_bytes=2*1024**2)
    request=Request('https://www.okx.com'+path+'?'+urlencode(params),headers={
        'Accept-Encoding':'identity','Accept':'application/json','User-Agent':'primus-hmd-t1/1'},method='GET')
    destination=Path(root)/f'crosscheck-{ident:04d}.json'
    try:
        with opener.open(request,timeout=20) as response:
            require(response.status==200 and response.headers.get_content_type()=='application/json'
                and response.headers.get('Content-Encoding','identity').lower()=='identity'
                and not response.headers.get('Content-Range'),'T1_REST_RESPONSE_PROFILE')
            chunks=[];count=0
            while True:
                guard();block=response.read(min(65536,cap-count+1))
                if not block:break
                count+=len(block);require(count<=cap,'T1_REST_BODY_CAP');chunks.append(block)
            raw=b''.join(chunks)
        exclusive_file(destination,raw)
        data=decode_envelope(raw)
    except Exception as exc:
        if type(exc).__name__=='QualificationError':raise
        raise RuntimeError('T1_REST_STOP_RETAIN_CHARGED_RESERVATION') from None
    result=compare_overlap(item,sample,data)
    result.update(request=dict(path=path,params=params),response_sha256=sha(destination),response_bytes=len(raw),
        charged_body_ceiling=cap+1,response_charge_is_conservative=True,attempt_id=ident)
    atomic_json(Path(root)/f'overlap-{item["logical_file_key"]}.json',result)
    return result
