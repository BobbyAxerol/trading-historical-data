"""Finite public capability probe for Bobby's NEW OKX venue request.

Independent of packet N: no old network grants, collector restart, canonical
write or release. Source responses/attempts retained in a fresh private root.
Default --check is read-only. No auto retry or empty-page-as-EOF inference.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import time
import urllib.error
import urllib.parse
import urllib.request

from collectors.okx.catalog import strict_json
from collectors.okx.numeric_archive import atomic_json,sha

ROOT=Path('/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-probe-v1')
MIB=1024**2


def plan():
    requests=[dict(path='/api/v5/public/instruments',params=dict(instType=k),kind='registry')
              for k in ('SPOT','SWAP','FUTURES')]
    requests.append(dict(path='/api/v5/rubik/stat/trading-data/support-coin',params={},kind='capability'))
    for base in ('ETH','BTC'):
        identity=base+'-USDT-SWAP'
        for params in [dict(instId=identity,bar='1Dutc',limit='300'),
                       dict(instId=identity,bar='1Dutc',limit='2',after='1609459200000')]:
            requests.append(dict(path='/api/v5/market/history-candles',params=params,kind='bars'))
        for params in [dict(instId=identity,period='5m',limit='100'),
                       dict(instId=identity,period='5m',limit='2',end='1704240000000'),
                       dict(instId=identity,period='1Dutc',limit='2',end='1704240000000')]:
            requests.append(dict(path='/api/v5/rubik/stat/contracts/open-interest-history',params=params,kind='oi'))
        requests.append(dict(path='/api/v5/public/funding-rate-history',
                             params=dict(instId=identity,limit='400'),kind='funding'))
        for route in ('long-short-account-ratio-contract','long-short-account-ratio-contract-top-trader',
                      'long-short-position-ratio-contract-top-trader'):
            requests.append(dict(path='/api/v5/rubik/stat/contracts/'+route,
                                 params=dict(instId=identity,period='5m',limit='100'),kind='ratio'))
        requests.append(dict(path='/api/v5/rubik/stat/taker-volume',
                             params=dict(ccy=base,instType='CONTRACTS',period='5m'),kind='taker_family_aggregate'))
    return requests


def summary(request,data):
    result=dict(kind=request['kind'],rows=len(data) if isinstance(data,list) else None,
                historical_eof_verified=False,source_continuity_audited=False)
    if request['kind']=='registry':
        result.update(usdt_instruments=sum((r.get('quoteCcy')=='USDT' or
            r.get('instFamily','').endswith('-USDT')) for r in data),
            historical_universe_proof=False,current_registry_only=True)
    elif isinstance(data,list):
        stamps=[]
        for row in data:
            value=row[0] if isinstance(row,list) and row else row.get('fundingTime') if isinstance(row,dict) else None
            if isinstance(value,str) and value.isdigit():stamps.append(int(value))
        result.update(first_ms=min(stamps) if stamps else None,last_ms=max(stamps) if stamps else None)
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):raise ValueError('OKX probe redirects forbidden')


def run():
    if os.environ.get('PRIMUS_HMD_OKX_VENUE_PROBE_20261113_APPROVED')!='approved':
        raise ValueError('NEW_OWNER_VENUE_REQUEST_REQUIRED_NOT_PACKET_N')
    os.umask(0o027)
    if ROOT.exists():raise ValueError('ONE_USE_PROBE_EXISTS_NO_RESET')
    # This is a tiny read-only source diagnostic, not a bulk build/backfill.
    # Bound the process too; do not change another job's/global resources.
    resource.setrlimit(resource.RLIMIT_AS,(256*MIB,256*MIB))
    resource.setrlimit(resource.RLIMIT_CPU,(10,12));signal.alarm(115)
    ROOT.mkdir(parents=True,mode=0o750)
    requests=plan();started=time.monotonic();used=0;attempts=0;results=[];last=-float('inf')
    authority=dict(status='NEW_OWNER_REQUEST_FINITE_PUBLIC_CAPABILITY_PROBE_NOT_BACKFILL',
        source_sha256=sha(Path(__file__).resolve()),requests=requests,attempts_cap=24,
        wall_seconds_cap=120,cpu_seconds_cap=12,memory_bytes_cap=256*MIB,
        response_bytes_cap=8*MIB,output_bytes_cap=16*MIB,spacing_seconds=1.01,
        old_quotas_reused=False,canonical_writes=0,consumer_released=False)
    atomic_json(ROOT/'authority.json',authority)
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    failure=None
    try:
        for index,request in enumerate(requests,1):
            if attempts>=24 or time.monotonic()-started>=108 or used+2*MIB>8*MIB:
                raise ValueError('VENUE_PROBE_FINITE_CAP')
            time.sleep(max(0,1.01-(time.monotonic()-last)))
            atomic_json(ROOT/f'attempt-{index:02d}.json',dict(request=request,
                response_reserved_bytes=2*MIB,status='RESERVED_BEFORE_GET',at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
            attempts+=1;last=time.monotonic()
            url='https://www.okx.com'+request['path']+'?'+urllib.parse.urlencode(request['params'])
            with opener.open(urllib.request.Request(url,headers={'User-Agent':'primus-hmd-capability-probe/1'}),timeout=8) as response:
                raw=response.read(2*MIB+1)
                if len(raw)>2*MIB:raise ValueError('VENUE_RESPONSE_CAP')
            used+=len(raw)
            with (ROOT/f'response-{index:02d}.json').open('xb') as stream:
                stream.write(raw);stream.flush();os.fsync(stream.fileno())
            data=strict_json(raw)
            if data.get('code')!='0' or 'data' not in data:raise ValueError('VENUE_SOURCE_API_ERROR')
            result=dict(request=request,response_sha256=hashlib.sha256(raw).hexdigest(),bytes=len(raw),
                **summary(request,data['data']))
            results.append(result);atomic_json(ROOT/'progress.json',dict(attempts=attempts,response_bytes=used,results=results))
    except Exception as exc:
        failure=dict(type=type(exc).__name__,message=str(exc)[:160],unknown_response_reserved_bytes=2*MIB)
    finally:
        report=dict(status='CAPABILITY_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE' if failure is None else 'PROBE_STOPPED_RETAINED',
            at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),attempts=attempts,known_response_bytes=used,
            response_charged_bytes=used+(2*MIB if failure else 0),results=results,failure=failure,
            wall_seconds=time.monotonic()-started,network_new_scope=True,old_quotas_reused=False,
            full_history_downloaded=False,canonical_writes=0,consumer_released=False,raw_deleted=0)
        atomic_json(ROOT/'result.json',report);signal.alarm(0)
    print(json.dumps(report,sort_keys=True))
    if failure:raise SystemExit(1)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    if args.check:print(json.dumps(dict(requests=plan(),attempts=len(plan()),runtime_writes=0)))
    else:run()
