"""Use only the unspent allowance of the fixed 07:55:32 Nitro probe packet.

No new budget, retry, auth, canonical write or background service.
"""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import runpy
import signal
import time
import urllib.request


def main():
    if os.getuid()!=1000 or os.sys.argv[1:]:
        raise RuntimeError('Bobby, no arguments only')
    ns=runpy.run_path('/srv/primus/src/historical-market-data/tools/probe_okx_nitro_free_20261111.py',run_name='probe_library')
    Probe,write_json,guards=ns['Probe'],ns['write_json'],ns['guards']
    output=Path('/srv/primus/historical-market-data/state/okx_historical/phase_rfq_nitro_probe/20261111T075532Z')
    old=json.loads((output/'report.json').read_text())
    elapsed=(dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(old['started_at'])).total_seconds()
    if old['status']!='complete' or old['actual']['requests']!=62 or not 0<=elapsed<540:
        raise RuntimeError('original exact packet/deadline not eligible')
    guards()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_AS,(512*1024**2,512*1024**2))
    resource.setrlimit(resource.RLIMIT_CPU,(60,60))
    resource.setrlimit(resource.RLIMIT_FSIZE,(128*1024**2,128*1024**2))
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    signal.alarm(int(590-elapsed))
    # Reuse the original monotonically debited request numbers and download count.
    # Exclusive receipt creation refuses re-running this extension or overwriting evidence.
    probe=Probe.__new__(Probe)
    probe.out=output
    probe.start=time.monotonic()-elapsed
    probe.last=time.monotonic()-1
    probe.requests=old['actual']['requests']
    probe.download=old['actual']['download_bytes']
    probe.expanded=old['actual']['expanded_bytes']
    probe.results=dict(receipts=[],observations={})
    probe.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),ns['NoRedirect']())
    write_json(output/'rfq-extension-packet.json',dict(
        source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        original_report_sha256=hashlib.sha256((output/'report.json').read_bytes()).hexdigest(),
        max_extra_GET=32,original_total_GET_cap=96,original_download_cap=64*1024**2,
        original_absolute_deadline=dt.datetime.fromisoformat(old['started_at']).timestamp()+600,
        purpose='Bounded RFQ older-cursor test, plus current Nitro depth/inverse controls',
        authority='Same Bobby actual-source probe request; no new budget'))
    pages=[]
    cursor=None
    seen=set()
    eth=0
    status='request_cap_not_EOF'
    error=None
    try:
        for index in range(30):
            query=dict(limit=100)
            if cursor:
                query['endId']=cursor
            _,result=probe.api('/api/v5/rfq/public-trades',query,f'rfq-history-page-{index+1}')
            if not result or result.get('code')!='0':
                status='inconclusive_HTTP_or_API_error'
                break
            rows=result.get('data',[])
            times=[int(row['cTime']) for row in rows]
            pages.append(dict(page=index+1,rows=len(rows),newest=ns['iso'](max(times)) if times else None,
                              oldest=ns['iso'](min(times)) if times else None))
            if not rows:
                status='observed_EOF_current_public_cursor'
                break
            for row in rows:
                identity=row.get('blockTdId') or hashlib.sha256(json.dumps(row,sort_keys=True).encode()).hexdigest()
                if identity in seen:
                    continue
                seen.add(identity)
                eth+=any(leg['instId'].startswith('ETH-') for leg in row.get('legs',[]))
            next_cursor=rows[-1].get('blockTdId')
            if not next_cursor or next_cursor==cursor:
                status='inconclusive_cursor_missing_or_not_advancing'
                break
            cursor=next_cursor
        probe.api('/api/v5/sprd/books',dict(sprdId='ETH-USDT_ETH-USDT-SWAP',sz=400),'nitro-current-depth400-control')
        live=old['observations']['okx-live-catalog'].get('data',[])
        inverse=next((row['sprdId'] for row in live if row.get('sprdType')=='inverse'),None)
        if inverse:
            probe.api('/api/v5/market/sprd-history-candles',dict(sprdId=inverse,bar='1m',limit=3),'nitro-current-inverse-candle-control')
    except Exception as exc:
        error=type(exc).__name__+': '+str(exc)[:400]
        status='stopped'
    write_json(output/'rfq-extension-report.json',dict(status=status,error=error,pages=pages,
        unique_packages=len(seen),packages_with_ETH=eth,results=probe.results,
        aggregate_requests=probe.requests,aggregate_download_bytes=probe.download,
        aggregate_wall_seconds=time.monotonic()-probe.start,
        caveat='Public executions only, not quotes, eligibility or guaranteed arbitrary history.'))
    print(json.dumps(dict(event='EXTENSION_FINISH',status=status,error=error,
        pages=len(pages),unique_packages=len(seen),packages_with_ETH=eth,
        aggregate_requests=probe.requests,aggregate_download_bytes=probe.download)),flush=True)


if __name__=='__main__':
    main()
