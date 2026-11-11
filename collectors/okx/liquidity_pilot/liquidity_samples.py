"""Adopt ONLY already-downloaded free 2026-11-01 Nitro L5 samples.

No requests, original source retained, no synthetic order counts or L100.
Distinct provider profile; this does not certify Tardis units as native OKX.
"""
import csv
from decimal import Decimal
import gzip
import hashlib
import json

from liquidity import Stop, base_row, decimal_text, encoded, timestamp


def adopt_samples(store, probe, registration, guard):
    if store.get('free_sample_adopted'):
        return
    body=(probe/'report.json').read_bytes()
    if hashlib.sha256(body).hexdigest()!=registration['probe_catalog_report_sha256']:
        raise Stop('sample report hash changed')
    report=json.loads(body)
    receipts={r['number']:r for r in report['receipts']}
    samples=[s for s in report['samples'] if s['date']=='2026-11-01'
             and s['kind']=='incremental_book_L2' and s.get('http_status')==200]
    if len(samples)!=22 or sum(s.get('csv_bytes',0) for s in samples)>32*1024**2:
        raise Stop('expected bounded 22 free Nov1 files')
    parts=[]
    for sample in samples:
        guard()
        receipt=receipts[sample['request_number']]
        path=probe/sample['body_file']
        raw=path.read_bytes()
        if len(raw)>2*1024**2 or hashlib.sha256(raw).hexdigest()!=receipt['sha256']:
            raise Stop('free gzip input identity changed')
        with store.lock,store.db:
            _,sha=store.persist_raw(raw,'adopted-free-nov1-gzip')
        received=int(__import__('datetime').datetime.fromisoformat(receipt['at']).timestamp()*1000)
        group=None
        bids,asks=[],[]
        count=groups=0
        batch=[]
        previous_local=None

        def flush_group():
            nonlocal groups,bids,asks
            if group is None:
                return
            local,event,offset=group
            if max(len(bids),len(asks))>5:
                raise Stop('sample exceeds observed L5 profile')
            for side,levels in [('bid',bids),('ask',asks)]:
                prices=[Decimal(x[0]) for x in levels]
                if len(set(prices))!=len(prices) or prices!=sorted(prices,reverse=side=='bid'):
                    store.set('free_sample_blocker',dict(status='SOURCE_QUALIFICATION_BLOCKED',
                       symbol=sample['symbol'],source_sha256=sha,local_ts_us=local,event_ts_us=event,
                       first_row=offset,side=side,prices=[str(x) for x in prices],
                       reason='CSV timestamp pair is not a proven unique snapshot boundary; do not merge/sort duplicates',
                       raw_retained=True,other_public_sources_independent=True))
                    raise Stop('sample snapshot levels out of order/duplicate')
            if bids and asks and Decimal(bids[0][0])>Decimal(asks[0][0]):
                raise Stop('crossed sampled snapshot')
            row=base_row('nitro_sample_book_l5',sample['symbol'],timestamp(event//1000),received,
                         sample['symbol']+':tardis:'+sha+':'+str(offset),sha,offset)
            row.update(provider='TARDIS',profile='TARDIS_OKEX_SPREADS_L5_SAMPLE_NOT_NATIVE_UNIT_CERTIFICATION',
                       source_event_ts_us=event,source_received_ts_us=local,source_time_unit='us',
                       bids=bids,asks=asks,snapshot=True,depth_limit=5,
                       quantity_unit='PROVIDER_NATIVE_AMOUNT_HISTORICAL_MAPPING_NOT_CERTIFIED',
                       price_unit='PROVIDER_NATIVE_SIGNED_SPREAD_PRICE',
                       fidelity='SAMPLED_FIRST_MONTH_DAY_ONLY_NOT_CONTINUOUS_MONTH_OR_QUEUE')
            batch.append(row)
            bids,asks=[],[]
            groups+=1
            if len(batch)>=128:
                store.commit(batch)
                batch.clear()
                guard()

        with gzip.open(path,'rt',newline='') as handle:
            reader=csv.DictReader(handle)
            for item in reader:
                if (item['symbol']!=sample['symbol'] or item['exchange']!='okex-spreads'
                        or item['is_snapshot']!='true' or item['side'] not in {'bid','ask'}):
                    raise Stop('sample identity/snapshot profile mismatch')
                local,event=int(item['local_timestamp']),int(item['timestamp'])
                if previous_local is not None and local<previous_local:
                    raise Stop('sample physical local timestamp regressed')
                previous_local=local
                if group is None or group[:2]!=(local,event):
                    flush_group()
                    group=(local,event,count)
                level=[decimal_text(item['price']),decimal_text(item['amount'],nonnegative=True),None]
                (bids if item['side']=='bid' else asks).append(level)
                count+=1
            flush_group()
        if count!=sample.get('rows',0):
            raise Stop('sample source CRC/row count mismatch')
        store.commit(batch)
        parts.append(dict(symbol=sample['symbol'],rows=count,snapshots=groups,source_sha256=sha,
                          gzip_crc=True,empty_file_is_not_coverage=count==0))
    store.set('free_sample_adopted',dict(date='2026-11-01',files=parts,
                  raw_deleted=0,requests=0,continuous_history=False))
