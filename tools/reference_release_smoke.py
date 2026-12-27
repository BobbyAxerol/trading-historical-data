"""Offline installed/public QR endpoint checks; no writes or provider fallback."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import time


def main():
    params=json.loads(sys.argv[1]);started=time.monotonic()
    sys.path.insert(0,params['artifact'])
    if params.get('artifact_sha256'):
        assert hashlib.sha256(Path(params['artifact']).read_bytes()).hexdigest()==params['artifact_sha256']
    from data_loader import OkxMarketHistory,HistoricalOptionChain,OkxFundingRates,OkxBorrowRates,HistoricalTrades
    from loaders.okx_history import OkxHistoryUnavailable,resolve
    import data_loader
    assert data_loader.__file__.startswith(params['artifact'])
    root=Path(params['storage']);bundle,pin=resolve(root)
    stamp=lambda n:dt.datetime.fromtimestamp(n/1000,dt.timezone.utc).isoformat()
    reader=OkxMarketHistory(storage_root=root);counts=[]
    if params.get('full_counts'):
        for profile in bundle['series']:
            filters={k:profile[k] for k in ('bar','series_kind','rate_role','native_rate_basis','product_scope') if k in profile}
            count=sum(b.num_rows for b in reader.iter_batches(kind=profile['kind'],identities=[profile['identity']],
                start_date=stamp(profile['start_ms']),end_date=stamp(profile['end_ms']),end_exclusive=True,
                target_bytes=65536,**filters))
            assert count==profile['rows'],profile['identity']
            counts.append(dict(kind=profile['kind'],identity=profile['identity'],rows=count))
    coverage=reader.coverage(kind='index',identity='ETH-USD',bar='1m')
    assert len(coverage['intervals'])==2 and not coverage['continuous_between_intervals']
    for interval in coverage['intervals']:
        point=interval['start_ms']+60000
        ref=reader.index_asof(instrument='ETH-USD',as_of=stamp(point))
        assert ref['known_ms']==point and ref['event_ms']<point
    try:
        next(reader.iter_batches(kind='index',identities=['ETH-USD'],bar='1m',start_date='2025-01-07T23:59:00Z',
            end_date='2026-10-05T00:01:00Z',end_exclusive=True))
    except OkxHistoryUnavailable:pass
    else:raise AssertionError('disjoint index gap was admitted')
    native=None
    if params.get('native'):
        request=dict(venue='OKX',underlying='ETH',settlement_scope='coin',as_of='2026-11-01T00:01:00Z')
        chain=HistoricalOptionChain(storage_root=root)
        selection=chain.select_asof(**request)
        assert selection['book_payload_bytes_read']==0 and selection['instruments']
        reference=selection['reference'];held=params['held_instrument']
        extended=chain.select_asof(**request,held_instruments=[held],hold_end='2026-11-01T00:02:00Z')
        leg=next(r for r in extended['instruments'] if r['instrument']==held)
        assert leg['held_pin'] and not leg['entry_eligible']
        assert not extended['held_coverage'][held]['quote_freshness_through_interval_proven']
        names=[next(r['instrument'] for r in selection['instruments'] if r['option_right']==right) for right in ('C','P')]
        quotes=[]
        if params.get('quotes'):
            for name in names:
                frame=chain.load_asof(**request,quote_source='observed',max_quote_age_ms=60001,
                    instruments=[name],selection_policy='explicit_instruments')
                assert len(frame)==1 and frame.iloc[0]['known_from_ms']<=1793491260000
                quotes.append(dict(instrument=name,rows=len(frame),executable=bool(frame.iloc[0]['executable_bbo'])))
        native=dict(selected=len(selection['instruments']),held=held,held_entry_eligible=False,
            reference_price=reference['price'],metadata_bytes=selection['metadata_bytes_read'],
            full_chain_payload_read_for_selection=0,quotes=quotes)
    if params.get('readonly'):
        assert not os.access(params['private'],os.R_OK|os.X_OK)
        assert all(not os.access(f,os.W_OK) for f in params['deny_write'])
    print(json.dumps(dict(status='PASS',module=data_loader.__file__,counts=counts,
        reference_snapshot_id=pin,gap_rejection=True,index_intervals=coverage['intervals'],native=native,
        wall_seconds=time.monotonic()-started,max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))


if __name__=='__main__':main()
