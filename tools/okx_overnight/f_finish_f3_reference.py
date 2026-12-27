"""Streaming F3 reference audit, not native execution or release authority.

Conserve BOTH disjoint exact grids; no min/max bridge, current-price fallback
or full-history materialization. Reuse the causal confirmed-close validator.
The actual wrapper reads only manifest-pinned public readers. Callback source
fixtures are never labeled as actual physical/user/profile attestations.
"""
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from collectors.okx.venue_bars import require
from collectors.okx.native_selection_acceptance import reference_row,stamp,AVAILABILITY
from loaders.okx_history import OkxHistoryUnavailable
from tools.okx_overnight.f_finish_f3_inventory import reference_support,CORE,BOOK,MINUTE


def audit_grids(core,*,batches,probe,guard):
    require(all(callable(f) for f in (batches,probe,guard)),'F3_REFERENCE_REQUIRED_BOUNDED_CALLBACKS')
    support=reference_support(core);reports=[];digest=hashlib.sha256()
    for interval in support['intervals']:
        first,end,n=(interval[k] for k in ('bar_start_ms','bar_end_ms','rows'))
        wanted={0,n//2,n-1};witnesses={};count=0;peak_rows=peak_bytes=0;own=hashlib.sha256()
        for batch in batches(first,end):
            guard()
            require(type(batch) is dict and set(batch)=={'rows','owned_bytes'}
                and type(batch['rows']) is list and 0<len(batch['rows'])<=400
                and type(batch['owned_bytes']) is int and 0<batch['owned_bytes']<=65536,
                'F3_REFERENCE_BOUNDED_OWNED_BATCH')
            peak_rows=max(peak_rows,len(batch['rows']));peak_bytes=max(peak_bytes,batch['owned_bytes'])
            for row in batch['rows']:
                guard();require(count<n,'F3_REFERENCE_NO_EXTRA_ROWS')
                at=first+(count+1)*MINUTE;reference=reference_row(row,at)
                record=[row['event_ts_ms'],row['known_from_ms'],*[str(row[k]) for k in ('open','high','low','close')]]
                own.update(json.dumps(record,separators=(',',':')).encode()+b'\n')
                if count in wanted:witnesses[at]=reference
                count+=1
        require(count==n and len(witnesses)==len(wanted),'F3_REFERENCE_EXACT_ALL_ROW_GRID_NO_GAP')
        checks=[]
        for at,expected in sorted(witnesses.items()):
            guard();value=probe(at)
            require(isinstance(value,dict) and value.get('venue')=='OKX'
                and value.get('instrument')=='ETH-USD' and value.get('role')=='INDEX'
                and value.get('snapshot_id')==CORE and value.get('bar_open_ms')==at-MINUTE
                and value.get('event_ms')==expected.event_ms and value.get('known_ms')==expected.known_ms
                and value.get('availability')==AVAILABILITY and value.get('publication_lag_ms')==0
                and type(value.get('price')) is str and Decimal(value['price'])==Decimal(expected.price),
                'F3_REFERENCE_REAL_READER_PAST_PRICE_OR_KNOWLEDGE_DRIFT')
            checks.append(dict(as_of_ms=at,event_ms=value['event_ms'],known_ms=value['known_ms'],price=value['price']))
        record=dict(interval=interval,rows=count,semantic_sha256=own.hexdigest(),
            reader_checks=checks,owned_batch_rows_peak=peak_rows,owned_batch_bytes_peak=peak_bytes)
        reports.append(record);digest.update(json.dumps(record,sort_keys=True,separators=(',',':')).encode()+b'\n')
    intervals=support['intervals']
    negative=[intervals[0]['asof_start_ms']-1,
        (intervals[0]['asof_end_ms']+intervals[1]['asof_start_ms'])//2,
        intervals[-1]['asof_end_ms']]
    rejected=[]
    for at in negative:
        guard()
        try:probe(at)
        except OkxHistoryUnavailable as exc:
            require('OUTSIDE_ACCEPTED_CORE_HISTORY_COVERAGE' in str(exc),
                'F3_REFERENCE_NEGATIVE_PROBE_MUST_BE_COVERAGE_NOT_HASH_OR_MANIFEST_FAILURE')
            rejected.append(dict(as_of_ms=at,reason=str(exc)))
        else:require(False,'F3_REFERENCE_NO_SILENT_BRIDGE_FUTURE_BOOTSTRAP_OR_FORWARD_FILL')
    guard()
    return dict(status='F3_CALLBACK_ALL_REFERENCE_ROWS_CHECKED_NOT_EXECUTION_ATTESTATION',
        intervals=reports,rows=sum(r['rows'] for r in reports),
        semantic_sha256=digest.hexdigest(),negative_coverage_probes=rejected,
        reference_snapshot_sha256=CORE,book_snapshot_sha256=BOOK,
        continuous_between_intervals=False,actual_pinned_payload_attested=False,
        book_coverage_proven=False,full_h07_accepted=False,consumer_released=False)


def audit_public_reference(root,*,guard):
    """Actual reader adapter, callable only inside a separately qualified worker.

    No provider, private-state access or unbounded pandas materialization.
    Full original part hashes remain owned by the existing public reader.
    Caller independently measures limits/profile/terminal and user identities.
    """
    from loaders.okx_history import OkxMarketHistory,resolve
    require(isinstance(root,Path) and root.is_absolute() and root.resolve()==root
        and root.is_dir() and callable(guard),'F3_REFERENCE_PHYSICAL_PUBLIC_ROOT')
    guard();core,pin=resolve(root,CORE);require(pin==CORE,'F3_REFERENCE_EXACT_RELEASED_DESCRIPTOR')
    market=OkxMarketHistory(storage_root=root)
    def batches(start,end):
        for batch in market.iter_batches(kind='index',identities=['ETH-USD'],bar='1m',
                start_date=stamp(start),end_date=stamp(end),end_exclusive=True,
                snapshot_id=CORE,check_val=True,target_bytes=65536):
            guard();require(0<batch.num_rows<=400 and batch.get_total_buffer_size()<=65536,
                'F3_REFERENCE_REAL_OWNED_ARROW_BOUND')
            yield dict(rows=batch.to_pylist(),owned_bytes=batch.get_total_buffer_size())
    def probe(at):
        guard();return market.index_asof(instrument='ETH-USD',as_of=stamp(at),
            snapshot_id=CORE,max_reference_age_ms=60001)
    result=audit_grids(core,batches=batches,probe=probe,guard=guard)
    result.update(input_route='MANIFEST_PINNED_PUBLIC_READERS_NOT_PRIVATE_STATE',
        physical_source_route_used=True,actual_kernel_attested=False,actual_user_attested=False)
    return result
