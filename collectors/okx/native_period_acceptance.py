"""Full released-period policy + bounded held/replay evidence, never a release.

Callable only: no import-time I/O/registration. A finite normal-slot runner
must attest source, real user, execution profile and aggregate resource caps.
Keep one day's reference/member data; never materialize the full book/month.
"""
from decimal import Decimal,localcontext
import hashlib
import json
from pathlib import Path

from .native_selection_acceptance import DAY,MINUTE,audit_held_result,pin,require,stamp
from .native_presence_acceptance import NativePresenceOracle,audit_released_presence_day


def audit_released_period(root, *, start_ms,end_ms,reference_pin,book_pin,guard,emit):
    """Every minute's windows on all30 days; four reader views per day."""
    require(isinstance(root,Path) and type(start_ms) is int and type(end_ms) is int
        and start_ms % DAY == end_ms % DAY == 0 and end_ms-start_ms == 30*DAY
        and pin(reference_pin) and pin(book_pin) and callable(guard) and callable(emit),
        'FULL30_EXACT_PERIOD_PINS_AND_CALLBACKS')
    reports=[];previous=start_ms;digest=hashlib.sha256()
    oracle=NativePresenceOracle(reference_pin=reference_pin,book_pin=book_pin,guard=guard)
    for start in range(start_ms,end_ms,DAY):
        guard()
        report=audit_released_presence_day(root,oracle=oracle,start_ms=start,end_ms=start+DAY,
            reference_pin=reference_pin,book_pin=book_pin,guard=guard)
        require(report['start_ms']==previous and report['end_ms']==start+DAY
            and report['reference_minutes']==1440 and len(report['reader_comparisons'])==4
            and report['reference_snapshot_id']==reference_pin and report['book_snapshot_id']==book_pin
            and report['full_h07_accepted'] is False and report['consumer_released'] is False
            and report['cross_day_presence_oracle'] is True
            and report['book_payload_route_used'] is False, 'FULL30_DAY_RESULT_BINDING')
        digest.update(json.dumps(report,sort_keys=True,separators=(',',':')).encode()+b'\n')
        reports.append(report);previous=report['end_ms'];emit(report)
    guard()
    return dict(status='FULL30_NATIVE_WINDOWS_AND120_READER_VIEWS_CHECKED_NOT_H07_COMPLETION',
        start_ms=start_ms,end_ms=end_ms,days=len(reports),reference_minutes=30*1440,
        actual_reader_views=sum(len(r['reader_comparisons']) for r in reports),
        member_days=sum(r['member_days_in_current_partition'] for r in reports),
        causal_windows=sum(r['causal_windows'] for r in reports),
        reference_snapshot_id=reference_pin,book_snapshot_id=book_pin,
        period_digest_sha256=digest.hexdigest(),day_reports=reports,
        actual_two_user_gate=False,full_h07_accepted=False,consumer_released=False,
        book_payload_route_used=False,cross_day_presence_oracle=True)


def held_case(root, *, day_ms,reference_pin,book_pin,guard):
    """One real inside/outside pair; no entry-universe DTE/right truncation.

    The hold-end constraint chooses a bounded TEST pair, not a production
    selection filter. First presence/snapshot is past-only; factor vintages
    and continuously executable held quotes remain unproven by inventory.
    """
    from loaders.okx_derivative_books import derivative_identity,resolve_bundle
    from loaders.okx_history import OkxMarketHistory
    from loaders.okx_options import HistoricalOptionChain
    from loaders.okx_replay import _pinned_json
    require(type(day_ms) is int and day_ms % DAY == 0 and pin(reference_pin) and pin(book_pin),
        'HELD_SAMPLE_DAY_AND_PINS')
    at=day_ms+12*3600000
    # Last released day never crosses into an unaccepted tomorrow.
    final_day=1793664000000  #03Nov2026 UTC
    end=min(day_ms+26*3600000,final_day+DAY)
    require(1791158400000<=day_ms<=final_day and at<end,'HELD_SAMPLE_INSIDE_RELEASED_PERIOD')
    guard();book,actual=resolve_bundle(root,book_pin)
    require(actual==book_pin,'HELD_BOOK_PIN')
    basename='ETH-USD-optionchain-'+stamp(day_ms)[:10]+'.json'
    refs={r['path']:r for item in book['instruments'].values() for r in item['segments']
        if r['path'].rsplit('/',1)[-1]==basename}
    require(len(refs)==1,'HELD_EXACT_PUBLIC_DAY')
    guard();_,document=_pinned_json(root,next(iter(refs.values())))
    reference=OkxMarketHistory(storage_root=root).index_asof(instrument='ETH-USD',
        as_of=stamp(at),snapshot_id=reference_pin)
    with localcontext() as context:
        context.prec=90;price=Decimal(reference['price']);low=price*Decimal('.8');high=price*Decimal('1.2')
    chosen={}
    for name,member in sorted(document['members'].items()):
        identity=derivative_identity(name)
        if (identity is None or identity['inst_type']!='OPTION' or member.get('status')!='PASS'
                or member['first_ms']>at or identity['nominal_expiry_ms']<end
                or not any(s['ts_ms']<=at for s in member['snapshots'])):continue
        role='inside' if low<=Decimal(identity['strike'])<=high else 'outside'
        chosen.setdefault(role,dict(instrument=name,member=member))
        if len(chosen)==2:break
    require(set(chosen)=={'inside','outside'},'HELD_REAL_INSIDE_AND_OUTSIDE_PAIR_REQUIRED')
    ids=[chosen[k]['instrument'] for k in ('inside','outside')]
    guard();result=HistoricalOptionChain(storage_root=root).select_asof(venue='OKX',underlying='ETH',
        settlement_scope='coin',as_of=stamp(at),held_instruments=ids,hold_end=stamp(end),
        reference_snapshot_id=reference_pin,book_snapshot_id=book_pin,check_val=True)
    proofs=[audit_held_result(result,instrument=name,start_ms=at,end_ms=end,
        reference_pin=reference_pin,book_pin=book_pin) for name in ids]
    require([r['entry_eligible'] for r in proofs]==[True,False],'HELD_CORRIDOR_CLASSIFICATION')
    guard()
    return dict(day_ms=day_ms,start_ms=at,end_ms=end,proofs=proofs,
        instruments=ids,source_reference=next(iter(refs.values())),
        full_h07_accepted=False),chosen


def replay_witness(root, *, instrument,start_ms,end_ms,book_pin,guard):
    """Real complete bounded state/cancel/cursor/as-of-BBO equivalence.

    Original day hashes remain enabled on EVERY reader construction; the
    caller must budget those full hashes, not just returned few milliseconds.
    """
    from loaders.okx_archive import OkxArchiveError
    from loaders.okx_derivative_books import quote_row
    from loaders.okx_options import HistoricalOptionChain
    from loaders.okx_replay import HistoricalOrderBook
    require(type(start_ms) is int and type(end_ms) is int and 0<end_ms-start_ms<=MINUTE
        and pin(book_pin) and callable(guard),'BOUNDED_HELD_PAYLOAD_REQUEST')
    request=dict(venue='OKX',instruments=[instrument],start_date=stamp(start_ms),
        end_date=stamp(end_ms),end_exclusive=True,depth=100,check_val=True,
        target_bytes=65536,snapshot_id=book_pin)
    def checked(batch):
        guard()
        require(batch.get_total_buffer_size()<=65536 and 1<=batch.num_rows<=64,
            'HELD_BOUNDED_PAYLOAD_BATCH')
        meta=batch.schema.metadata or {}
        require(meta.get(b'quantity_unit')==b'CONTRACTS' and meta.get(b'price_ccy')==b'ETH'
            and meta.get(b'economic_conversion')==b'false'
            and meta.get(b'source_time_semantics')==b'ARCHIVE_PUSH_TIME',
            'HELD_PAYLOAD_EXACT_NATIVE_METADATA')
        rows=batch.to_pylist()
        require(all(r['instrument']==instrument and start_ms<=r['event_ts_ms']<end_ms
            and len(r['bids'])<=100 and len(r['asks'])<=100 for r in rows),'HELD_PAYLOAD_ID_RANGE_DEPTH')
        return rows
    def read(after=None):
        rows=[]
        guard()
        with HistoricalOrderBook(storage_root=root).open_replay(**request,after=after) as replay:
            for batch in replay.iter_batches(max_rows=64):
                rows.extend(checked(batch));require(len(rows)<=64,'HELD_PAYLOAD_NO_TRUNCATION')
        guard();return rows
    baseline=read();require(bool(baseline),'HELD_POSITIVE_PAYLOAD_WITNESS_REQUIRED')
    guard()
    with HistoricalOrderBook(storage_root=root).open_replay(**request) as replay:
        iterator=replay.iter_batches(max_rows=1)
        try:first=checked(next(iterator));cursor=replay.continuation
        finally:iterator.close()
    require(isinstance(cursor,str) and 0<len(cursor)<=8192,'HELD_REAL_EXCLUSIVE_CURSOR')
    resumed=read(after=cursor)
    require(first+resumed==baseline,'HELD_CANCEL_RESUME_EXACT_ORDER_AND_STATE')
    changed=dict(request,end_date=stamp(end_ms+1))
    try:
        guard()
        with HistoricalOrderBook(storage_root=root).open_replay(**changed,after=cursor) as replay:
            next(replay.iter_batches(max_rows=1),None)
    except OkxArchiveError as exc:
        require('invalid derivative continuation' in str(exc),'HELD_CURSOR_REJECTION_MUST_BE_QUERY_BINDING')
    else:require(False,'HELD_CURSOR_CANNOT_CHANGE_QUERY')
    guard();at=end_ms-1
    frame=HistoricalOptionChain(storage_root=root).load_asof(venue='OKX',underlying='ETH',
        settlement_scope='coin',as_of=stamp(at),quote_source='observed',
        max_quote_age_ms=MINUTE,selection_policy='explicit_instruments',instruments=[instrument],
        snapshot_id=book_pin,check_val=True)
    require(len(frame)==1,'HELD_EXPLICIT_OBSERVED_BBO_REQUIRED')
    last=baseline[-1]
    levels=lambda key:[(r['price'],r['quantity'],r['order_count']) for r in last[key]]
    expected=quote_row(instrument,last['event_ts_ms'],levels('bids'),levels('asks'),snapshot_id=book_pin)
    actual=frame.iloc[0].to_dict()
    require(all(actual.get(k)==v for k,v in expected.items() if k!='source_cursor'),
        'HELD_OBSERVED_QUOTE_MATCHES_LAST_PAST_REPLAY_STATE')
    require(all(actual.get(k) is None or isinstance(actual[k],Decimal)
        for k in ('bid_price','ask_price','bid_quantity','ask_quantity')),'HELD_NO_FLOAT_OR_PADDED_QUOTES')
    guard()
    return dict(instrument=instrument,start_ms=start_ms,end_ms=end_ms,rows=len(baseline),
        resumed_rows=len(resumed),cursor_exact=True,cursor_query_mismatch_rejected=True,
        bounded_batch_bytes=65536,maximum_rows=64,observed_bbo_matches=True,
        executable_bbo=bool(actual['executable_bbo']),quantity_unit='CONTRACTS',price_ccy='ETH',
        quote_source='observed',economic_conversion=False,venue_sequence_continuity=False,
        source_time_semantics='ARCHIVE_PUSH_TIME',
        row_digest_sha256=hashlib.sha256(json.dumps(baseline,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        full_h07_accepted=False,actual_two_user_gate=False)
