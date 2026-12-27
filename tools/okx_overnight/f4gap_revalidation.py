"""Fresh source verification inside the ONE admitted recovery transaction.

The six-hour window is never moved after seeing responses. Exactly20 latest
native pages must still prove the whole frozen grid and a fresh watermark.
These GETs use the same market/day/cycle caps, not another probe invocation.
"""
import hashlib

from collectors.okx.venue_bars import require, METRIC_ROUTES
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.f4gap_probe import CORE5,KINDS,STEP,inspect


def items(windows):
    chosen=[w for w in windows if w.bootstrap is not None]
    require(len(chosen)==20 and {(w.frontier.instrument.inst_id,w.frontier.kind) for w in chosen}
        =={(base+'-USDT-SWAP',kind) for base in CORE5 for kind in KINDS}
        and len({encoded(w.bootstrap.document()) for w in chosen})==1,
        'F4GAP_ONE_FROZEN_ISLAND_FOR_ALL_TWENTY_STREAMS_BEFORE_GET')
    for w in chosen:w.request()
    return tuple(dict(variant='latest',kind=w.frontier.kind,
        instrument=__import__('dataclasses').asdict(w.frontier.instrument),
        path=METRIC_ROUTES[w.frontier.kind],
        params=dict(instId=w.frontier.instrument.inst_id,period='5m',limit='100')) for w in chosen)


def check(records,windows,*,now_ms):
    planned=items(windows);first=next(w for w in windows if w.bootstrap is not None)
    expected={(v['instrument']['inst_id'],v['kind']) for v in planned}
    require(type(records) is list and len(records)==20
        and len({(r['inst_id'],r['kind']) for r in records})==20
        and {(r['inst_id'],r['kind']) for r in records}==expected,
        'F4GAP_ALL_TWENTY_FRESH_NATIVE_SOURCE_OBSERVATIONS')
    required=set(range(first.start_ms,first.end_ms,STEP))
    require(type(now_ms) is int and all(r['variant']=='latest'
        and type(r['observed_ms']) is int and 0<r['observed_ms']<=now_ms
        and r['eof'] is False and r['coverage_accepted'] is False
        and r['timestamps_ms'] and required<=set(r['timestamps_ms']) for r in records),
        'F4GAP_REVALIDATION_FULL_FROZEN_GRID_NO_SHIFT_OR_EMPTY_FEATURE')
    watermark=min(r['max_ms']+STEP for r in records)
    require(first.end_ms<=watermark and now_ms-120000-watermark<=1800000,
        'F4GAP_REVALIDATED_COMMON_NATIVE_WATERMARK_MUST_BE_FRESH')
    return dict(status='F4GAP_FRESH_SOURCE_REVALIDATED_FIXED_GRID_NOT_RELEASE',
        bootstrap=first.bootstrap.document(),watermark_end_ms=watermark,observed_ms=now_ms,
        observations=records,observations_sha256=hashlib.sha256(encoded(records)).hexdigest(),
        window_moved=False,new_probe_invocation=False,consumer_released=False)


def run(wire,*,pace):
    require(wire.bootstrap_validation is None and not wire._gap_revalidation_started,
        'F4GAP_ONE_REVALIDATION_NO_TRANSACTION_RETRY')
    plan=items(wire.venue_windows);wire._gap_revalidation_started=True
    from tools.okx_overnight.f4_production18_phase import SourcePhase
    phase=SourcePhase('metrics_revalidation');records=[]
    wire._gap_revalidation_open=True
    try:
        with phase.scope():
            for item in plan:
                pace();phase.check(force=True)
                result=wire.get(item['path'],item['params'])
                records.append(inspect(item,result));phase.check(force=True)
            proof=check(records,wire.venue_windows,now_ms=wire.clock_ms())
            wire.bootstrap_validation=proof
    finally:wire._gap_revalidation_open=False
    return dict(proof,phase=phase.check(force=True))
