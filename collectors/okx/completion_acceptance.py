"""Actual CORE30 multi-leg ACK/resume and finite capacity/operation acceptance.

The engine is deliberately a schema-conformance fixture, NOT deployed QuantBT.
"""
import datetime as dt
import hashlib
import json
from pathlib import Path
import shutil
import time

from loaders.okx_adapter import OkxIncrementalAdapter, canonical
from loaders.okx_replay import HistoricalDataCoverage
from .continuation import capacity_plan, two_leg_report
from .numeric_archive import atomic_json, sha


def run(storage, output):
    storage, output = Path(storage), Path(output)
    packet = json.loads((output/'packet.json').read_text())
    authority = storage/'_primus_metadata/release_manifest.json'
    started = time.monotonic()
    def guard():
        if sha(authority) != packet['prior_manifest_sha256']:
            raise RuntimeError('canonical metadata changed during offline read')
        health = json.loads(Path('/monitor/discord_monitor.json').read_text())
        age = time.time()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
        if not 0 <= age <= 180 or health['status'] != 'pass' or health.get('blocked_checks'):
            raise RuntimeError('monitor gate')
        if time.monotonic()-started > 1200 or shutil.disk_usage(output).free < 105*1024**3:
            raise RuntimeError('finite acceptance budget')
    request = dict(venue='OKX', start_date='2026-10-20T00:00:01Z', end_date='2026-10-20T00:00:05Z',
                   end_exclusive=True, depth=100, check_val=True)
    identity = dict(instruments=['BETH-ETH', 'ETH-USDT'], run_id='H05_ACTUAL_INPUT_SCHEMA_FIXTURE',
                    engine_version='SCHEMA_FIXTURE_NOT_QUANTBT', engine_config_sha256='a'*64,
                    max_age_ms=300000, max_skew_ms=300000, missing_policy='mark_invalid')
    engine = dict(engine_version=identity['engine_version'], config_sha256='a'*64,
                  portfolio={}, orders=[dict(id='FIXTURE_OPEN_ORDER_RETAINED')], rolling=[],
                  timers=[], financial={}, rng=['DETERMINISTIC_FIXTURE'])
    def consume(*, target=256*1024, checkpoint=None, stop_first=False, supplied_digest=None):
        guard()
        digest = supplied_digest or hashlib.sha256()
        count = valid = 0
        first_ms = last_ms = None
        issues = {}
        last = checkpoint
        with OkxIncrementalAdapter(storage_root=storage).open_replay(**request, **identity,
                target_bytes=target, checkpoint=checkpoint) as replay:
            for batch in replay:
                guard()
                for frame in batch.frames:
                    if any(b.known_ms > frame.event.known_ms for b in frame.books):
                        raise RuntimeError('actual future leakage')
                    digest.update(canonical(dict(event=frame.event.document(),
                        books=[b.document() for b in frame.books], valid=frame.valid, issues=frame.issues))+b'\n')
                    count += 1; valid += int(frame.valid)
                    first_ms=frame.event.known_ms if first_ms is None else first_ms
                    last_ms=frame.event.known_ms
                    for issue in frame.issues:
                        issues[issue] = issues.get(issue, 0)+1
                last = replay.ack(batch.batch_id, engine_checkpoint=engine,
                    output_commit=dict(run_id=identity['run_id'], sequence=batch.sequence, sha256=digest.hexdigest()))
                if stop_first:
                    # Read/fetch an extra batch and deliberately do not ACK it.
                    # Resuming must replay this input from the last complete ACK.
                    fetched = next(replay, None)
                    return dict(rows=count, valid=valid, digest=digest, checkpoint=last,
                                unacked_rows=0 if fetched is None else len(fetched.frames), issues=issues,
                                first_ms=first_ms,last_ms=last_ms)
        return dict(rows=count, valid=valid, digest=digest, checkpoint=last, issues=issues,
                    first_ms=first_ms,last_ms=last_ms)
    whole = consume(target=8*1024**2)
    small = consume()
    if whole['rows'] == 0 or whole['valid'] == 0 or whole['rows'] != small['rows'] or whole['digest'].digest() != small['digest'].digest():
        raise RuntimeError('actual multi-leg chunk targets differ')
    first = consume(stop_first=True)
    rest = consume(checkpoint=first['checkpoint'], supplied_digest=first['digest'])
    if first['rows']+rest['rows'] != whole['rows'] or rest['digest'].digest() != whole['digest'].digest():
        raise RuntimeError('actual multi-leg crash/ACK/resume differs')
    # Native unit reports remain separate from financial conversion/external engine.
    coverage = {name: HistoricalDataCoverage(storage_root=storage).check(dict(request, instruments=[name])).as_dict()
                for name in identity['instruments']}
    basic = two_leg_report(coverage, [])
    basic.update(events=whole['rows'], eligible_views=whole['valid'], invalid_views=whole['rows']-whole['valid'],
                 issues=whole['issues'], requested_freshness_ms=300000,
                 first_ms=whole['first_ms'],last_ms=whole['last_ms'],
                 requested_skew_ms=300000, timing_policy='ARCHIVE_PUSH_TIME_ASSUMPTION')
    # Use accepted actual core bytes, not a ZIP-vs-Parquet compression assumption.
    canonical_bytes = 18918285584
    # Raw bytes from accepted immutable receipts (read-only storage, no private ACL).
    raw_bytes, parts = 0, 0
    release = json.loads(authority.read_text())
    entry = next(d for d in release['datasets'] if d['dataset_id'] == 'okx_orderbook_v1')
    bundle = json.loads((storage/entry['release_index_reference']['path']).read_text())
    for instrument in bundle['instruments'].values():
        book = json.loads((storage/instrument['manifest_reference']['path']).read_text())
        for ref in book['segments']:
            doc = json.loads((storage/ref['path']).read_text())
            raw_bytes += doc['raw']['raw_bytes']; parts += 1
    target_days = (dt.date(2026,11,4)-dt.date(2025,1,1)).days
    capacity = capacity_plan(free_bytes=shutil.disk_usage(output).free, reserve_bytes=105*1024**3,
        measured_days=30, canonical_bytes=canonical_bytes, raw_bytes=raw_bytes,
        target_days=target_days, temporary_bytes=4*1024**3)
    report = dict(status='REAL_DATA_SIDE_MULTI_LEG_ACK_RESUME_PASS', rows=whole['rows'],
                  digest=whole['digest'].hexdigest(), resumed_rows=rest['rows'],
                  deliberately_unacked_rows=first['unacked_rows'], input_parts_inventory=parts,
                  book_bundle=basic, capacity=capacity,
                  external_engine='NOT_RUN_QUANTBT_UPGRADE_OWNS_COUNTERPART',
                  canonical_mutations=0, raw_deleted=0)
    if 'capture_input' in packet:
        from .completion_candidates import run as check_candidates
        candidates = check_candidates('/capture', output, storage, packet=packet, guard=guard)
        report['core_candidates'] = {k:candidates[k] for k in ('status','rows','parquet_bytes','instrument_revisions','actual_current_rule_smokes')}
    pilot = Path('/prior-pilot')
    derivatives = []
    for family in ('ETH-USD-futureschain', 'ETH-USD-optionchain'):
        path = pilot/(family+'-2026-11-01')/'result.json'
        doc = json.loads(path.read_text())
        if doc.get('replay_qualified') is not False or doc.get('consumer_released') is not False:
            raise RuntimeError('historical pilot qualification changed unexpectedly')
        derivatives.append(dict(family=family, day='2026-11-01', source_receipt_sha256=sha(path),
            rows=doc['rows'], members=len(doc['members']),
            native_instruments=[m['instrument'] for m in doc['members']],
            transport='EXACT_NUMERIC_PILOT_PREVIOUSLY_COMPLETED', native_replay='NOT_QUALIFIED',
            historical_contract_factors='UNAVAILABLE_FROM_CURRENT_REGISTRY'))
    report['derivatives_inventory'] = derivatives
    atomic_json(output/'real-incremental.json', report)
    return report
