"""Clean compatibility helpers for okx_core_history_v1 with Core-5 settled funding series.

Allows live F4 eth-rest and canary cycles to read, rotate, and extend both the
original 8 ETH CORE_SCOPE series and the 4 additional Core-5 USDT-SWAP settled
funding series (BTC, SOL, BNB, DOGE) without altering tools/okx_overnight/ or
collectors/okx/.
"""
from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from dataclasses import asdict, replace
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import time
import urllib.parse

import pyarrow as pa
import pyarrow.parquet as pq

from collectors.okx.catalog import QualificationError, exact_decimal
from collectors.okx.client import decode_envelope, public_get
from collectors.okx.history_snapshot import project_snapshot
from collectors.okx.history_storage import numeric_row, schema as history_schema
from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.venue_bars import MINUTE, require
from collectors.okx.venue_journal import encoded
from loaders.okx_history import CONTRACT as CORE_CONTRACT, _History, interval_profiles
from loaders.okx_liquidity import _path
from tools.okx_overnight import f4rm_bounded_plan, f4rm_rotation
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.f4_production18_wire_wall import WireWall
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge as CoreBridge
from tools.okx_overnight.f_finish_f4_core_window import bounded_window
from tools.okx_overnight.f_finish_f4_history_public import CORE_ID, CORE_SCOPE, PublicHistory, reconcile_core
from tools.okx_overnight.f_finish_f4_release import public_json
from tools.okx_overnight.f_finish_f4_trades import TradesBridge

MIB = 1024**2
FUNDING_SETTLE_MS = 8 * 3600 * 1000
FUNDING_SETTLE_LAG_MS = 5 * 60 * 1000
EXTRA_CORE5_FUNDING = frozenset(
    (('funding', f'{b}-USDT-SWAP') for b in ('BTC', 'SOL', 'BNB', 'DOGE'))
)
ALLOWED_CORE_SCOPE = CORE_SCOPE | EXTRA_CORE5_FUNDING


def compat_filters(profile: dict) -> dict:
    """Validate and extract exact role filter keys for CORE_SCOPE and Core-5 funding."""
    require(
        isinstance(profile, dict) and (profile.get('kind'), profile.get('identity')) in ALLOWED_CORE_SCOPE,
        'F4_CORE_COMPAT_UNSUPPORTED_PROFILE',
    )
    keys = {
        'index': ('bar', 'price_role'),
        'funding': ('series_kind',),
        'borrow': ('rate_role', 'native_rate_basis', 'product_scope'),
        'trades': (),
    }[profile['kind']]
    return {key: profile[key] for key in keys}


def load_compat_core_profiles(pub: PublicHistory) -> tuple[list[dict], str, dict]:
    """Load and validate okx_core_history_v1 bundle accepting CORE_SCOPE + EXTRA_CORE5_FUNDING."""
    body, pin = pub.descriptor(CORE_ID)
    series = body.get('series')
    require(
        body.get('status') == 'PASS'
        and body.get('contract') == CORE_CONTRACT
        and isinstance(series, list)
        and 0 < len(series) <= 32,
        'F4_CORE_COMPAT_INVALID_BUNDLE',
    )
    for profile in series:
        compat_filters(profile)
    pub.check()
    return series, pin, body


def has_extra_core5_profiles(series: list[dict]) -> bool:
    return any((p.get('kind'), p.get('identity')) in EXTRA_CORE5_FUNDING for p in series)


def compat_core_tasks(profiles: list[dict], *, now_ms: int) -> tuple[list[dict], dict]:
    """Build ongoing eth-rest tasks preserving original 8 CORE_SCOPE + liquidity and adding Core-5 funding."""
    orig = [p for p in profiles if (p['kind'], p['identity']) in CORE_SCOPE]
    tasks, lookup = f4rm_bounded_plan.core_tasks(orig, now_ms=now_ms)

    extra = [p for p in profiles if (p['kind'], p['identity']) in EXTRA_CORE5_FUNDING]
    latest_extra = [
        p
        for p in extra
        if not any(
            q['kind'] == p['kind']
            and q['identity'] == p['identity']
            and compat_filters(q) == compat_filters(p)
            and q['end_ms'] > p['end_ms']
            for q in extra
        )
    ]
    for p in latest_extra:
        due = now_ms >= p['last_event_ms'] + FUNDING_SETTLE_MS + FUNDING_SETTLE_LAG_MS
        t = f4rm_rotation.task('core', f"{p['kind']}/{p['identity']}", can_extend=due)
        tasks.append(t)
        lookup[t['key']] = (p['kind'], p['identity'])
    return tasks, lookup


def compat_core_rows(pub: PublicHistory, profile: dict, start: int, end: int) -> dict:
    """Read bounded core history rows via _History.iter_batches using bundle compatibility."""
    profiles, pin, _ = load_compat_core_profiles(pub)
    selected = compat_filters(profile)
    require(
        profile in profiles
        and isinstance(start, int)
        and isinstance(end, int)
        and start < end
        and profile['start_ms'] <= start < end <= profile['end_ms'],
        'F4_CORE_COMPAT_EXACT_INTERVAL_RANGE',
    )
    require(
        interval_profiles(dict(series=profiles), kind=profile['kind'], identity=profile['identity'], start=start, end=end, filters=selected)
        == [profile],
        'F4_CORE_COMPAT_SINGLE_INTERVAL',
    )
    refs = [r for r in profile['parts'] if r['max_ms'] >= start and r['min_ms'] < end]
    proof = pub._parts(refs)
    pub.check()
    reader = _History(storage_root=pub.root)
    rows = []
    for batch in _History.iter_batches(
        reader,
        kind=profile['kind'],
        identities=[profile['identity']],
        start_date=dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(milliseconds=start),
        end_date=dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(milliseconds=end),
        end_exclusive=True,
        snapshot_id=pin,
        check_val=True,
        target_bytes=256 * 1024,
        **selected,
    ):
        require(batch.schema.equals(history_schema(), check_metadata=True), 'F4_CORE_COMPAT_SCHEMA')
        pub.charge('decode_bytes', batch.get_total_buffer_size())
        rows.extend(batch.to_pylist())
        require(len(rows) <= 1200, 'F4_CORE_COMPAT_1200_ROW_CAP')
        pub.check()
    pub._unchanged(proof)
    if profile['kind'] == 'index':
        require(
            start % MINUTE == end % MINUTE == 0
            and [r['event_ts_ms'] for r in rows] == list(range(start, end, MINUTE)),
            'F4_CORE_COMPAT_INDEX_GRID',
        )
    return dict(
        rows=rows,
        profile=profile,
        snapshot_sha256=pin,
        physical=proof,
        original_sdk_exercised=True,
        full_history_certified=False,
        consumer_released=False,
    )


def compat_core_tails(pub: PublicHistory, *, selected_roles: set[tuple[str, str]] | None = None, now_ms: int | None = None) -> list[dict]:
    """Inspect latest physical tail row for CORE_SCOPE and EXTRA_CORE5_FUNDING profiles."""
    profiles, _, _ = load_compat_core_profiles(pub)
    require(
        selected_roles is None or (isinstance(selected_roles, set) and selected_roles <= ALLOWED_CORE_SCOPE),
        'F4_CORE_COMPAT_SELECTED_ROLES',
    )
    results = []
    for p in profiles:
        role = (p['kind'], p['identity'])
        if selected_roles is not None and role not in selected_roles:
            continue
        require(
            isinstance(p.get('last_event_ms'), int) and p['start_ms'] <= p['last_event_ms'] < p['end_ms'],
            'F4_CORE_COMPAT_LAST_EVENT_BOUND',
        )
        start = max(p['start_ms'], p['end_ms'] - 5 * MINUTE) if p['kind'] == 'index' else p['last_event_ms']
        end = p['end_ms'] if p['kind'] == 'index' else p['last_event_ms'] + 1
        value = compat_core_rows(pub, p, start, end)
        require(
            value['rows'] and value['rows'][-1]['event_ts_ms'] == p['last_event_ms'],
            'F4_CORE_COMPAT_LAST_EVENT_EXISTS',
        )
        is_latest = not any(
            q['kind'] == p['kind']
            and q['identity'] == p['identity']
            and compat_filters(q) == compat_filters(p)
            and q['end_ms'] > p['end_ms']
            for q in profiles
        )
        if role in EXTRA_CORE5_FUNDING and now_ms is not None:
            is_latest = is_latest and (now_ms >= p['last_event_ms'] + FUNDING_SETTLE_MS + FUNDING_SETTLE_LAG_MS)
        value['may_extend_latest_interval'] = is_latest
        results.append(value)
    return results


def normalize_settlement_funding_row(
    row: dict,
    *,
    instrument: str,
    observed_ms: int,
    source_sha256: str,
    source_endpoint: str,
    source_rate_field: str,
    event_ts_ms: int,
    native_rate_raw: str,
    predicted_rate_raw: str | None = None,
) -> dict:
    """Normalize a settled OKX funding record into the exact hmd-okx-core-history-v1 dict shape."""
    native_dec = exact_decimal(native_rate_raw)
    pred_dec = None if predicted_rate_raw in ('', None) else exact_decimal(predicted_rate_raw)
    return dict(
        venue='OKX',
        entity='OKX_GLOBAL_PUBLIC',
        instrument=instrument,
        currency=None,
        event_ts_ms=event_ts_ms,
        observed_at_ms=observed_ms,
        known_from_ms=event_ts_ms,
        known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
        source_endpoint=source_endpoint,
        source_sha256=source_sha256,
        native_rate=str(native_dec),
        native_rate_basis='PER_SETTLEMENT',
        rate_role='settled_funding',
        series_kind='settlement',
        source_rate_field=source_rate_field,
        predicted_rate_retrospective=None if pred_dec is None else str(pred_dec),
        capacity_observed=False,
        raw_json=json.dumps(row, sort_keys=True, separators=(',', ':')),
        event_key=hashlib.sha256(json.dumps(['funding', instrument, event_ts_ms]).encode()).hexdigest(),
    )


def prepare_orig_core(bridge, public: PublicHistory, profile: dict, destination: Path, *, prefix: str, guard, charge, limits=None) -> dict:
    """Compat equivalent of f_finish_f4_core_candidate.prepare for CORE_SCOPE profiles inside a 13-series bundle."""
    require(
        type(bridge) in {CoreBridge, TradesBridge}
        and isinstance(public, PublicHistory)
        and callable(guard)
        and callable(charge),
        'F4_CORE_COMPAT_BRIDGE_CONTEXT',
    )
    p = PurePosixPath(prefix)
    require(
        isinstance(prefix, str)
        and len(prefix) <= 512
        and '\\' not in prefix
        and str(p) == prefix
        and not p.is_absolute()
        and '..' not in p.parts
        and prefix.startswith('crypto/okx/core_history/'),
        'F4_CORE_COMPAT_PREFIX',
    )
    guard()
    public.check()
    request = bridge.request
    profiles, pin, _ = load_compat_core_profiles(public)
    require(
        profile in profiles
        and request.kind == profile['kind']
        and request.identity == profile['identity']
        and profile['start_ms'] <= request.start_ms < profile['end_ms'] < request.end_ms
        and bounded_window(request),
        'F4_CORE_COMPAT_OVERLAP_RANGE',
    )
    require(
        not any(
            q['kind'] == profile['kind']
            and q['identity'] == profile['identity']
            and compat_filters(q) == compat_filters(profile)
            and q['end_ms'] > profile['end_ms']
            for q in profiles
        ),
        'F4_CORE_COMPAT_LATEST_INTERVAL_ONLY',
    )
    if type(bridge) is CoreBridge:
        require(request.kind in {'index', 'funding', 'borrow'} and limits is not None, 'F4_CORE_COMPAT_CORE_LIMITS')
        audit = CoreBridge.audit_source(bridge, limits=limits)
    else:
        require(request.kind == 'trades' and limits is None, 'F4_CORE_COMPAT_TRADES')
        audit = TradesBridge.audit_source(bridge)

    old = compat_core_rows(public, profile, request.start_ms, profile['end_ms'])
    flt = compat_filters(profile)
    require(all(all(r.get(k) == v for k, v in flt.items()) for r in audit['rows']), 'F4_CORE_COMPAT_FILTERS')
    overlap = reconcile_core(request, audit['rows'], old['rows'], old_end_ms=profile['end_ms'])
    delta = overlap['new_rows']
    result = dict(
        status='F4_PRIVATE_CORE_DELTA_NOT_RELEASE',
        predecessor_bundle_sha256=pin,
        predecessor_profile=deepcopy(profile),
        source_audit=audit['report'],
        source_request=asdict(request),
        public_overlap=dict(
            snapshot_sha256=old['snapshot_sha256'],
            physical=old['physical'],
            rows=len(old['rows']),
            original_sdk_exercised=old['original_sdk_exercised'],
        ),
        overlap_rows=overlap['overlap_rows'],
        new_rows=len(delta),
        new_profile=None,
        old_acquisition_preserved=True,
        source_history_complete=False,
        actual_terminal_user_cas_gates_required=True,
        consumer_released=False,
        accepted_frontier_advanced=False,
    )
    if not delta:
        if request.kind == 'trades':
            from tools.okx_overnight.f_finish_f4_trade_window import sizing_hint
            result['next_trade_sizing_hint'] = sizing_hint(profile, request, audit['report'])
        public.check()
        guard()
        return result

    target = Path(destination)
    require(
        target.is_absolute()
        and not target.exists()
        and not target.is_symlink()
        and target.parent.resolve() == target.parent
        and target.parent.stat().st_dev == public.root.stat().st_dev
        and not target.is_relative_to(public.root)
        and not target.is_relative_to(bridge.original.root),
        'F4_CORE_COMPAT_OUTPUT_TARGET',
    )
    before = bridge.original.db.total_changes
    charge('read_bytes', 32 * MIB)
    charge('decode_bytes', 24 * MIB)
    projected = project_snapshot(
        bridge.original.root,
        target,
        replace(request, start_ms=profile['end_ms']),
        guard=guard,
        max_parts=4,
        max_rows=1200,
        read_cap=32 * MIB,
        output_cap=64 * MIB,
        group_rows=400,
    )
    rows, refs, weight = [], [], 0
    for ref in projected['parts']:
        guard()
        relative = ref['path']
        path = target / relative
        require(
            Path(relative).name == relative
            and path.resolve() == path
            and path.stat().st_size == ref['bytes']
            and 0 < ref['bytes'] <= 16 * MIB
            and sha(path) == ref['sha256'],
            'F4_CORE_COMPAT_PROJECTED_PART',
        )
        charge('read_bytes', 3 * ref['bytes'])
        with pq.ParquetFile(path, thrift_string_size_limit=MIB, thrift_container_size_limit=8192) as part:
            require(
                part.schema_arrow.equals(history_schema(), check_metadata=True)
                and part.num_row_groups == 1
                and part.metadata.num_rows == ref['rows'] <= 400
                and 0 < part.metadata.row_group(0).total_byte_size <= 8 * MIB,
                'F4_CORE_COMPAT_PART_SCHEMA',
            )
            table = part.read(use_threads=False)
        require(table.get_total_buffer_size() <= 8 * MIB, 'F4_CORE_COMPAT_ARROW_CAP')
        charge('decode_bytes', table.get_total_buffer_size())
        rows.extend(table.to_pylist())
        weight += ref['bytes']
        require(len(rows) <= 1200 and weight <= 32 * MIB, 'F4_CORE_COMPAT_OUTPUT_CAP')
        refs.append(dict(ref, path=prefix + '/' + relative))
    require(rows == delta and projected['rows'] == len(delta) and before == bridge.original.db.total_changes, 'F4_CORE_COMPAT_EXACT_DELTA')
    if request.kind == 'index':
        require(projected['coverage_status'] == 'REQUESTED_MINUTES_COMPLETE', 'F4_CORE_COMPAT_INDEX_COMPLETE')
    new = deepcopy(profile)
    new.update(
        end_ms=request.end_ms,
        last_event_ms=rows[-1]['event_ts_ms'],
        rows=profile['rows'] + len(rows),
        parts=deepcopy(profile['parts']) + refs,
        acquisition_status=bridge.original.state(bridge.binding)['status'],
        coverage_basis='EXACT_CLOSED_MINUTES' if request.kind == 'index' else 'OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF',
    )
    require(len(new['parts']) <= 8192, 'F4_CORE_COMPAT_PART_BOUND')
    result.update(new_profile=new, projection=projected, private_projection_path=str(target), public_prefix=prefix)
    public.check()
    guard()
    return result


def prepare_extra_funding(
    public: PublicHistory,
    profile: dict,
    destination: Path,
    *,
    prefix: str,
    now_ms: int,
    pace,
    shared,
    cycle_id: str,
    guard,
    getter=None,
) -> dict:
    """Fetch, overlap-check, and project settled tail funding rows for BTC/SOL/BNB/DOGE-USDT-SWAP."""
    require((profile['kind'], profile['identity']) in EXTRA_CORE5_FUNDING, 'F4_CORE_COMPAT_NOT_EXTRA_FUNDING')
    profiles, pin, _ = load_compat_core_profiles(public)
    require(profile in profiles, 'F4_CORE_COMPAT_PROFILE_NOT_IN_BUNDLE')
    inst = profile['identity']

    if now_ms < profile['last_event_ms'] + FUNDING_SETTLE_MS + FUNDING_SETTLE_LAG_MS:
        return dict(
            status='F4_PRIVATE_CORE_DELTA_NOT_RELEASE',
            predecessor_bundle_sha256=pin,
            predecessor_profile=deepcopy(profile),
            overlap_rows=0,
            new_rows=0,
            new_profile=None,
            consumer_released=False,
        )

    pace()
    url = 'https://openapi.okx.com/api/v5/public/funding-rate-history?' + urllib.parse.urlencode(
        {'instId': inst, 'limit': '100'}
    )
    if getter is not None:
        raw, headers = getter(url, 15, 2 * MIB)
    else:
        raw, headers = WireWall(shared.db, cycle_id).run(lambda _: public_get(url, 15, 2 * MIB))
    require(headers.get('http_status') == 200, f'F4_CORE_COMPAT_FUNDING_HTTP:{headers.get("http_status")}')
    observed_ms = max(now_ms, int(time.time() * 1000))
    shared.clock(observed_ms)
    data = decode_envelope(raw)
    resp_sha = hashlib.sha256(encoded(data)).hexdigest()

    last_ev = profile['last_event_ms']
    overlap_rec = next((r for r in data if int(r['fundingTime']) == last_ev), None)
    require(overlap_rec is not None, f'F4_CORE_COMPAT_FUNDING_OVERLAP_MISSING:{inst}:{last_ev}')
    old = compat_core_rows(public, profile, last_ev, last_ev + 1)
    require(len(old['rows']) == 1, f'F4_CORE_COMPAT_FUNDING_OLD_ROW_MISSING:{inst}:{last_ev}')
    require(
        old['rows'][0]['native_rate'] == exact_decimal(overlap_rec['realizedRate']),
        f'F4_CORE_COMPAT_FUNDING_OVERLAP_MISMATCH:{inst}:{old["rows"][0]["native_rate"]}!={overlap_rec.get("realizedRate")}',
    )

    newer = [
        r
        for r in data
        if int(r['fundingTime']) > last_ev
        and int(r['fundingTime']) <= now_ms
        and r.get('realizedRate') not in ('', None)
    ]
    newer.sort(key=lambda r: int(r['fundingTime']))
    if not newer:
        return dict(
            status='F4_PRIVATE_CORE_DELTA_NOT_RELEASE',
            predecessor_bundle_sha256=pin,
            predecessor_profile=deepcopy(profile),
            source_audit=dict(status='CORE_COMPAT_EXTRA_FUNDING_NO_NEW', response_sha256=resp_sha),
            overlap_rows=1,
            new_rows=0,
            new_profile=None,
            consumer_released=False,
        )

    require(len(newer) <= 400, f'F4_CORE_COMPAT_FUNDING_BOUND:{len(newer)}')
    typed_rows = []
    seen_ts = set()
    for r in newer:
        ts = int(r['fundingTime'])
        require(ts not in seen_ts and r.get('instId') == inst, f'F4_CORE_COMPAT_FUNDING_BAD_ITEM:{inst}')
        seen_ts.add(ts)
        norm = normalize_settlement_funding_row(
            r,
            instrument=inst,
            observed_ms=observed_ms,
            source_sha256=resp_sha,
            source_endpoint='/api/v5/public/funding-rate-history',
            source_rate_field='realizedRate',
            event_ts_ms=ts,
            native_rate_raw=r['realizedRate'],
            predicted_rate_raw=r.get('fundingRate'),
        )
        typed_rows.append(numeric_row(norm))

    target = Path(destination)
    require(not target.exists(), f'F4_CORE_COMPAT_DEST_EXISTS:{target}')
    target.mkdir(mode=0o700, parents=True)
    part_path = target / 'part-000000.parquet'
    table = pa.Table.from_pylist(typed_rows, schema=history_schema())
    require(table.get_total_buffer_size() <= 8 * MIB, 'F4_CORE_COMPAT_FUNDING_ARROW_CAP')
    with part_path.open('xb') as handle:
        pq.write_table(table, handle, compression='zstd', compression_level=6, row_group_size=4096, write_statistics=True)
        handle.flush()
        os.fsync(handle.fileno())
    with pq.ParquetFile(part_path) as pf:
        require(pf.schema_arrow.equals(history_schema(), check_metadata=True) and pf.read(use_threads=False).equals(table, check_metadata=True),
                'F4_CORE_COMPAT_FUNDING_READBACK')
    sync_dir(target)
    part_sha = sha(part_path)
    part_bytes = part_path.stat().st_size

    new_part = dict(
        path=f'{prefix}/part-000000.parquet',
        sha256=part_sha,
        bytes=part_bytes,
        rows=len(typed_rows),
        min_ms=typed_rows[0]['event_ts_ms'],
        max_ms=typed_rows[-1]['event_ts_ms'],
        min_trade_id=0,
        max_trade_id=0,
        source_page_sha256=resp_sha,
    )
    new_profile = deepcopy(profile)
    new_profile.update(
        end_ms=typed_rows[-1]['event_ts_ms'] + MINUTE,
        last_event_ms=typed_rows[-1]['event_ts_ms'],
        rows=profile['rows'] + len(typed_rows),
        parts=deepcopy(profile['parts']) + [new_part],
        acquisition_status='REQUEST_BOUNDARY_REACHED',
        coverage_basis='OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF',
    )
    require(len(new_profile['parts']) <= 8192, 'F4_CORE_COMPAT_PART_BOUND')
    guard()
    return dict(
        status='F4_PRIVATE_CORE_DELTA_NOT_RELEASE',
        predecessor_bundle_sha256=pin,
        predecessor_profile=deepcopy(profile),
        source_audit=dict(status='CORE_COMPAT_EXTRA_FUNDING_SETTLED', response_sha256=resp_sha, rows=len(typed_rows)),
        overlap_rows=1,
        new_rows=len(typed_rows),
        new_profile=new_profile,
        private_projection_path=str(target),
        public_prefix=prefix,
        consumer_released=False,
        accepted_frontier_advanced=False,
    )


class CompatCoreBundle:
    """Patch changed CORE_SCOPE or EXTRA_CORE5_FUNDING profiles while preserving all other series."""

    def __init__(self, public: PublicHistory):
        self.public = public
        _, self.pin, self.original = load_compat_core_profiles(public)
        self.body = deepcopy(self.original)
        self.changes: list[dict] = []
        self.keys: set[str] = set()
        self.closed = False

    def append(self, candidate: dict) -> None:
        self.public.check()
        require(
            not self.closed
            and isinstance(candidate, dict)
            and candidate.get('status') == 'F4_PRIVATE_CORE_DELTA_NOT_RELEASE'
            and candidate.get('predecessor_bundle_sha256') == self.pin
            and candidate.get('consumer_released') is False,
            'F4_CORE_COMPAT_BUNDLE_APPEND',
        )
        old = candidate['predecessor_profile']
        key = hashlib.sha256(encoded(old)).hexdigest()
        require(key not in self.keys and old in self.original['series'], 'F4_CORE_COMPAT_PROFILE_ONCE')
        self.keys.add(key)
        if candidate.get('new_profile') is not None:
            pos = self.original['series'].index(old)
            self.body['series'][pos] = deepcopy(candidate['new_profile'])
        self.changes.append(deepcopy(candidate))
        require(len(self.changes) <= 32, 'F4_CORE_COMPAT_BUNDLE_CAP')

    def finish(self, destination: Path, *, prefix: str, guard, charge) -> dict:
        self.public.check()
        guard()
        require(not self.closed and bool(self.changes), 'F4_CORE_COMPAT_FINISH_ONCE')
        path = Path(destination)
        require(
            path.is_absolute()
            and not path.exists()
            and path.parent.resolve() == path.parent
            and path.parent.stat().st_dev == self.public.root.stat().st_dev
            and not path.is_relative_to(self.public.root),
            'F4_CORE_COMPAT_BUNDLE_DEST',
        )
        changes = []
        for change in self.changes:
            value = deepcopy(change)
            value.pop('private_projection_path', None)
            value['retained_capture_evidence_sha256'] = hashlib.sha256(encoded(change)).hexdigest()
            changes.append(value)
        proof = dict(
            status='F4_PRIVATE_INCREMENTAL_CORE_SOURCE_OVERLAP_NOT_RELEASE',
            predecessor_bundle_sha256=self.pin,
            changes=changes,
            original_qualification_reference_preserved=True,
            fresh_all_history_readback=False,
            actual_terminal_user_cas_gates_required=True,
            consumer_released=False,
        )
        raw = encoded(proof)
        require(len(raw) <= 2 * MIB, 'F4_CORE_COMPAT_PROOF_BOUND')
        public_json(raw)
        self.body.update(
            predecessor_bundle_sha256=self.pin,
            incremental_source_reference=dict(path=prefix + '/incremental-source.json', sha256=hashlib.sha256(raw).hexdigest()),
        )
        bundle_raw = encoded(self.body)
        require(len(bundle_raw) <= 4 * MIB, 'F4_CORE_COMPAT_BUNDLE_BOUND')
        public_json(bundle_raw)
        path.mkdir(mode=0o700)
        exclusive_json(path / 'incremental-source.json', proof)
        exclusive_json(path / 'bundle.json', self.body)
        charge('output_bytes', sum(p.stat().st_size for p in path.iterdir()))
        self.public.check()
        guard()
        self.closed = True
        return dict(
            status='F4_PRIVATE_CORE_BUNDLE_SHADOW_NOT_RELEASE',
            descriptor=dict(path=prefix + '/bundle.json', sha256=sha(path / 'bundle.json')),
            predecessor_bundle_sha256=self.pin,
            patched_intervals=sum(c['new_rows'] > 0 for c in self.changes),
            old_history_rewritten=False,
            consumer_released=False,
        )
