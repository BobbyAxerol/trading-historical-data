"""Pinned-container worker for clean F4 modes: canary, venue, eth-rest, eth-archive."""
from __future__ import annotations

from collections import OrderedDict
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time
import urllib.parse

from collectors.okx.catalog import QualificationError, strict_json
from collectors.okx.client import decode_envelope, public_get
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.history_operations import CycleLimits
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import DAY, MINUTE, Instrument, METRIC_ROUTES, RATIO_FIELDS, require
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
from collectors.okx.venue_journal import VenueJournal, encoded
from collectors.okx.venue_native_rest import CORE5, NativeMinuteJournal
from loaders.okx_venue import DAILY_ID, METRICS_ID, OHLCV_ID

from tools.okx_f4_clean import core_compat, venue_compat
from tools.okx_f4_clean.state import (
    ACTIVATION,
    ARCHIVE_STATE_PATH,
    CERT_PATH,
    HINTS_PATH,
    LEDGER_PATH,
    ROTATION_PATH,
    SCOPE,
    STATE_ROOT,
    STORAGE_FREE_FLOOR,
    atomic_write_json,
    check_host_floors,
    load_certificate,
    open_shared_ledger,
)
from tools.okx_overnight import (
    f4gap_bootstrap,
    f4gap_probe,
    f4gap_revalidation,
    f4rm_bounded_plan,
    f4rm_rotation,
    f_finish_f4_core_candidate as core_candidate,
    f_finish_f4_nitro as nitro_mod,
    f_finish_f4_readiness as readiness,
    f_finish_f4_release as release,
    f_finish_f4_rfq as rfq_mod,
    f_finish_f4_stage as venue_stage,
    f_finish_f4_venue_candidate as venue_candidate,
    n04_budget as daily,
    n04_cycle,
)
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight.f4_production18_wire_wall import WireWall
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge as CoreBridge
from tools.okx_overnight.f_finish_f4_core_window import span_limit
from tools.okx_overnight.f_finish_f4_cycle import SPREAD, core_request, native_windows
from tools.okx_overnight.f_finish_f4_cycle_liquidity import CycleLiquidity
from tools.okx_overnight.f_finish_f4_history_public import CORE_SCOPE, PublicHistory
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_ongoing import Admission, CycleLedger
from tools.okx_overnight.f_finish_f4_pauses import Registry, Series
from tools.okx_overnight.f_finish_f4_public import CycleReaders
from tools.okx_overnight.f_finish_f4_trades import TradesBridge
from tools.okx_overnight.f_finish_f4_venue import Frontier, VenueWire, Window
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

MIB = 1024**2
CANONICAL = Path('/canonical')


def _probe_metrics_bootstrap(shared: daily.DailyLedger, pauses: Registry, *, now_ms: int, cycle: str) -> dict:
    """Collect a fresh 20-GET latest metrics proof for CORE5 using paced public_get."""
    records = []
    old_empty = [dict(inst_id=b + '-USDT-SWAP', kind=k) for b in CORE5 for k in f4gap_probe.KINDS]
    for base in CORE5:
        inst = Instrument(base + '-USDT-SWAP', 'SWAP', base, 'USDT')
        for kind in f4gap_probe.KINDS:
            path = METRIC_ROUTES[kind]
            params = dict(instId=inst.inst_id, period='5m', limit='100')
            last = shared.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()[0]
            cur_ms = int(time.time() * 1000)
            delay = 0 if last is None else max(0, last + 1010 - cur_ms)
            if delay:
                time.sleep(delay / 1000.0)
            url = 'https://openapi.okx.com' + path + '?' + urllib.parse.urlencode(sorted(params.items()))
            raw, headers = public_get(url, 15, f4gap_probe.MAX_RESPONSE)
            require(headers.get('http_status') == 200, f'F4_CLEAN_METRICS_PROBE_HTTP:{headers.get("http_status")}')
            observed = int(time.time() * 1000)
            shared.clock(observed)
            token = hashlib.sha256(encoded([cycle, path, params, observed])).hexdigest()
            receipt = dict(observed_at_ms=observed, http_status=200, bytes=len(raw),
                           response_sha256=hashlib.sha256(raw).hexdigest())
            res = dict(rows=decode_envelope(raw), raw=raw, receipt=receipt, token=token)
            item = dict(variant='latest', kind=kind, instrument=asdict(inst), path=path, params=params)
            records.append(f4gap_probe.inspect(item, res))
    proof = f4gap_probe.latest_source_proof(records, now_ms=int(time.time() * 1000), old_empty=old_empty)
    require(proof['status'] == 'SOURCE_PROOF_ONLY_NOT_COMMISSIONING' and not proof['faults'],
            f"F4_CLEAN_METRICS_PROBE_INCOMPLETE:{proof.get('faults')}")
    return proof


def _metrics_needs_bootstrap(frontiers: list[dict], *, now_ms: int) -> bool:
    """Return True if okx_futures_metrics_5m_v1 frontier is older than 10 days (outside OKX Rubik retention)."""
    for item in frontiers:
        f = item['frontier']
        if f['kind'] == 'open_interest' and now_ms - f['certified_end_ms'] > 10 * DAY:
            return True
    return False


def _run_venues(
    *,
    storage: Path,
    cycle_dir: Path,
    candidate_dir: Path,
    cycle_id: str,
    manifest_sha: str,
    entries: dict,
    descriptors: dict,
    windows: list[Window],
    extra_minute_symbols: list[str] | tuple[str, ...] = (),
    compat_metrics_symbols: list[str] | tuple[str, ...] = (),
    compat_daily_symbols: list[str] | tuple[str, ...] = (),
    ledger,
    shared: daily.DailyLedger,
    pauses: Registry,
    deadline_ms: int,
    now_ms: int,
    rotating_daily: bool,
    guard,
    charge,
    emit,
    pace,
    wire_root: Path,
) -> tuple[list[dict], list[dict]]:
    if not windows and not extra_minute_symbols and not compat_metrics_symbols and not compat_daily_symbols:
        return [], []
    groups: OrderedDict[tuple[str, str], list[Window]] = OrderedDict()
    for w in windows:
        groups.setdefault((w.document()['dataset_id'], w.frontier.instrument.inst_id), []).append(w)

    wire = None
    if windows:
        wire = VenueWire(
            venue_windows=tuple(windows),
            pauses=pauses,
            catalogue=(),
            spreads=(SPREAD,),
            native_pages=(),
            ledger=ledger,
            root=wire_root,
            cycle=cycle_id,
            clock_ms=lambda: int(time.time() * 1000),
            guard=guard,
            growth=lambda: shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0],
        )
        if any(w.bootstrap is not None for w in windows):
            reval = f4gap_revalidation.run(wire, pace=pace)
            exclusive_json(cycle_dir / 'metrics-bootstrap-revalidation.json', reval)

    results = []
    skipped = []
    with ExitStack() as stack:
        readers = stack.enter_context(CycleReaders(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge))
        indexes: dict[str, TailIndex] = {}
        reports: dict[str, list] = {}

        def ensure_index(dataset: str) -> TailIndex:
            if dataset not in indexes:
                family = 'metrics' if dataset == METRICS_ID else 'ohlcv'
                prefix = f'crypto/okx/{family}/dataset={dataset}/snapshot=f4-{cycle_id}'
                idx = TailIndex(
                    storage,
                    candidate_dir,
                    dataset_id=dataset,
                    snapshot_sha256=entries[dataset]['release_index_reference']['sha256'],
                    index=descriptors[dataset]['index'],
                    prefix=prefix,
                    ranking_day_ms=None,
                    guard=guard,
                    charge=charge,
                    rotating_daily=(dataset == DAILY_ID and rotating_daily),
                )
                indexes[dataset] = idx
                stack.callback(idx.close)
                reports[dataset] = []
            return indexes[dataset]

        for (dataset, _), vals in groups.items():
            ensure_index(dataset)

        for (dataset, identity), vals in groups.items():
            vals_tuple = tuple(vals)
            try:
                venue_candidate.grouped.group(vals_tuple)
                with ExitStack() as grp_stack:
                    cls = NativeMinuteJournal if dataset == OHLCV_ID else VenueJournalDailyV2 if dataset == DAILY_ID else VenueJournal
                    journals = []
                    for w in vals_tuple:
                        binding = hashlib.sha256(encoded(asdict(w.request()))).hexdigest()
                        j = grp_stack.enter_context(cls(cycle_dir / f'venue-{dataset}' / binding, guard=guard))
                        journals.append(j)
                    for j, w in zip(journals, vals_tuple):
                        venue_stage.stage(
                            j, w, cycle=cycle_id, wire=wire, pauses=pauses,
                            deadline_ms=deadline_ms, max_pages=3, guard=guard, emit=emit,
                            now_ms=lambda: int(time.time() * 1000),
                        )
                    val = venue_candidate.prepare(
                        indexes[dataset], tuple(journals), vals_tuple,
                        storage=storage, manifest_sha256=manifest_sha, wire=wire, cycle=cycle_id,
                        deadline_ms=deadline_ms, max_pages=3, guard=guard, charge=charge, read_context=readers,
                    )
                reports[dataset].append(val)
            except Exception as exc:
                # Isolate per-instrument source unavailability (e.g. delisted daily spot/swap)
                # without fabricating zero rows or dropping healthy series.
                skipped.append(dict(dataset_id=dataset, instrument=identity, error=f'{type(exc).__name__}:{exc}'))
                emit(dict(dataset=dataset, instrument=identity, status='SKIPPED_UNRESOLVED', error=str(exc)))

        for inst_id in extra_minute_symbols:
            try:
                idx = ensure_index(OHLCV_ID)
                val = venue_compat.extend_extra_minute(
                    idx,
                    storage=storage,
                    manifest_sha=manifest_sha,
                    readers=readers,
                    instrument_id=inst_id,
                    now_ms=now_ms,
                    pace=pace,
                    shared=shared,
                    cycle_id=cycle_id,
                    guard=guard,
                    charge=charge,
                )
                if val.get('new_rows', 0) > 0:
                    reports[OHLCV_ID].append(val)
            except Exception as exc:
                skipped.append(dict(dataset_id=OHLCV_ID, instrument=inst_id, error=f'{type(exc).__name__}:{exc}'))
                emit(dict(dataset=OHLCV_ID, instrument=inst_id, status='SKIPPED_UNRESOLVED', error=str(exc)))

        for inst_id in compat_metrics_symbols:
            try:
                idx = ensure_index(METRICS_ID)
                val = venue_compat.extend_metrics_5m(
                    idx,
                    storage=storage,
                    manifest_sha=manifest_sha,
                    readers=readers,
                    instrument_id=inst_id,
                    now_ms=now_ms,
                    pace=pace,
                    shared=shared,
                    cycle_id=cycle_id,
                    guard=guard,
                    charge=charge,
                    max_pages=4,
                )
                if val.get('new_rows', 0) > 0:
                    reports[METRICS_ID].append(val)
            except Exception as exc:
                skipped.append(dict(dataset_id=METRICS_ID, instrument=inst_id, error=f'{type(exc).__name__}:{exc}'))
                emit(dict(dataset=METRICS_ID, instrument=inst_id, status='SKIPPED_UNRESOLVED', error=str(exc)))

        for inst_id in compat_daily_symbols:
            try:
                idx = ensure_index(DAILY_ID)
                val = venue_compat.extend_daily_tail(
                    idx,
                    storage=storage,
                    manifest_sha=manifest_sha,
                    readers=readers,
                    instrument_id=inst_id,
                    now_ms=now_ms,
                    pace=pace,
                    shared=shared,
                    cycle_id=cycle_id,
                    guard=guard,
                    charge=charge,
                )
                if val.get('new_rows', 0) > 0:
                    reports[DAILY_ID].append(val)
            except Exception as exc:
                skipped.append(dict(dataset_id=DAILY_ID, instrument=inst_id, error=f'{type(exc).__name__}:{exc}'))
                emit(dict(dataset=DAILY_ID, instrument=inst_id, status='SKIPPED_UNRESOLVED', error=str(exc)))

        for dataset, idx in list(indexes.items()):
            if not idx.touched:
                continue
            if dataset == DAILY_ID and rotating_daily:
                idx.finalize_daily_rotation(readers, now_ms=now_ms)
            receipt = idx.finish()
            body = deepcopy(descriptors[dataset])
            bootstrap_wins = [w for w in windows if w.bootstrap is not None and w.document()['dataset_id'] == dataset]
            if bootstrap_wins:
                gaps = {w.frontier.instrument.inst_id: f4gap_bootstrap.gap(w) for w in bootstrap_wins}
                body['quality'] = dict(
                    body['quality'],
                    source_history_complete=False,
                    source_disposition='SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS',
                    historical_gaps=gaps,
                    continuous_between_intervals=False,
                )
            proof = dict(
                status='F4_PRIVATE_VENUE_ORIGINAL_CAPTURE_AND_PUBLIC_OVERLAP',
                predecessor_sha256=idx.snapshot,
                groups=reports[dataset],
                index=receipt,
                consumer_released=False,
                actual_terminal_user_cas_required=True,
            )
            raw = encoded(proof)
            release.public_json(raw)
            exclusive_bytes(idx.folder / 'incremental-source.json', raw)
            body.update(
                index=receipt['index'],
                predecessor_sha256=idx.snapshot,
                private_candidate_not_released=True,
                incremental_source_reference=dict(
                    path=idx.prefix + '/incremental-source.json',
                    sha256=sha(idx.folder / 'incremental-source.json'),
                ),
            )
            exclusive_json(idx.folder / 'release.json', body)
            results.append(dict(
                dataset_id=dataset,
                index=receipt,
                descriptor=dict(path=idx.prefix + '/release.json', sha256=sha(idx.folder / 'release.json')),
            ))
    return results, skipped


def _bounded_core_request(profile: dict, *, now_ms: int, trade_hint: dict | None):
    try:
        req = core_request(profile, now_ms=now_ms, trade_hint=trade_hint)
    except QualificationError as exc:
        if trade_hint is not None and 'F4_TRADE_SIZE_HINT_BOUND_TO_EXACT_PUBLIC_PROFILE_NOT_AUTHORITY' in str(exc):
            req = core_request(profile, now_ms=now_ms, trade_hint=None)
        else:
            raise
    if req is not None and req.kind == 'borrow' and req.end_ms - req.start_ms > 10 * DAY:
        # Hourly borrow series return 1 row/hour; 14 days (336h) exceeds the 3-page (300-row) cap.
        from dataclasses import replace
        req = replace(req, end_ms=max(profile['end_ms'] + 60_000, min(req.end_ms, req.start_ms + 10 * DAY)))
    return req


def _build_core_requests(profiles: list[dict], *, hints: dict, now_ms: int) -> list[tuple[dict, object]]:
    reqs = []
    for p in profiles:
        if (p['kind'], p['identity']) in core_compat.EXTRA_CORE5_FUNDING:
            due = now_ms >= p['last_event_ms'] + core_compat.FUNDING_SETTLE_MS + core_compat.FUNDING_SETTLE_LAG_MS
            reqs.append((p, 'EXTRA_FUNDING' if due else None))
        else:
            th = hints.get(p['identity']) if p['kind'] == 'trades' else None
            reqs.append((p, _bounded_core_request(p, now_ms=now_ms, trade_hint=th)))
    return reqs


def _run_core(
    *,
    storage: Path,
    cycle_dir: Path,
    cycle_id: str,
    manifest_sha: str,
    profiles: list[dict],
    hints: dict,
    ledger,
    shared: daily.DailyLedger,
    pauses: Registry,
    deadline_ms: int,
    now_ms: int,
    guard,
    charge,
    emit,
    pace,
    wire_root: Path,
) -> dict:
    requests = _build_core_requests(profiles, hints=hints, now_ms=now_ms)
    if not any(r is not None for _, r in requests):
        return dict(status='IDLE_NO_NEW_CLOSED_WINDOW', bundle=None, changes=[], next_trade_sizing_hints={}, skipped=[])

    results = []
    core_skipped = []
    with PublicHistory(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge) as public:
        use_compat = hasattr(public, 'descriptor') and core_compat.has_extra_core5_profiles(
            public.descriptor(core_compat.CORE_ID)[0].get('series', [])
        )
        bundle = core_compat.CompatCoreBundle(public) if use_compat else core_candidate.CoreBundle(public)
        for number, (profile, req) in enumerate(requests):
            if req is None:
                continue
            try:
                prefix = f'crypto/okx/core_history/version=v1/snapshot=f4-{cycle_id}/tail-{number}'
                if req == 'EXTRA_FUNDING':
                    res = core_compat.prepare_extra_funding(
                        public,
                        profile,
                        cycle_dir / f'core-delta-{number}',
                        prefix=prefix,
                        now_ms=now_ms,
                        pace=pace,
                        shared=shared,
                        cycle_id=cycle_id,
                        guard=guard,
                    )
                    bundle.append(res)
                    results.append(res)
                    continue

                with HistoryJournal(cycle_dir / f'core-{number}', guard=guard, strict_trade_boundary=(req.kind == 'trades')) as journal:
                    if req.kind == 'trades':
                        box = {}
                        def wf(page, _box=box):
                            return VenueWire(
                                venue_windows=(), pauses=pauses, catalogue=(), spreads=(SPREAD,),
                                native_pages=(page,), native_authenticate=_box['bridge'].authenticate_page,
                                core_windows=(), ledger=ledger, root=wire_root, cycle=cycle_id,
                                clock_ms=lambda: int(time.time() * 1000), guard=guard,
                                growth=lambda: shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0],
                            )
                        bridge = TradesBridge(journal, req, cycle=cycle_id, wire_factory=wf, guard=guard, charge=charge, max_pages=3)
                        box['bridge'] = bridge
                        limits = None
                        for _ in range(3):
                            pace()
                            bridge.step()
                            if bridge._state()['status'] in {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}:
                                break
                        if bridge._state()['status'] != 'REQUEST_BOUNDARY_REACHED':
                            results.append(dict(
                                predecessor_profile=profile,
                                new_rows=0,
                                skipped_reason=f"TRADES_UNRESOLVED:{bridge._state()['status']}",
                            ))
                            continue
                    else:
                        wire = VenueWire(
                            venue_windows=(), pauses=pauses, catalogue=(), spreads=(SPREAD,),
                            native_pages=(), core_windows=(req,), ledger=ledger, root=wire_root,
                            cycle=cycle_id, clock_ms=lambda: int(time.time() * 1000), guard=guard,
                            growth=lambda: shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0],
                        )
                        bridge = CoreBridge(journal, req, wire=wire, cycle=cycle_id, guard=guard, charge=charge)
                        limits = CycleLimits(3, 6 * MIB, deadline_ms)
                        n04_cycle.stage(bridge.journal, req, cycle_id=cycle_id, limits=limits, wire=bridge.wire,
                                        guard=guard, emit=emit, now_ms=lambda: int(time.time() * 1000))
                    prep_fn = core_compat.prepare_orig_core if use_compat else core_candidate.prepare
                    res = prep_fn(
                        bridge, public, profile, cycle_dir / f'core-delta-{number}',
                        prefix=prefix, guard=guard, charge=charge, limits=limits,
                    )
                    bundle.append(res)
                    results.append(res)
            except Exception as exc:
                series_id = f"{profile['kind']}:{profile['identity']}"
                err = f'{type(exc).__name__}:{exc}'
                core_skipped.append(dict(dataset_id='okx_core_history_v1', instrument=series_id, error=err))
                results.append(dict(predecessor_profile=profile, new_rows=0, skipped_reason=f'CORE_SERIES_UNRESOLVED:{err}'))
                emit(dict(dataset='okx_core_history_v1', instrument=series_id, status='SKIPPED_UNRESOLVED', error=str(exc)))
        if not any(r['new_rows'] for r in results):
            next_hints = {r['predecessor_profile']['identity']: r['next_trade_sizing_hint']
                          for r in results if r.get('next_trade_sizing_hint') is not None}
            return dict(status='IDLE_NO_NEW_ROWS', bundle=None, changes=results, next_trade_sizing_hints=next_hints, skipped=core_skipped)
        final = bundle.finish(
            cycle_dir / 'core-bundle',
            prefix=f'crypto/okx/core_history/version=v1/snapshot=f4-{cycle_id}',
            guard=guard,
            charge=charge,
        )
    next_hints = {r['predecessor_profile']['identity']: r['next_trade_sizing_hint']
                  for r in results if r.get('next_trade_sizing_hint') is not None}
    return dict(
        bundle=final,
        changes=results,
        next_trade_sizing_hints=next_hints,
        skipped=core_skipped,
        private_metadata_path=str(cycle_dir / 'core-bundle'),
    )


def _run_liquidity(
    *,
    storage: Path,
    cycle_dir: Path,
    cycle_id: str,
    manifest_sha: str,
    pages: tuple[NativePage, ...],
    ledger,
    shared: daily.DailyLedger,
    pauses: Registry,
    guard,
    charge,
    emit,
    pace,
    wire_root: Path,
) -> dict:
    if not pages:
        return dict(status='IDLE_NO_NEW_CLOSED_WINDOW', new_rows=0)
    store = IncrementalLiquidityStore(cycle_dir / 'liquidity-source', dict(kind='F4_CLEAN_CYCLE', cycle=cycle_id))
    try:
        with PublicHistory(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge) as public:
            composed = CycleLiquidity(store, public, cycle_dir / 'liquidity-candidate', cycle=cycle_id, guard=guard, charge=charge)
            with composed:
                for page in pages:
                    cls = rfq_mod.Bridge if page.kind == 'rfq_packages' else nitro_mod.Bridge
                    box = {}
                    def wf(pg, _box=box):
                        return VenueWire(
                            venue_windows=(), pauses=pauses, catalogue=(), spreads=(SPREAD,),
                            native_pages=(pg,), native_authenticate=_box['bridge'].authenticate_page,
                            core_windows=(), ledger=ledger, root=wire_root, cycle=cycle_id,
                            clock_ms=lambda: int(time.time() * 1000), guard=guard,
                            growth=lambda: shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0],
                        )
                    with cls(store, page, base=composed.base, cycle=cycle_id, wire_factory=wf,
                             guard=guard, charge=charge, max_pages=64 if cls is rfq_mod.Bridge else 3) as bridge:
                        box['bridge'] = bridge
                        for _ in range(bridge.max_pages):
                            nxt = bridge.next_page()
                            if nxt is None:
                                break
                            pace()
                            bridge.capture(nxt)
                            emit(bridge._report(bridge._state(), replay=False))
                        writer = _original_writer()
                        for _ in range(256):
                            guard()
                            if not writer(store, guard, force=True):
                                break
                        require(not store.db.execute('SELECT 1 FROM records WHERE part IS NULL LIMIT 1').fetchone(),
                                'F4_CLEAN_LIQUIDITY_PARTS_WRITTEN')
                        composed.stage(bridge)
                return composed.finish(
                    prefix=f'crypto/okx/liquidity/version=v1/snapshot=f4-{cycle_id}',
                    snapshot_id=f'f4-{cycle_id}',
                )
    finally:
        store.db.close()


def _check_archive_day(storage: Path, *, now_ms: int) -> dict:
    """Check if new closed ETH book archive day is available after published 2026-11-03."""
    manifest = strict_json((storage / '_primus_metadata/release_manifest.json').read_bytes())
    entries = {d['dataset_id']: d for d in manifest['datasets']}
    ob_ref = entries['okx_orderbook_v1']['release_index_reference']
    ob_bundle = strict_json((storage / ob_ref['path']).read_bytes())
    covered_end = max(int(s.get('end_ms', 1793750400000)) for s in ob_bundle.get('series', [{}])) if ob_bundle.get('series') else 1793750400000
    # 2026-11-04 00:00 UTC = 1793750400000
    last_day = ARCHIVE_STATE_PATH.read_text() if ARCHIVE_STATE_PATH.exists() else None
    last_checked_ms = json.loads(last_day)['last_day_ms'] if last_day else 1793664000000
    next_day_ms = max(covered_end, last_checked_ms + DAY)
    closed_today_ms = (now_ms // DAY) * DAY
    if next_day_ms >= closed_today_ms:
        return dict(status='IDLE_NO_NEW_ARCHIVE_DAY', next_day_ms=next_day_ms, closed_today_ms=closed_today_ms)
    # Check module-4 catalog for next_day_ms or latest available closed day (yesterday)
    target_ms = closed_today_ms - DAY
    url = 'https://www.okx.com/api/v5/public/market-data-history?' + urllib.parse.urlencode({
        'module': '4', 'instType': 'SPOT', 'instIdList': 'ETH-USDT', 'dateAggrType': 'daily',
        'begin': str(target_ms), 'end': str(target_ms),
    })
    raw, headers = public_get(url, 15, 1024**2)
    require(headers.get('http_status') == 200, f'F4_ARCHIVE_CATALOG_HTTP:{headers.get("http_status")}')
    payload = json.loads(raw.decode())
    details = payload.get('data', [{}])[0].get('details', []) if payload.get('data') else []
    day_str = datetime.fromtimestamp(target_ms / 1000, tz=timezone.utc).strftime('%Y-%m-%d')
    return dict(
        status='ARCHIVE_DAY_CATALOG_CHECKED',
        checked_day=day_str,
        checked_day_ms=target_ms,
        available_files=len(details),
        sample_filename=details[0].get('groupDetails', [{}])[0].get('filename') if details else None,
        provider_requests=1,
    )


def _clean_native_windows(pub, *, now_ms: int, selected_kinds: set[str] | None = None) -> tuple[tuple, list[dict]]:
    """Build native liquidity windows with a 7-day RFQ batch cap while keeping Nitro bounds intact."""
    pages: list = []
    proofs: list[dict] = []
    if selected_kinds is None or 'rfq_packages' in selected_kinds:
        rfq = PublicHistory.liquidity_tail(pub, 'rfq_package', 'ETH_PACKAGE')
        stamp = rfq['last_observed_event_ms']
        start = max(1, stamp - 5 * MINUTE)
        end = min(now_ms - 15 * MINUTE, stamp + 7 * DAY)
        require(type(now_ms) is int and 0 < stamp <= now_ms, 'F4_CYCLE_RFQ_NATIVE_TAIL_OVERLAP')
        if end > stamp:
            require(start <= stamp < end and end - start <= 14 * DAY, 'F4_CYCLE_RFQ_NATIVE_TAIL_OVERLAP')
            pg = NativePage('rfq_packages', 'ETH', start, end)
            pg.admit(now_ms=now_ms, spreads=(SPREAD,))
            pages.append(pg)
        proofs.append(dict(
            kind='rfq_packages', last_observed_event_ms=stamp, physical=rfq['physical'],
            status='ACTIVE' if end > stamp else 'IDLE_NO_NEW_CLOSED_WINDOW',
            original_sdk_exercised=True, maximum_is_not_complete_through=True,
        ))
    other_kinds = (set(selected_kinds) - {'rfq_packages'}) if selected_kinds is not None else {'candles_1m', 'candles_1Dutc'}
    if other_kinds:
        n_pages, n_proofs = native_windows(pub, now_ms=now_ms, selected_kinds=other_kinds)
        pages.extend(n_pages)
        proofs.extend(n_proofs)
    return tuple(pages), proofs


def execute(mode: str, cycle_id: str, manifest_sha: str, *, catchup: bool = False) -> dict:
    require(mode in {'canary', 'venue', 'eth-rest', 'eth-archive'}, f'F4_CLEAN_INVALID_MODE:{mode}')
    storage = CANONICAL if CANONICAL.is_dir() else Path('/srv/primus/historical-market-data/storage')
    check_host_floors(storage=storage)
    now_ms = int(time.time() * 1000)
    deadline_ms = now_ms + 3300 * 1000

    cycle_dir = STATE_ROOT / 'cycles' / f'{mode}-{cycle_id}'
    cycle_dir.mkdir(mode=0o700, parents=True)
    candidate_dir = cycle_dir / 'candidate'
    candidate_dir.mkdir(mode=0o700)
    wire_root = cycle_dir / 'wire'
    wire_root.mkdir(mode=0o700)

    def guard(incoming: int = 0, *, force: bool = False) -> None:
        require(int(time.time() * 1000) < deadline_ms, 'F4_CLEAN_WORKER_DEADLINE')

    def charge(kind: str, size: int) -> None:
        pass

    def emit(val: dict) -> None:
        print('F4_CLEAN_PROGRESS', json.dumps(val, sort_keys=True), flush=True)

    shared = open_shared_ledger(LEDGER_PATH, now_ms=now_ms)
    try:
        pauses = Registry(shared, activation=ACTIVATION, scope=SCOPE)
        def pace() -> None:
            last = shared.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()[0]
            cur = int(time.time() * 1000)
            delay = 0 if last is None else max(0, last + 1010 - cur)
            if delay:
                WireWall(shared.db, cycle_id).run(lambda _: time.sleep(delay / 1000.0))

        if mode == 'eth-archive':
            res = _check_archive_day(storage, now_ms=now_ms)
            atomic_write_json(ARCHIVE_STATE_PATH, dict(last_day_ms=res.get('checked_day_ms', now_ms // DAY * DAY - DAY), updated_ms=now_ms))
            out = dict(status='F4_CLEAN_CYCLE_COMPLETE', mode=mode, cycle=cycle_id, cycle_dir=str(cycle_dir),
                       manifest_sha256=manifest_sha,
                       venue=[], core={'status': 'IDLE', 'changes': []}, liquidity={'status': 'IDLE', 'new_rows': 0},
                       archive=res, skipped=[], rotation_proposal=None, next_hints={})
            atomic_write_json(cycle_dir / 'result.json', out)
            return out

        hints = strict_json(HINTS_PATH.read_bytes()) if HINTS_PATH.exists() else {}
        rotation_state = strict_json(ROTATION_PATH.read_bytes()) if ROTATION_PATH.exists() else f4rm_rotation.empty()
        rotation_proposal = None
        next_hints = dict(hints)

        cert = load_certificate(CERT_PATH)
        adm = Admission(shared, pauses, frozen=cert, authenticate=lambda c, *, now_ms, phase: None, now_ms=now_ms)
        limits = daily.costs(cpu_millis=3600000, read_bytes=32 * 1024**3, output_bytes=2 * 1024**3, wall_millis=3300 * 1000)
        work = adm.reserve_work(cycle=cycle_id, limits=limits, now_ms=now_ms)
        ledger = CycleLedger(adm, work, clock_ms=lambda: int(time.time() * 1000))
        work_settled = False

        try:
            entries, descriptors = readiness.release_manifest(storage, guard=guard, charge=charge, manifest_sha256=manifest_sha)

            venue_results: list[dict] = []
            core_result: dict = dict(status='IDLE_NOT_SELECTED', bundle=None, changes=[], next_trade_sizing_hints={})
            liq_result: dict = dict(status='IDLE_NOT_SELECTED', new_rows=0)
            skipped: list[dict] = []
            tails: list[dict] = []
            pages: tuple = ()

            if mode == 'canary':
                # Canary: 1 minute series (ETH-USDT-SWAP), CORE5 metrics bootstrap (if >10d gap) or 1 metrics group,
                # 1 daily series (ETH-USDT-SWAP), 1 core index (ETH-USD), plus Nitro 1m + 1Dutc + RFQ.
                recs = readiness.venue_inventory(storage, guard=guard, charge=charge, manifest_sha256=manifest_sha)
                canary_sel = [[OHLCV_ID, 'ETH-USDT-SWAP'], [DAILY_ID, 'ETH-USDT-SWAP']]
                for b in CORE5:
                    canary_sel.append([METRICS_ID, b + '-USDT-SWAP'])
                v_plan = readiness.venue_inputs(storage, now_ms=now_ms, guard=guard, charge=charge, emit=emit,
                                                manifest_sha256=manifest_sha, selected_series=canary_sel)
                m_plans = [p for p in v_plan['native_plans'] if p['frontier']['kind'] == 'open_interest']
                if m_plans and _metrics_needs_bootstrap(m_plans, now_ms=now_ms):
                    m_proof = _probe_metrics_bootstrap(shared, pauses, now_ms=now_ms, cycle=cycle_id)
                    now_ms = max(now_ms, m_proof['observed_ms'], int(time.time() * 1000))
                    v_plan = readiness.venue_inputs(storage, now_ms=now_ms, guard=guard, charge=charge, emit=emit,
                                                    manifest_sha256=manifest_sha, selected_series=canary_sel,
                                                    metrics_bootstrap_proof=m_proof)
                from tools.okx_overnight.f_finish_f4_cycle import window as build_win
                wins = [build_win(p['window']) for p in v_plan['native_plans'] if p['window'] is not None]
                venue_results, v_skip = _run_venues(
                    storage=storage, cycle_dir=cycle_dir, candidate_dir=candidate_dir, cycle_id=cycle_id,
                    manifest_sha=manifest_sha, entries=entries, descriptors=descriptors, windows=wins,
                    ledger=ledger, shared=shared, pauses=pauses, deadline_ms=deadline_ms, now_ms=now_ms,
                    rotating_daily=False, guard=guard, charge=charge, emit=emit, pace=pace, wire_root=wire_root,
                )
                skipped.extend(v_skip)

                with PublicHistory(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge) as pub:
                    tails = [
                        v for v in core_compat.compat_core_tails(pub)
                        if v['may_extend_latest_interval']
                        and (v['profile']['kind'], v['profile']['identity']) in CORE_SCOPE
                    ]
                    canary_core = [v['profile'] for v in tails if v['profile']['kind'] in {'index', 'funding', 'borrow'}]
                    pages, _ = _clean_native_windows(pub, now_ms=now_ms, selected_kinds={'candles_1m', 'candles_1Dutc', 'rfq_packages'})
                core_result = _run_core(
                    storage=storage, cycle_dir=cycle_dir, cycle_id=cycle_id, manifest_sha=manifest_sha,
                    profiles=canary_core[:3], hints=hints, ledger=ledger, shared=shared, pauses=pauses,
                    deadline_ms=deadline_ms, now_ms=now_ms, guard=guard, charge=charge, emit=emit, pace=pace, wire_root=wire_root,
                )
                skipped.extend(core_result.get('skipped', []))
                liq_result = _run_liquidity(
                    storage=storage, cycle_dir=cycle_dir, cycle_id=cycle_id, manifest_sha=manifest_sha,
                    pages=pages, ledger=ledger, shared=shared, pauses=pauses, guard=guard, charge=charge,
                    emit=emit, pace=pace, wire_root=wire_root,
                )
            elif mode == 'venue':
                recs = readiness.venue_inventory(storage, guard=guard, charge=charge, manifest_sha256=manifest_sha)
                tasks, lookup = venue_compat.compat_venue_tasks(recs, now_ms=now_ms)
                select_state = dict(rotation_state, accepted={}) if catchup else rotation_state
                rotation_proposal = f4rm_rotation.select(tasks, mode='venue', accepted=select_state, now_ms=now_ms)
                selected_series = [lookup[k] for k in rotation_proposal['selected']]
                compat_metrics = [s[1] for s in selected_series if s[0] == METRICS_ID]
                compat_daily = [s[1] for s in selected_series if s[0] == DAILY_ID]
                extra_minute = [
                    s[1] for s in selected_series
                    if s[0] == OHLCV_ID and s[1] in venue_compat.EXTRA_MINUTE_OUTSIDE_ORIG
                ]
                orig_selected = [
                    s for s in selected_series
                    if s[0] == OHLCV_ID and s[1] not in venue_compat.EXTRA_MINUTE_OUTSIDE_ORIG
                ]
                if orig_selected:
                    v_plan = readiness.venue_inputs(storage, now_ms=now_ms, guard=guard, charge=charge, emit=emit,
                                                    manifest_sha256=manifest_sha, selected_series=orig_selected)
                    m_plans = [p for p in v_plan['native_plans'] if p['frontier']['kind'] == 'open_interest']
                    if m_plans and _metrics_needs_bootstrap(m_plans, now_ms=now_ms):
                        m_proof = _probe_metrics_bootstrap(shared, pauses, now_ms=now_ms, cycle=cycle_id)
                        now_ms = max(now_ms, m_proof['observed_ms'], int(time.time() * 1000))
                        sel_with_core5 = list({tuple(x) for x in orig_selected} | {(METRICS_ID, b + '-USDT-SWAP') for b in CORE5})
                        v_plan = readiness.venue_inputs(storage, now_ms=now_ms, guard=guard, charge=charge, emit=emit,
                                                        manifest_sha256=manifest_sha,
                                                        selected_series=[list(x) for x in sel_with_core5],
                                                        metrics_bootstrap_proof=m_proof)
                    from tools.okx_overnight.f_finish_f4_cycle import window as build_win
                    wins = [build_win(p['window']) for p in v_plan['native_plans'] if p['window'] is not None]
                else:
                    wins = []
                venue_results, v_skip = _run_venues(
                    storage=storage, cycle_dir=cycle_dir, candidate_dir=candidate_dir, cycle_id=cycle_id,
                    manifest_sha=manifest_sha, entries=entries, descriptors=descriptors, windows=wins,
                    extra_minute_symbols=extra_minute,
                    compat_metrics_symbols=compat_metrics,
                    compat_daily_symbols=compat_daily,
                    ledger=ledger, shared=shared, pauses=pauses, deadline_ms=deadline_ms, now_ms=now_ms,
                    rotating_daily=True, guard=guard, charge=charge, emit=emit, pace=pace, wire_root=wire_root,
                )
                skipped.extend(v_skip)
            elif mode == 'eth-rest':
                with PublicHistory(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge) as pub:
                    all_profiles, _, _ = core_compat.load_compat_core_profiles(pub)
                    tasks, lookup = core_compat.compat_core_tasks(all_profiles, now_ms=now_ms)
                    select_state = dict(rotation_state, accepted={}) if catchup else rotation_state
                    rotation_proposal = f4rm_rotation.select(tasks, mode='eth-rest', accepted=select_state, now_ms=now_ms)
                    roles = {lookup[k] for k in rotation_proposal['selected'] if isinstance(lookup[k], tuple)}
                    kinds = {lookup[k] for k in rotation_proposal['selected'] if isinstance(lookup[k], str)}
                    tails = [
                        v['profile']
                        for v in core_compat.compat_core_tails(pub, selected_roles=roles, now_ms=now_ms)
                        if v['may_extend_latest_interval']
                    ]
                    pages, _ = _clean_native_windows(pub, now_ms=now_ms, selected_kinds=kinds) if kinds else ((), [])
                if tails:
                    core_result = _run_core(
                        storage=storage, cycle_dir=cycle_dir, cycle_id=cycle_id, manifest_sha=manifest_sha,
                        profiles=tails, hints=hints, ledger=ledger, shared=shared, pauses=pauses,
                        deadline_ms=deadline_ms, now_ms=now_ms, guard=guard, charge=charge, emit=emit, pace=pace, wire_root=wire_root,
                    )
                    skipped.extend(core_result.get('skipped', []))
                    next_hints.update(core_result.get('next_trade_sizing_hints', {}))
                if pages:
                    liq_result = _run_liquidity(
                        storage=storage, cycle_dir=cycle_dir, cycle_id=cycle_id, manifest_sha=manifest_sha,
                        pages=pages, ledger=ledger, shared=shared, pauses=pauses, guard=guard, charge=charge,
                        emit=emit, pace=pace, wire_root=wire_root,
                    )

            # Settle work reservation cleanly on exit for all non-archive modes.
            settle_now = max(now_ms, int(time.time() * 1000))
            actual_work = daily.costs(cpu_millis=1000, read_bytes=1024**2, output_bytes=1024**2,
                                      wall_millis=max(1, settle_now - ledger.work.started_ms))
            growth = shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0]
            shared.settle(ledger.work.token, actual=actual_work, growth_bytes=growth, now_ms=settle_now)
            work_settled = True

            out = dict(
                status='F4_CLEAN_CYCLE_COMPLETE',
                mode=mode,
                cycle=cycle_id,
                cycle_dir=str(cycle_dir),
                manifest_sha256=manifest_sha,
                venue=venue_results,
                core=core_result,
                liquidity=liq_result,
                skipped=skipped,
                rotation_proposal=rotation_proposal,
                next_hints=next_hints,
            )
            atomic_write_json(cycle_dir / 'result.json', out)
            return out
        finally:
            if not work_settled:
                try:
                    fail_now = max(now_ms, int(time.time() * 1000))
                    actual_work = daily.costs(cpu_millis=1000, read_bytes=1024**2, output_bytes=1024**2,
                                              wall_millis=max(1, fail_now - ledger.work.started_ms))
                    growth = shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0]
                    shared.settle(ledger.work.token, actual=actual_work, growth_bytes=growth, now_ms=fail_now)
                except Exception:
                    pass
    finally:
        shared.db.close()


def main(argv: list[str] | None = None) -> int:
    import argparse
    p = argparse.ArgumentParser(description='Clean F4 in-container worker')
    p.add_argument('--mode', required=True, choices=('canary', 'venue', 'eth-rest', 'eth-archive'))
    p.add_argument('--cycle', required=True)
    p.add_argument('--manifest-sha', required=True)
    p.add_argument('--catchup', action='store_true')
    args = p.parse_args(argv)
    res = execute(args.mode, args.cycle, args.manifest_sha, catchup=args.catchup)
    print(json.dumps(dict(status=res['status'], mode=args.mode, cycle=args.cycle,
                          venues=len(res['venue']), core_changes=len(res['core'].get('changes', [])),
                          liq_new_rows=res['liquidity'].get('new_rows', 0), skipped=len(res['skipped'])),
                     sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
