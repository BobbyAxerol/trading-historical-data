"""Historical backfill, cross-source overlap audit, and CAS publisher for Core-5 OkxFundingRates (okx_core_history_v1).

Combines official OKX monthly swaprates CDN ZIPs (2022-01..2026-11; BNB 2022-12..2026-11)
with recent settled REST rows from `/api/v5/public/funding-rate-history`, verifies 100% exact
Decimal agreement on every overlapping settlement timestamp, writes schema-pinned Zstd Parquet
parts (<=400 rows/part), preserves all existing ETH series/live F4 tails, and advances
`release_manifest.json` under RUN_LOCK_PATH + MANIFEST_LOCK.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from copy import deepcopy
import csv
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from collectors.okx.catalog import epoch_ms, exact_decimal, strict_json
from collectors.okx.client import SourceError, decode_envelope, public_get
from collectors.okx.history_storage import numeric_row, schema as history_schema
from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.snapshot_catalog import project_advance, stage_catalog
from collectors.okx.venue_bars import DAY, MINUTE, require
from collectors.okx.venue_journal import encoded
from loaders.okx_history import CONTRACT as CORE_CONTRACT, DATASET_ID as CORE_ID, _History
from storage_manifest import (
    read_release_manifest,
    release_manifest_path,
    validate_accepted_release_manifest,
    write_release_manifest,
)
from tools.okx_f4_clean.core_compat import FUNDING_SETTLE_MS, normalize_settlement_funding_row
from tools.okx_f4_clean.state import MANIFEST_LOCK, PHYSICAL, RUN_LOCK_PATH, exclusive_lock
from tools.okx_overnight import f_finish_f4_release as f4_release
from tools.okx_overnight import n03_acl
from tools.okx_overnight.f_finish_f4_placement import rename_new_directory

PHYSICAL_STORAGE = PHYSICAL / 'storage'
DEFAULT_STATE_DIR = PHYSICAL / 'state/okx_venue_backfill/funding'
CORE5_FUNDING_SPECS = (
    ('BTC-USDT-SWAP', '202201', '202611'),
    ('ETH-USDT-SWAP', '202201', '202611'),
    ('SOL-USDT-SWAP', '202201', '202611'),
    ('BNB-USDT-SWAP', '202212', '202611'),
    ('DOGE-USDT-SWAP', '202201', '202611'),
)
PART_MAX_ROWS = 400
MIB = 1024**2


def ts_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')


def _month_range(start_ym: str, end_ym: str) -> tuple[str, ...]:
    y, m = int(start_ym[:4]), int(start_ym[4:])
    ey, em = int(end_ym[:4]), int(end_ym[4:])
    out = []
    while (y, m) <= (ey, em):
        out.append(f'{y:04d}{m:02d}')
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return tuple(out)


def _download_zip(url: str, *, cache_path: Path | None = None, timeout: float = 30.0, max_retries: int = 5) -> bytes:
    if cache_path is not None and cache_path.exists():
        return cache_path.read_bytes()
    for attempt in range(max_retries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'primus-hmd-backfill/1.0'})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
            if cache_path is not None:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                tmp = cache_path.with_suffix('.tmp')
                tmp.write_bytes(raw)
                os.replace(tmp, cache_path)
            return raw
        except urllib.error.HTTPError as exc:
            if (exc.code == 429 or 500 <= exc.code <= 599) and attempt + 1 < max_retries:
                time.sleep(min(30.0, 1.5 * (2 ** attempt)))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt + 1 < max_retries:
                time.sleep(min(30.0, 1.5 * (2 ** attempt)))
                continue
            raise
    raise RuntimeError(f'FUNDING_CDN_DOWNLOAD_FAILED:{url}')


def _fetch_rest_funding(symbol: str, *, getter=None, max_pages: int = 6) -> list[tuple[list[dict], str, int]]:
    """Fetch recent (~3 months per page) settled funding records via /api/v5/public/funding-rate-history."""
    pages = []
    after: str | None = None
    for _ in range(max_pages):
        params = {'instId': symbol, 'limit': '400'}
        if after is not None:
            params['after'] = after
        if getter is not None:
            data, resp_sha, obs_ms = getter('/api/v5/public/funding-rate-history', params)
        else:
            url = 'https://www.okx.com/api/v5/public/funding-rate-history?' + urllib.parse.urlencode(sorted(params.items()))
            for attempt in range(5):
                try:
                    raw, headers = public_get(url, 15.0, 2 * MIB)
                    obs_ms = int(time.time() * 1000)
                    status = headers.get('http_status', 200)
                    if status != 200:
                        if (status == 429 or 500 <= status <= 599) and attempt + 1 < 5:
                            time.sleep(1.5 * (2 ** attempt))
                            continue
                        raise RuntimeError(f'OKX_FUNDING_HTTP:{status}')
                    data = decode_envelope(raw)
                    resp_sha = hashlib.sha256(raw).hexdigest()
                    break
                except SourceError as exc:
                    if exc.retryable and attempt + 1 < 5:
                        time.sleep(1.5 * (2 ** attempt))
                        continue
                    raise
            time.sleep(0.25)
        if not data:
            break
        pages.append((data, resp_sha, obs_ms))
        oldest = min(epoch_ms(r['fundingTime']) for r in data)
        if after is not None and oldest >= int(after):
            raise RuntimeError(f'FUNDING_REST_NO_PROGRESS:{symbol}:{oldest}>={after}')
        after = str(oldest)
    return pages


def _parse_cdn_funding_zip(zbytes: bytes, *, symbol: str, obs_ms: int) -> tuple[str, dict[int, dict]]:
    zip_sha = hashlib.sha256(zbytes).hexdigest()
    rows: dict[int, dict] = {}
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        csvs = [n for n in zf.namelist() if n.lower().endswith('.csv')]
        require(len(csvs) == 1, f'FUNDING_ZIP_MEMBERS:{len(csvs)}')
        with zf.open(csvs[0], 'r') as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding='utf-8'))
            require(
                reader.fieldnames == ['instrument_name', 'funding_rate', 'funding_time'],
                f'FUNDING_CSV_HEADER:{reader.fieldnames}',
            )
            for rec in reader:
                require(rec['instrument_name'] == symbol, f'FUNDING_CSV_INST:{rec["instrument_name"]}!={symbol}')
                ts = epoch_ms(rec['funding_time'])
                rate_str = rec['funding_rate']
                norm = normalize_settlement_funding_row(
                    rec,
                    instrument=symbol,
                    observed_ms=obs_ms,
                    source_sha256=zip_sha,
                    source_endpoint='/cdn/okex/traderecords/swaprates/monthly',
                    source_rate_field='funding_rate',
                    event_ts_ms=ts,
                    native_rate_raw=rate_str,
                    predicted_rate_raw=None,
                )
                rows[ts] = norm
    require(bool(rows), f'FUNDING_CSV_EMPTY:{symbol}')
    return zip_sha, rows


def _write_funding_parts(rows: list[dict], *, dest_dir: Path, public_prefix: str) -> list[dict]:
    """Sort ascending by event_ts_ms, verify strict monotonicity, and write <=400-row Zstd Parquet parts."""
    rows_sorted = sorted(rows, key=lambda r: r['event_ts_ms'])
    prev = None
    for r in rows_sorted:
        ts = r['event_ts_ms']
        require(prev is None or ts > prev, f'FUNDING_NON_INCREASING:{r["instrument"]}:{ts}')
        prev = ts

    dest_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    part_refs = []
    sch = history_schema()
    for ordinal, off in enumerate(range(0, len(rows_sorted), PART_MAX_ROWS)):
        chunk = [numeric_row(r) for r in rows_sorted[off : off + PART_MAX_ROWS]]
        table = pa.Table.from_pylist(chunk, schema=sch)
        require(table.get_total_buffer_size() <= 8 * MIB, 'FUNDING_PART_ARROW_CAP')
        fname = f'part-{ordinal:06d}.parquet'
        fpath = dest_dir / fname
        with fpath.open('xb') as handle:
            pq.write_table(table, handle, compression='zstd', compression_level=6, row_group_size=PART_MAX_ROWS, write_statistics=True)
            handle.flush()
            os.fsync(handle.fileno())
        with pq.ParquetFile(fpath) as pf:
            require(pf.schema_arrow.equals(sch, check_metadata=True) and pf.read(use_threads=False).equals(table, check_metadata=True),
                    'FUNDING_PART_READBACK_MISMATCH')
        part_refs.append(dict(
            path=f'{public_prefix}/{fname}',
            sha256=sha(fpath),
            bytes=fpath.stat().st_size,
            rows=len(chunk),
            min_ms=chunk[0]['event_ts_ms'],
            max_ms=chunk[-1]['event_ts_ms'],
            min_trade_id=0,
            max_trade_id=0,
        ))
    sync_dir(dest_dir)
    return part_refs


def prepare_symbol_funding(
    symbol: str,
    start_ym: str,
    end_ym: str,
    *,
    storage: Path,
    state_dir: Path,
    snapshot_id: str,
    existing_eth_profile: dict | None = None,
    rest_getter=None,
    zip_downloader=_download_zip,
    min_overlap: int | None = None,
) -> dict:
    """Download CDN ZIPs + REST funding, verify exact overlap equality, and write staged Parquet parts."""
    months = _month_range(start_ym, end_ym)
    cdn_rows: dict[int, dict] = {}
    cache_dir = state_dir / 'cdn_cache' / symbol
    zip_shas: dict[str, str] = {}

    for ym in months:
        url = f'https://static.okx.com/cdn/okex/traderecords/swaprates/monthly/{ym}/{symbol}-fundingrates-{ym[:4]}-{ym[4:]}.zip'
        cpath = cache_dir / f'{symbol}-fundingrates-{ym[:4]}-{ym[4:]}.zip'
        obs_ms = int(time.time() * 1000)
        zbytes = zip_downloader(url, cache_path=cpath)
        zsha, mrows = _parse_cdn_funding_zip(zbytes, symbol=symbol, obs_ms=obs_ms)
        zip_shas[ym] = zsha
        cdn_rows.update(mrows)

    now_ms = int(time.time() * 1000)
    public_prefix = f'crypto/okx/core_history/version=v1/snapshot={snapshot_id}/backfill-{symbol}'
    parts_stage_dir = state_dir / 'publish' / snapshot_id / public_prefix

    if existing_eth_profile is not None:
        # Cross-audit CDN against ALL published ETH-USDT-SWAP rows inside CDN time window
        first_ev = existing_eth_profile['first_event_ms']
        end_ms = existing_eth_profile['end_ms']
        reader = _History(storage_root=storage)
        pub_rows = {}
        for batch in reader.iter_batches(
            kind='funding',
            identities=[symbol],
            start_date=datetime.fromtimestamp(first_ev / 1000, tz=timezone.utc).isoformat(),
            end_date=datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc).isoformat(),
            end_exclusive=True,
            check_val=True,
            series_kind='settlement',
        ):
            for r in batch.to_pylist():
                pub_rows[r['event_ts_ms']] = r['native_rate']

        overlap_ts = sorted(set(cdn_rows) & set(pub_rows))
        req_ov = 100 if min_overlap is None else min_overlap
        require(len(overlap_ts) >= req_ov, f'ETH_FUNDING_OVERLAP_TOO_SMALL:{len(overlap_ts)}<{req_ov}')
        for ts in overlap_ts:
            cdn_dec = exact_decimal(cdn_rows[ts]['native_rate'])
            require(cdn_dec == pub_rows[ts], f'ETH_FUNDING_OVERLAP_MISMATCH:{ts}:{cdn_dec}!={pub_rows[ts]}')

        prep_rows = [r for ts, r in sorted(cdn_rows.items()) if ts < first_ev]
        require(bool(prep_rows), f'ETH_FUNDING_NO_PREPEND_ROWS:{symbol}')
        require(first_ev - prep_rows[-1]['event_ts_ms'] <= FUNDING_SETTLE_MS,
                f'ETH_FUNDING_SEAM_GAP:{first_ev - prep_rows[-1]["event_ts_ms"]}')
        new_parts = _write_funding_parts(prep_rows, dest_dir=parts_stage_dir, public_prefix=public_prefix)

        all_ts = sorted([r['event_ts_ms'] for r in prep_rows] + list(pub_rows.keys()))
        max_step = max((all_ts[i] - all_ts[i - 1] for i in range(1, len(all_ts))), default=0)
        require(max_step <= 7 * DAY, f'FUNDING_UNEXPECTED_MULTI_DAY_GAP:{symbol}:{max_step}')
        observed_gaps_over_8h1m = [
            {
                'from_utc': ts_iso(all_ts[i - 1]),
                'to_utc': ts_iso(all_ts[i]),
                'gap_ms': all_ts[i] - all_ts[i - 1],
            }
            for i in range(1, len(all_ts))
            if all_ts[i] - all_ts[i - 1] > FUNDING_SETTLE_MS + MINUTE
        ]
        new_prof = deepcopy(existing_eth_profile)
        new_prof.update(
            start_ms=prep_rows[0]['event_ts_ms'],
            requested_start_ms=prep_rows[0]['event_ts_ms'],
            first_event_ms=prep_rows[0]['event_ts_ms'],
            rows=existing_eth_profile['rows'] + len(prep_rows),
            parts=new_parts + deepcopy(existing_eth_profile['parts']),
        )
        summary = dict(
            symbol=symbol,
            first_ms=new_prof['first_event_ms'],
            last_ms=new_prof['last_event_ms'],
            first_utc=ts_iso(new_prof['first_event_ms']),
            last_utc=ts_iso(new_prof['last_event_ms']),
            rows=new_prof['rows'],
            prepended_rows=len(prep_rows),
            preserved_rows=existing_eth_profile['rows'],
            overlap_checked=len(overlap_ts),
            max_gap_ms=max_step,
            observed_gaps_over_8h1m=observed_gaps_over_8h1m,
            cdn_zips=len(zip_shas),
        )
        return dict(profile=new_prof, summary=summary)

    # Fresh Core-5 symbol (BTC/SOL/BNB/DOGE): fetch recent settled REST + overlap-audit against CDN
    rest_pages = _fetch_rest_funding(symbol, getter=rest_getter)
    rest_rows: dict[int, dict] = {}
    for data, resp_sha, obs_ms in rest_pages:
        for r in data:
            ts = epoch_ms(r['fundingTime'])
            if ts > now_ms or r.get('realizedRate') in ('', None):
                continue
            norm = normalize_settlement_funding_row(
                r,
                instrument=symbol,
                observed_ms=obs_ms,
                source_sha256=resp_sha,
                source_endpoint='/api/v5/public/funding-rate-history',
                source_rate_field='realizedRate',
                event_ts_ms=ts,
                native_rate_raw=r['realizedRate'],
                predicted_rate_raw=r.get('fundingRate'),
            )
            rest_rows[ts] = norm

    require(bool(rest_rows), f'FUNDING_REST_EMPTY:{symbol}')
    overlap_ts = sorted(set(cdn_rows) & set(rest_rows))
    req_ov = 50 if min_overlap is None else min_overlap
    require(len(overlap_ts) >= req_ov, f'FUNDING_CDN_REST_OVERLAP_TOO_SMALL:{symbol}:{len(overlap_ts)}<{req_ov}')
    for ts in overlap_ts:
        cdn_dec = exact_decimal(cdn_rows[ts]['native_rate'])
        rest_dec = exact_decimal(rest_rows[ts]['native_rate'])
        require(cdn_dec == rest_dec, f'FUNDING_CDN_REST_MISMATCH:{symbol}:{ts}:{cdn_dec}!={rest_dec}')

    rest_min_ts = min(rest_rows)
    combined = [r for ts, r in cdn_rows.items() if ts < rest_min_ts] + list(rest_rows.values())
    combined.sort(key=lambda r: r['event_ts_ms'])
    all_ts = [r['event_ts_ms'] for r in combined]
    max_step = max((all_ts[i] - all_ts[i - 1] for i in range(1, len(all_ts))), default=0)
    require(max_step <= 7 * DAY, f'FUNDING_UNEXPECTED_MULTI_DAY_GAP:{symbol}:{max_step}')
    observed_gaps_over_8h1m = [
        {
            'from_utc': ts_iso(all_ts[i - 1]),
            'to_utc': ts_iso(all_ts[i]),
            'gap_ms': all_ts[i] - all_ts[i - 1],
        }
        for i in range(1, len(all_ts))
        if all_ts[i] - all_ts[i - 1] > FUNDING_SETTLE_MS + MINUTE
    ]

    part_refs = _write_funding_parts(combined, dest_dir=parts_stage_dir, public_prefix=public_prefix)
    first_ts, last_ts = all_ts[0], all_ts[-1]
    prof = dict(
        kind='funding',
        identity=symbol,
        series_kind='settlement',
        start_ms=first_ts,
        end_ms=last_ts + MINUTE,
        first_event_ms=first_ts,
        last_event_ms=last_ts,
        requested_start_ms=first_ts,
        requested_end_ms=last_ts + MINUTE,
        rows=len(combined),
        parts=part_refs,
        acquisition_status='REQUEST_BOUNDARY_REACHED',
        coverage_basis='OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF',
        source_history_complete=False,
    )
    summary = dict(
        symbol=symbol,
        first_ms=first_ts,
        last_ms=last_ts,
        first_utc=ts_iso(first_ts),
        last_utc=ts_iso(last_ts),
        rows=len(combined),
        parts=len(part_refs),
        overlap_checked=len(overlap_ts),
        max_gap_ms=max_step,
        observed_gaps_over_8h1m=observed_gaps_over_8h1m,
        cdn_zips=len(zip_shas),
    )
    return dict(profile=prof, summary=summary)


def _grant_tree_acl(root: Path) -> None:
    for folder, _, files in os.walk(root, followlinks=False):
        n03_acl.grant_read(Path(folder), guard=lambda: None)
        for fname in sorted(files):
            n03_acl.grant_read(Path(folder) / fname, guard=lambda: None)


@contextmanager
def _noop_lock():
    yield


def _merge_manifest_cas(
    storage: Path,
    *,
    expected_ref: str,
    next_ref: dict,
    scratch_root: Path,
    stamp: str,
    manifest_lock_path: Path | None,
    grant_acl: bool = True,
) -> dict:
    lock_ctx = exclusive_lock(manifest_lock_path, blocking=True) if manifest_lock_path is not None else _noop_lock()
    with lock_ctx:
        manifest_file = release_manifest_path(storage)
        latest_raw = manifest_file.read_bytes()
        latest_sha = hashlib.sha256(latest_raw).hexdigest()
        strict_json(latest_raw)
        latest_doc = validate_accepted_release_manifest(json.loads(latest_raw.decode('utf-8')))
        entries = {d['dataset_id']: d for d in latest_doc['datasets']}
        actual_sha = entries[CORE_ID]['release_index_reference']['sha256']
        require(actual_sha == expected_ref, f'FUNDING_CAS_CONFLICT:{actual_sha}!={expected_ref}')

        ds_scratch = scratch_root / CORE_ID
        proof = stage_catalog(
            storage,
            ds_scratch,
            manifest_sha256=latest_sha,
            dataset_id=CORE_ID,
            contract=CORE_CONTRACT,
            expected_current_sha256=expected_ref,
            next_reference=next_ref,
            guard=lambda: None,
        )
        cat_rel = str(Path(next_ref['path']).parent / f'snapshots-{CORE_ID}.jsonl')
        cat_target = storage / cat_rel
        require(not cat_target.exists(), f'FUNDING_CATALOG_EXISTS:{cat_rel}')
        os.link(ds_scratch / proof['path'], cat_target)
        try:
            if grant_acl:
                n03_acl.grant_read(cat_target, guard=lambda: None)
            sync_dir(cat_target.parent)
            cat_ref = dict(path=cat_rel, **{k: proof[k] for k in ('sha256', 'bytes', 'entries', 'format')})
            projected = project_advance(
                latest_doc,
                dataset_id=CORE_ID,
                contract=CORE_CONTRACT,
                expected_current_sha256=expected_ref,
                next_reference=next_ref,
                catalog_reference=cat_ref,
                catalog_evidence=proof,
                stamp=stamp,
            )
            write_release_manifest(storage, projected)
        except BaseException:
            if cat_target.exists():
                cat_target.unlink()
            raise
        new_sha = hashlib.sha256(manifest_file.read_bytes()).hexdigest()
        return dict(
            previous_manifest_sha256=latest_sha,
            new_manifest_sha256=new_sha,
            next_reference=next_ref,
            catalog_reference=cat_ref,
        )


def publish_core5_funding(
    specs: tuple[tuple[str, str, str], ...] = CORE5_FUNDING_SPECS,
    *,
    storage: Path = PHYSICAL_STORAGE,
    state_dir: Path = DEFAULT_STATE_DIR,
    run_lock_path: Path | None = RUN_LOCK_PATH,
    manifest_lock_path: Path | None = MANIFEST_LOCK,
    grant_acl: bool = True,
    snapshot_id: str | None = None,
    rest_getter=None,
    zip_downloader=_download_zip,
    min_overlap: int | None = None,
) -> dict:
    """Backfill, cross-audit, and atomically publish Core-5 settled funding to okx_core_history_v1."""
    # Prefetch all CDN ZIPs into persistent cache BEFORE acquiring RUN_LOCK_PATH so lock hold stays <3s
    for sym, start_ym, end_ym in specs:
        cache_dir = state_dir / 'cdn_cache' / sym
        for ym in _month_range(start_ym, end_ym):
            url = f'https://static.okx.com/cdn/okex/traderecords/swaprates/monthly/{ym}/{sym}-fundingrates-{ym[:4]}-{ym[4:]}.zip'
            cpath = cache_dir / f'{sym}-fundingrates-{ym[:4]}-{ym[4:]}.zip'
            zip_downloader(url, cache_path=cpath)

    now_utc = datetime.now(timezone.utc)
    if snapshot_id is None:
        snapshot_id = f'backfill-funding-{now_utc.strftime("%Y%m%dT%H%M%SZ")}-{os.getpid()}'
    prefix = f'crypto/okx/core_history/version=v1/snapshot={snapshot_id}'

    run_ctx = exclusive_lock(run_lock_path, blocking=True) if run_lock_path is not None else _noop_lock()
    with run_ctx:
        manifest = validate_accepted_release_manifest(read_release_manifest(storage))
        entries = {d['dataset_id']: d for d in manifest['datasets']}
        entry = entries[CORE_ID]
        prev_ref = entry['release_index_reference']
        prev_raw = (storage / prev_ref['path']).read_bytes()
        require(hashlib.sha256(prev_raw).hexdigest() == prev_ref['sha256'], 'FUNDING_BUNDLE_SHA_CHANGED')
        prev_bundle = json.loads(prev_raw.decode('utf-8'))

        existing_eth = next(
            (s for s in prev_bundle['series'] if s['kind'] == 'funding' and s['identity'] == 'ETH-USDT-SWAP'),
            None,
        )
        require(existing_eth is not None, 'FUNDING_ETH_PROFILE_MISSING')

        new_profiles = {}
        summaries = {}
        for sym, start_ym, end_ym in specs:
            res = prepare_symbol_funding(
                sym,
                start_ym,
                end_ym,
                storage=storage,
                state_dir=state_dir,
                snapshot_id=snapshot_id,
                existing_eth_profile=(existing_eth if sym == 'ETH-USDT-SWAP' else None),
                rest_getter=rest_getter,
                zip_downloader=zip_downloader,
                min_overlap=min_overlap,
            )
            new_profiles[sym] = res['profile']
            summaries[sym] = res['summary']

        # Merge cleanly: preserve all other existing series, replace ETH-USDT-SWAP, upsert BTC/SOL/BNB/DOGE
        merged_series = []
        replaced = set()
        for prof in prev_bundle['series']:
            if prof['kind'] == 'funding' and prof['identity'] in new_profiles:
                merged_series.append(new_profiles[prof['identity']])
                replaced.add(prof['identity'])
            else:
                merged_series.append(deepcopy(prof))
        for sym, _, _ in specs:
            if sym not in replaced:
                merged_series.append(new_profiles[sym])
        require(len(merged_series) <= 32, f'FUNDING_SERIES_BOUND_EXCEEDED:{len(merged_series)}')

        stage_parent = state_dir / 'publish' / snapshot_id
        stage_snap = stage_parent / prefix
        stage_snap.mkdir(parents=True, exist_ok=True)

        source_proof = dict(
            status='CORE5_FUNDING_CDN_AND_REST_OVERLAP_VERIFIED',
            dataset_id=CORE_ID,
            predecessor_bundle_sha256=prev_ref['sha256'],
            symbols=summaries,
            note='Pre-2022 monthly swaprates archives unavailable on OKX CDN/API (except isolated 2021-09).',
            consumer_released=False,
        )
        proof_raw = encoded(source_proof)
        f4_release.public_json(proof_raw)
        (stage_snap / 'backfill-source.json').write_bytes(proof_raw)
        proof_sha = hashlib.sha256(proof_raw).hexdigest()

        new_bundle = deepcopy(prev_bundle)
        new_bundle.update(
            status='PASS',
            contract=CORE_CONTRACT,
            predecessor_bundle_sha256=prev_ref['sha256'],
            incremental_source_reference=dict(path=f'{prefix}/backfill-source.json', sha256=proof_sha),
            series=merged_series,
            consumer_released=True,
        )
        bundle_raw = (json.dumps(new_bundle, indent=2, sort_keys=True) + '\n').encode('utf-8')
        f4_release.public_json(bundle_raw)
        (stage_snap / 'bundle.json').write_bytes(bundle_raw)
        new_bundle_sha = hashlib.sha256(bundle_raw).hexdigest()

        if grant_acl:
            _grant_tree_acl(stage_snap)

        target_snap = storage / prefix
        require(not target_snap.exists(), f'FUNDING_TARGET_EXISTS:{target_snap}')
        target_snap.parent.mkdir(parents=True, exist_ok=True)
        if grant_acl:
            n03_acl.grant_read(target_snap.parent, guard=lambda: None)
        rename_new_directory(stage_snap, target_snap)
        sync_dir(target_snap.parent)

        scratch_root = state_dir / 'publish-scratch' / snapshot_id
        scratch_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        stamp = now_utc.replace(microsecond=0).isoformat()
        cas = _merge_manifest_cas(
            storage,
            expected_ref=prev_ref['sha256'],
            next_ref=dict(path=f'{prefix}/bundle.json', sha256=new_bundle_sha),
            scratch_root=scratch_root,
            stamp=stamp,
            manifest_lock_path=manifest_lock_path,
            grant_acl=grant_acl,
        )
        receipt = dict(
            status='CORE5_FUNDING_PUBLISHED_PASS',
            snapshot_id=snapshot_id,
            prefix=prefix,
            symbols=summaries,
            cas=cas,
        )
        (stage_parent / 'publication-receipt.json').write_text(
            json.dumps(receipt, indent=2, sort_keys=True) + '\n', encoding='utf-8'
        )
        return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Backfill Core-5 settled funding rates into okx_core_history_v1')
    parser.add_argument('--storage', type=Path, default=PHYSICAL_STORAGE)
    parser.add_argument('--state-dir', type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument('--no-acl', action='store_true')
    args = parser.parse_args(argv)
    res = publish_core5_funding(storage=args.storage, state_dir=args.state_dir, grant_acl=not args.no_acl)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
