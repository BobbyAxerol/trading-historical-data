"""Two-phase, lock-safe catch-up CLI for OKX 5m metrics (Top-9) and Daily Matrix (531 series).

Phase 1 runs paced public REST fetches WITHOUT holding RUN_LOCK_PATH or slot2.lock.
Phase 2 acquires RUN_LOCK_PATH only during local index assembly, shard verification,
ACL grant, CAS release_manifest.json merge, and 3-env Bobby/Thanhvuong reader probes.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
import urllib.parse

from collectors.okx.catalog import strict_json
from collectors.okx.client import SourceError, decode_envelope, public_get
from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.venue_bars import DAY, MINUTE, Instrument, require
from collectors.okx.venue_canonical_writer import MAX_ROWS
from collectors.okx.venue_journal import encoded
from loaders.okx_venue import DAILY_ID, METRICS_ID

from tools.okx_f4_clean import publish, venue_compat
from tools.okx_f4_clean.state import (
    RUN_LOCK_PATH,
    STATE_ROOT,
    STORAGE,
    atomic_write_json,
    check_host_floors,
    exclusive_lock,
)
from tools.okx_overnight import f_finish_f4_readiness as readiness, f_finish_f4_release as release
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight.f_finish_f4_index import MIB, TailIndex, hash_file
from tools.okx_overnight.f_finish_f4_public import CycleReaders

PHYSICAL_STORAGE = publish.PHYSICAL_STORAGE
REST_PACE_SECONDS = 0.35


def _iso_ms(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def _make_pacer(interval_s: float = REST_PACE_SECONDS):
    state = {'last': 0.0}

    def pace() -> None:
        now = time.monotonic()
        wait = state['last'] + interval_s - now
        if wait > 0:
            time.sleep(wait)
        state['last'] = time.monotonic()

    return pace


def _retry_public_get(url: str, timeout: float, max_bytes: int, *, getter=None) -> tuple[bytes, dict]:
    fn = getter or public_get
    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            raw, headers = fn(url, timeout, max_bytes)
            status = headers.get('http_status')
            if status in (429, 500, 502, 503, 504) and attempt < 2:
                retry_after = float(headers.get('retry_after') or 0)
                time.sleep(max(1.5 * (attempt + 1), min(retry_after, 15.0)))
                continue
            return raw, headers
        except SourceError as exc:
            last_exc = exc
            if exc.retryable and attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    if last_exc is not None:
        raise last_exc
    raise RuntimeError('UNREACHABLE_RETRY_LOOP')


def _read_current_index(storage: Path, dataset_id: str) -> tuple[str, dict, dict, Path]:
    manifest_path = storage / '_primus_metadata/release_manifest.json'
    manifest_raw = manifest_path.read_bytes()
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    manifest_doc = strict_json(manifest_raw)
    entries = {d['dataset_id']: d for d in manifest_doc['datasets']}
    entry = entries[dataset_id]
    ref = entry['release_index_reference']
    descriptor = strict_json((storage / ref['path']).read_bytes())
    index_path = storage / descriptor['index']['path']
    return manifest_sha, entry, descriptor, index_path


def _write_metrics_release(
    *,
    folder: Path,
    prefix: str,
    descriptor: dict,
    snapshot_sha: str,
    index_receipt: dict,
    reports: list[dict],
) -> dict:
    body = deepcopy(descriptor)
    proof = dict(
        status='F4_PRIVATE_VENUE_ORIGINAL_CAPTURE_AND_PUBLIC_OVERLAP',
        predecessor_sha256=snapshot_sha,
        groups=reports,
        index=index_receipt,
        consumer_released=False,
        actual_terminal_user_cas_required=True,
    )
    raw = encoded(proof)
    release.public_json(raw)
    exclusive_bytes(folder / 'incremental-source.json', raw)
    body.update(
        index=index_receipt['index'],
        predecessor_sha256=snapshot_sha,
        private_candidate_not_released=True,
        incremental_source_reference=dict(
            path=prefix + '/incremental-source.json',
            sha256=sha(folder / 'incremental-source.json'),
        ),
    )
    exclusive_json(folder / 'release.json', body)
    return dict(
        dataset_id=METRICS_ID,
        index=index_receipt,
        descriptor=dict(path=prefix + '/release.json', sha256=sha(folder / 'release.json')),
    )


def _write_daily_release(
    *,
    folder: Path,
    prefix: str,
    descriptor: dict,
    snapshot_sha: str,
    index_receipt: dict,
    reports: list[dict],
) -> dict:
    body = deepcopy(descriptor)
    proof = dict(
        status='F4_PRIVATE_VENUE_ORIGINAL_CAPTURE_AND_PUBLIC_OVERLAP',
        predecessor_sha256=snapshot_sha,
        groups=reports,
        index=index_receipt,
        consumer_released=False,
        actual_terminal_user_cas_required=True,
    )
    raw = encoded(proof)
    release.public_json(raw)
    exclusive_bytes(folder / 'incremental-source.json', raw)
    body.update(
        index=index_receipt['index'],
        predecessor_sha256=snapshot_sha,
        private_candidate_not_released=True,
        incremental_source_reference=dict(
            path=prefix + '/incremental-source.json',
            sha256=sha(folder / 'incremental-source.json'),
        ),
    )
    exclusive_json(folder / 'release.json', body)
    return dict(
        dataset_id=DAILY_ID,
        index=index_receipt,
        descriptor=dict(path=prefix + '/release.json', sha256=sha(folder / 'release.json')),
    )


def _clone_sqlite(src: Path, dst: Path) -> sqlite3.Connection:
    require(not dst.exists(), f'VENUE_CATCHUP_INDEX_EXISTS:{dst}')
    fd = os.open(dst, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    db = sqlite3.connect(dst)
    try:
        with closing(sqlite3.connect(src.as_uri() + '?mode=ro&immutable=1', uri=True)) as prev:
            prev.execute('PRAGMA query_only=ON')
            prev.execute('PRAGMA cache_size=-4096')
            prev.backup(db, pages=256)
        db.execute('PRAGMA journal_mode=DELETE')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA cache_size=-4096')
        db.execute('PRAGMA temp_store=FILE')
        require(db.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'VENUE_CATCHUP_BACKUP_INTEGRITY')
        return db
    except BaseException:
        db.close()
        raise


def catchup_metrics(
    *,
    storage: Path = PHYSICAL_STORAGE,
    reader_storage: Path = STORAGE,
    lock_path: Path = RUN_LOCK_PATH,
    state_root: Path = STATE_ROOT,
    max_pages: int = 30,
    pace_seconds: float = REST_PACE_SECONDS,
    getter=None,
    run_probes: bool = True,
    now_ms: int | None = None,
) -> dict:
    """Seed missing Top-9 metrics symbols and catch up all 9 series to live now - 5m."""
    if storage == PHYSICAL_STORAGE:
        check_host_floors(storage=storage)
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    closed_ms = max(0, now_ms - 2 * MINUTE) // venue_compat.METRICS_STEP_MS * venue_compat.METRICS_STEP_MS

    # Phase 1: paced public REST fetches without holding RUN_LOCK_PATH.
    _, _, _, idx_path = _read_current_index(storage, METRICS_ID)
    with closing(sqlite3.connect(idx_path.as_uri() + '?mode=ro&immutable=1', uri=True)) as ro_db:
        existing_rows = {
            r[0]: r
            for r in ro_db.execute(
                "SELECT instrument,id,market,rows,first_ms,last_ms,base,quote,expiry_ms,source_disposition "
                "FROM series WHERE kind='metrics' AND interval='5m'"
            ).fetchall()
        }

    pace = _make_pacer(pace_seconds)
    fetched: dict[str, tuple[list[dict], dict]] = {}
    fetch_errors: list[dict] = []
    for sym in venue_compat.METRICS_TOP9:
        base, quote, _ = sym.split('-')
        inst = Instrument(sym, 'SWAP', base, quote, None, None).validate()
        ex = existing_rows.get(sym)
        if ex is not None and ex[5] + venue_compat.METRICS_STEP_MS >= closed_ms:
            print(f'[metrics] {sym}: already current ({_iso_ms(ex[5])})', flush=True)
            continue
        stop_before_ms = (ex[5] - venue_compat.METRICS_STEP_MS) if ex is not None else 0
        print(f'[metrics] fetching {sym} (old_last={_iso_ms(ex[5]) if ex else "NEW"})...', flush=True)
        try:
            proj, stats = venue_compat.fetch_metrics_5m_window(
                inst,
                now_ms=now_ms,
                stop_before_ms=stop_before_ms,
                max_pages=max_pages,
                pace=pace,
                shared=None,
                cycle_id=None,
                getter=lambda url, to, mb: _retry_public_get(url, to, mb, getter=getter),
            )
            fetched[sym] = (proj, stats)
            print(
                f"[metrics] {sym}: fetched {len(proj)} joined rows "
                f"({_iso_ms(stats.get('first_ms'))} .. {_iso_ms(stats.get('last_ms'))})",
                flush=True,
            )
        except Exception as exc:
            fetch_errors.append({'instrument': sym, 'error': f'{type(exc).__name__}:{exc}'})
            print(f'[metrics] {sym}: ERROR {type(exc).__name__}: {exc}', flush=True)

    if not fetched:
        return dict(status='IDLE_NO_FETCHED_METRICS', errors=fetch_errors, symbols=[])

    # Phase 2: lock-protected index assembly + atomic CAS publish.
    def guard(incoming: int = 0, *, force: bool = False) -> None:
        return None

    def charge(kind: str, size: int) -> None:
        return None

    with exclusive_lock(lock_path, blocking=True):
        manifest_sha, entry, descriptor, cur_idx_path = _read_current_index(storage, METRICS_ID)
        snapshot_sha = entry['release_index_reference']['sha256']
        cycle_id = hashlib.sha256(f'venue-catchup-metrics-{time.time_ns()}'.encode()).hexdigest()
        cycle_dir = state_root / 'cycles' / f'venue-catchup-metrics-{cycle_id[:12]}'
        candidate_dir = cycle_dir / 'candidate'
        prefix = f'crypto/okx/metrics/dataset={METRICS_ID}/snapshot=f4-{cycle_id}'
        folder = candidate_dir / prefix
        folder.mkdir(mode=0o700, parents=True)

        db = _clone_sqlite(cur_idx_path, folder / 'index.sqlite')
        reports: list[dict] = []
        touched_series: list[dict] = []
        seeded_count = 0
        try:
            old_parts_count = db.execute('SELECT count(*) FROM parts').fetchone()[0]
            old_series_count = db.execute('SELECT count(*) FROM series').fetchone()[0]
            old_universe_count = db.execute('SELECT count(*) FROM universe').fetchone()[0]
            next_sid = (db.execute('SELECT MAX(id) FROM series').fetchone()[0] or 0) + 1

            with CycleReaders(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge) as readers:
                for sym in venue_compat.METRICS_TOP9:
                    if sym not in fetched:
                        continue
                    projected, fetch_stats = fetched[sym]
                    if not projected:
                        continue
                    base, quote, _ = sym.split('-')
                    inst = Instrument(sym, 'SWAP', base, quote, None, None).validate()
                    row = db.execute(
                        'SELECT id,rows,first_ms,last_ms,source_disposition FROM series '
                        "WHERE market='SWAP' AND instrument=? AND kind='metrics' AND interval='5m'",
                        (sym,),
                    ).fetchone()
                    overlap_revisions: list[dict] = []
                    if row is not None:
                        sid, old_rows, old_first_ms, old_last_ms, old_disp = row
                        by_ts = {r['time']: r for r in projected}
                        if old_last_ms in by_ts:
                            reader = readers.reader('open_interest', inst)
                            ov = reader.page(sym, start_ms=old_last_ms, end_ms=old_last_ms + venue_compat.METRICS_STEP_MS, max_rows=4)
                            pub_rows = ov['table'].to_pylist()
                            if pub_rows:
                                pub_row = pub_rows[-1]
                                live_row = by_ts[old_last_ms]
                                for field in venue_compat.METRICS_COMPARE_FIELDS:
                                    if pub_row.get(field) != live_row.get(field):
                                        overlap_revisions.append({
                                            'time': old_last_ms,
                                            'field': field,
                                            'published': str(pub_row.get(field)),
                                            'live': str(live_row.get(field)),
                                        })
                        new_rows = [r for r in projected if old_last_ms < r['time'] < closed_ms][:MAX_ROWS]
                        if not new_rows:
                            continue
                        is_new = False
                    else:
                        sid = next_sid
                        next_sid += 1
                        old_rows = 0
                        old_first_ms = None
                        old_last_ms = None
                        old_disp = ''
                        new_rows = [r for r in projected if r['time'] < closed_ms][:MAX_ROWS]
                        if not new_rows:
                            continue
                        is_new = True

                    shard_folder = f'compat-metrics-{sym}'
                    (folder / shard_folder).mkdir(mode=0o700, exist_ok=True)
                    rel_under = Path(shard_folder) / 'part-00000000.parquet'
                    receipt = venue_compat._write_venue_shard(
                        folder,
                        rel_under,
                        new_rows,
                        kind='metrics',
                        amount_scale=24,
                        expected_interval='5m',
                        guard=guard,
                        charge=charge,
                    )
                    relative = f'{prefix}/{shard_folder}/part-00000000.parquet'
                    hash_file(
                        candidate_dir / relative,
                        expected_size=receipt['bytes'],
                        expected_sha=receipt['sha256'],
                        maximum=16 * MIB,
                        guard=guard,
                        charge=charge,
                    )
                    timestamps = [r['time'] for r in new_rows]
                    with db:
                        if is_new:
                            runs = venue_compat._contiguous_runs(timestamps, venue_compat.METRICS_STEP_MS)
                            disp = (
                                'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'
                                if len(runs) > 1
                                else 'ACCEPTED_OBSERVED_SUBSET_NOT_FULL_HISTORY'
                            )
                            db.execute(
                                'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                                (sid, 'SWAP', sym, 'metrics', '5m', len(new_rows), timestamps[0], timestamps[-1],
                                 base, quote, None, 0, disp),
                            )
                            for rs, re_ms, rc in runs:
                                db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)', (sid, rs, re_ms, rc, rc, 0))
                            seeded_count += 1
                            gap_before_ms = 0
                        else:
                            has_gap_before = timestamps[0] > old_last_ms + venue_compat.METRICS_STEP_MS
                            gap_before_ms = timestamps[0] - (old_last_ms + venue_compat.METRICS_STEP_MS) if has_gap_before else 0
                            runs = venue_compat._update_coverage_runs(db, sid, timestamps, venue_compat.METRICS_STEP_MS)
                            disp = (
                                'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'
                                if (has_gap_before or len(runs) > 1 or 'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' in (old_disp or ''))
                                else 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'
                            )
                            db.execute(
                                'UPDATE series SET rows=rows+?, last_ms=?, source_complete=0, source_disposition=? WHERE id=?',
                                (len(new_rows), receipt['last_ms'], disp, sid),
                            )
                        db.execute(
                            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                            (sid, relative, receipt['sha256'], receipt['bytes'], receipt['rows'], receipt['first_ms'], receipt['last_ms']),
                        )
                    rep = dict(
                        dataset_id=METRICS_ID,
                        instrument=sym,
                        market='SWAP',
                        status='SEEDED_TOP9' if is_new else 'EXTENDED',
                        old_rows=old_rows,
                        old_last_ms=old_last_ms,
                        old_last_utc=_iso_ms(old_last_ms),
                        new_rows=len(new_rows),
                        first_new_ms=timestamps[0],
                        first_new_utc=_iso_ms(timestamps[0]),
                        last_new_ms=receipt['last_ms'],
                        last_new_utc=_iso_ms(receipt['last_ms']),
                        gap_before_ms=gap_before_ms,
                        runs_inserted=len(runs),
                        overlap_revisions=overlap_revisions,
                        shard=relative,
                        sha256=receipt['sha256'],
                        bytes=receipt['bytes'],
                    )
                    reports.append(rep)
                    touched_series.append(dict(
                        series_id=sid,
                        old_rows=old_rows,
                        new_rows=len(new_rows),
                        old_first_ms=timestamps[0] if is_new else old_first_ms,
                        first_new_ms=timestamps[0],
                        last_new_ms=receipt['last_ms'],
                        group_sha256=hashlib.sha256(encoded([METRICS_ID, 'SWAP', sym, receipt['sha256']])).hexdigest(),
                    ))

            if not reports:
                db.close()
                return dict(status='IDLE_NO_NEW_METRICS_ROWS', errors=fetch_errors, symbols=[])

            require(db.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'VENUE_CATCHUP_METRICS_INTEGRITY')
            new_series_count = db.execute('SELECT count(*) FROM series').fetchone()[0]
            new_parts_count = db.execute('SELECT count(*) FROM parts').fetchone()[0]
            new_universe_count = db.execute('SELECT count(*) FROM universe').fetchone()[0]
            require(
                new_series_count == old_series_count + seeded_count
                and new_parts_count == old_parts_count + len(reports)
                and new_universe_count == old_universe_count,
                'VENUE_CATCHUP_METRICS_COUNTS',
            )
            for item in touched_series:
                chk = db.execute('SELECT rows,first_ms,last_ms FROM series WHERE id=?', (item['series_id'],)).fetchone()
                require(
                    chk == (item['old_rows'] + item['new_rows'], item['old_first_ms'], item['last_new_ms']),
                    'VENUE_CATCHUP_METRICS_ROW_CONSERVATION',
                )
        finally:
            db.close()

        idx_file = folder / 'index.sqlite'
        idx_sha, _ = hash_file(idx_file, expected_size=idx_file.stat().st_size, maximum=256 * MIB, guard=guard, charge=charge)
        sync_dir(folder)
        index_receipt = dict(
            status='VENUE_CATCHUP_METRICS_TOP9_NOT_RELEASE',
            index=dict(path=prefix + '/index.sqlite', sha256=idx_sha, bytes=idx_file.stat().st_size),
            prior_snapshot_sha256=snapshot_sha,
            prior_index=descriptor['index'],
            tails=touched_series,
            old_market_shards_rewritten=0,
            seeded_series=seeded_count,
            consumer_released=False,
        )
        venue_entry = _write_metrics_release(
            folder=folder,
            prefix=prefix,
            descriptor=descriptor,
            snapshot_sha=snapshot_sha,
            index_receipt=index_receipt,
            reports=reports,
        )
        result = dict(
            status='F4_CLEAN_CYCLE_COMPLETE',
            mode='venue-catchup-metrics',
            cycle=cycle_id,
            cycle_dir=str(cycle_dir),
            manifest_sha256=manifest_sha,
            venue=[venue_entry],
            core={'status': 'IDLE', 'changes': []},
            liquidity={'status': 'IDLE', 'new_rows': 0},
            skipped=fetch_errors,
        )
        atomic_write_json(cycle_dir / 'result.json', result)
        pub = publish.publish_cycle(result, storage=storage, reader_storage=reader_storage, run_probes=run_probes)

    summary = dict(
        status=pub['status'],
        cycle=cycle_id,
        changed_datasets=pub.get('changed_datasets', []),
        manifest_sha256=pub.get('cas', {}).get('new_manifest_sha256', manifest_sha),
        seeded_count=seeded_count,
        updated_count=len(reports) - seeded_count,
        fetch_errors=fetch_errors,
        symbols=[
            {k: r[k] for k in ('instrument', 'status', 'old_last_utc', 'first_new_utc', 'last_new_utc', 'new_rows', 'gap_before_ms', 'runs_inserted')}
            | {'overlap_revisions': len(r['overlap_revisions'])}
            for r in reports
        ],
    )
    print(json.dumps(summary, indent=2, sort_keys=True), flush=True)
    return summary


def catchup_daily(
    *,
    storage: Path = PHYSICAL_STORAGE,
    reader_storage: Path = STORAGE,
    lock_path: Path = RUN_LOCK_PATH,
    state_root: Path = STATE_ROOT,
    max_pages: int = 4,
    pace_seconds: float = REST_PACE_SECONDS,
    getter=None,
    run_probes: bool = True,
    now_ms: int | None = None,
) -> dict:
    """Catch up all active okx_daily_universe_v1 series straight to closed T-1 in 1 GET per symbol."""
    if storage == PHYSICAL_STORAGE:
        check_host_floors(storage=storage)
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    base_closed_ms = max(0, now_ms - 2 * MINUTE) // DAY * DAY

    # Phase 1: paced public REST scan of stale series without holding RUN_LOCK_PATH.
    _, _, _, idx_path = _read_current_index(storage, DAILY_ID)
    with closing(sqlite3.connect(idx_path.as_uri() + '?mode=ro&immutable=1', uri=True)) as ro_db:
        all_series = ro_db.execute(
            "SELECT id,market,instrument,rows,first_ms,last_ms,base,quote,expiry_ms,source_disposition "
            "FROM series WHERE kind='bars' AND interval='1Dutc' ORDER BY id"
        ).fetchall()

    pace = _make_pacer(pace_seconds)
    url_cache: dict[str, tuple[bytes, dict]] = {}
    scanned_last_ms: dict[str, int] = {}
    already_current = 0
    fetch_errors: list[dict] = []
    stale_targets = []
    for row in all_series:
        _, market, sym, _, _, last_ms, _, _, expiry_ms, _ = row
        sym_closed = base_closed_ms if expiry_ms is None else min(base_closed_ms, (expiry_ms // DAY) * DAY)
        if last_ms + DAY >= sym_closed:
            already_current += 1
        else:
            stale_targets.append((sym, last_ms, sym_closed))

    print(
        f'[daily] total={len(all_series)} already_current={already_current} '
        f'stale={len(stale_targets)} target_closed_utc={_iso_ms(base_closed_ms)}',
        flush=True,
    )

    for i, (sym, last_ms, sym_closed) in enumerate(stale_targets, 1):
        before_ms = max(0, last_ms - DAY)
        cursor_after = sym_closed
        pages = 0
        try:
            while pages < max_pages and cursor_after > last_ms:
                params = {'instId': sym, 'bar': '1Dutc', 'limit': '100', 'after': str(cursor_after)}
                if before_ms > 0:
                    params['before'] = str(before_ms)
                url = 'https://openapi.okx.com/api/v5/market/history-candles?' + urllib.parse.urlencode(sorted(params.items()))
                pace()
                raw, headers = _retry_public_get(url, 15, 4 * MIB, getter=getter)
                url_cache[url] = (raw, headers)
                pages += 1
                status = headers.get('http_status')
                if status == 400 and b'"51001"' in raw:
                    break
                if status != 200:
                    break
                try:
                    data = decode_envelope(raw)
                except SourceError:
                    break
                if not data or len(data) < 100:
                    break
                page_oldest = min(int(c[0]) for c in data)
                if page_oldest <= last_ms or page_oldest >= cursor_after:
                    break
                cursor_after = page_oldest
            scanned_last_ms[sym] = last_ms
        except Exception as exc:
            fetch_errors.append({'instrument': sym, 'error': f'{type(exc).__name__}:{exc}'})
        if i % 50 == 0 or i == len(stale_targets):
            print(f'[daily] scan progress {i}/{len(stale_targets)} (cached_urls={len(url_cache)}, errors={len(fetch_errors)})', flush=True)

    # Phase 2: lock-protected TailIndex assembly + atomic CAS publish.
    def guard(incoming: int = 0, *, force: bool = False) -> None:
        return None

    def charge(kind: str, size: int) -> None:
        return None

    def cached_getter(url: str, timeout: float, max_bytes: int) -> tuple[bytes, dict]:
        if url not in url_cache:
            raise RuntimeError(f'CACHE_MISS:{url}')
        return url_cache[url]

    with exclusive_lock(lock_path, blocking=True):
        manifest_sha, entry, descriptor, _ = _read_current_index(storage, DAILY_ID)
        snapshot_sha = entry['release_index_reference']['sha256']
        cycle_id = hashlib.sha256(f'venue-catchup-daily-{time.time_ns()}'.encode()).hexdigest()
        cycle_dir = state_root / 'cycles' / f'venue-catchup-daily-{cycle_id[:12]}'
        candidate_dir = cycle_dir / 'candidate'
        candidate_dir.mkdir(mode=0o700, parents=True)
        prefix = f'crypto/okx/ohlcv/dataset={DAILY_ID}/snapshot=f4-{cycle_id}'

        reports: list[dict] = []
        skipped_delisted: list[str] = []
        skipped_empty: list[str] = []
        skipped_concurrent: list[str] = []
        skipped_other: list[dict] = list(fetch_errors)
        overlap_revisions_total = 0

        with ExitStack() as stack:
            readers = stack.enter_context(CycleReaders(storage, manifest_sha256=manifest_sha, guard=guard, charge=charge))
            idx = TailIndex(
                storage,
                candidate_dir,
                dataset_id=DAILY_ID,
                snapshot_sha256=snapshot_sha,
                index=descriptor['index'],
                prefix=prefix,
                ranking_day_ms=None,
                guard=guard,
                charge=charge,
                rotating_daily=False,
            )
            stack.callback(idx.close)
            for sym, phase1_last_ms in scanned_last_ms.items():
                cur = idx.db.execute(
                    "SELECT last_ms FROM series WHERE instrument=? AND kind='bars' AND interval='1Dutc'",
                    (sym,),
                ).fetchone()
                if cur is None or cur[0] != phase1_last_ms:
                    skipped_concurrent.append(sym)
                    continue
                try:
                    res = venue_compat.extend_daily_tail(
                        idx,
                        storage=storage,
                        manifest_sha=manifest_sha,
                        readers=readers,
                        instrument_id=sym,
                        now_ms=now_ms,
                        pace=lambda: None,
                        shared=None,
                        cycle_id=cycle_id,
                        guard=guard,
                        charge=charge,
                        getter=cached_getter,
                        max_pages=max_pages,
                    )
                    st = res['status']
                    if res.get('new_rows', 0) > 0:
                        reports.append(res)
                        overlap_revisions_total += len(res.get('overlap_revisions', []))
                    elif st == 'SKIPPED_DELISTED_51001':
                        skipped_delisted.append(sym)
                    elif st in {'IDLE_NO_NEW_ROWS', 'IDLE_NO_NEW_CLOSED_WINDOW'}:
                        skipped_empty.append(sym)
                    else:
                        skipped_other.append({'instrument': sym, 'status': st})
                except Exception as exc:
                    skipped_other.append({'instrument': sym, 'error': f'{type(exc).__name__}:{exc}'})

            if not idx.touched:
                return dict(
                    status='IDLE_NO_DAILY_UPDATES',
                    total_series=len(all_series),
                    already_current=already_current,
                    skipped_delisted_count=len(skipped_delisted),
                    skipped_empty_count=len(skipped_empty),
                    skipped_other_count=len(skipped_other),
                    skipped_other_sample=skipped_other[:20],
                )
            index_receipt = idx.finish()
            venue_entry = _write_daily_release(
                folder=idx.folder,
                prefix=prefix,
                descriptor=descriptor,
                snapshot_sha=snapshot_sha,
                index_receipt=index_receipt,
                reports=reports,
            )

        result = dict(
            status='F4_CLEAN_CYCLE_COMPLETE',
            mode='venue-catchup-daily',
            cycle=cycle_id,
            cycle_dir=str(cycle_dir),
            manifest_sha256=manifest_sha,
            venue=[venue_entry],
            core={'status': 'IDLE', 'changes': []},
            liquidity={'status': 'IDLE', 'new_rows': 0},
            skipped=skipped_other,
        )
        atomic_write_json(cycle_dir / 'result.json', result)
        pub = publish.publish_cycle(result, storage=storage, reader_storage=reader_storage, run_probes=run_probes)

    max_last = max(r['last_new_ms'] for r in reports)
    min_last = min(r['last_new_ms'] for r in reports)
    summary = dict(
        status=pub['status'],
        cycle=cycle_id,
        changed_datasets=pub.get('changed_datasets', []),
        manifest_sha256=pub.get('cas', {}).get('new_manifest_sha256', manifest_sha),
        total_series=len(all_series),
        updated_count=len(reports),
        already_current_count=already_current,
        skipped_delisted_count=len(skipped_delisted),
        skipped_delisted_sample=skipped_delisted[:20],
        skipped_empty_count=len(skipped_empty),
        skipped_empty_sample=skipped_empty[:20],
        skipped_concurrent_count=len(skipped_concurrent),
        skipped_other_count=len(skipped_other),
        skipped_other_sample=skipped_other[:20],
        overlap_revisions_total=overlap_revisions_total,
        min_updated_last_utc=_iso_ms(min_last),
        max_updated_last_utc=_iso_ms(max_last),
        total_new_rows=sum(r['new_rows'] for r in reports),
    )
    print(json.dumps(summary, indent=2, sort_keys=True), flush=True)
    return summary


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description='One-shot catch-up for OKX 5m metrics (Top-9) and Daily Matrix')
    p.add_argument('--metrics', action='store_true', help='Seed SWAP_P3 and catch up all 9 topcoins in okx_futures_metrics_5m_v1')
    p.add_argument('--daily', action='store_true', help='Catch up all active okx_daily_universe_v1 series to closed T-1')
    p.add_argument('--pace-seconds', type=float, default=REST_PACE_SECONDS)
    args = p.parse_args(argv)
    if not args.metrics and not args.daily:
        p.error('Specify --metrics and/or --daily')
    if args.metrics:
        catchup_metrics(pace_seconds=args.pace_seconds)
    if args.daily:
        catchup_daily(pace_seconds=args.pace_seconds)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
