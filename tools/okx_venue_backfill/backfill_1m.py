"""Resumable OKX 1m SWAP OHLCV historical backfill & atomic CAS publisher for okx_ohlcv_1m_v1.

Fetches historical closed 1m candles backwards from the current published `first_ms`
to exchange listing via `/api/v5/market/history-candles`, verifies boundary overlap
against existing Parquet shards, writes canonical Zstd Parquet shards via
`venue_canonical_writer.write_canonical_rows`, and atomically publishes a merged
snapshot preserving all existing series & live F4 tail parts.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from copy import deepcopy
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import pyarrow.parquet as pq

from collectors.okx.catalog import strict_json
from collectors.okx.client import SourceError, decode_envelope, public_get
from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.snapshot_catalog import project_advance, stage_catalog
from collectors.okx.venue_bars import DAY, MINUTE, Instrument, normalize_candle, require
from collectors.okx.venue_canonical_writer import MAX_ROWS, write_canonical_rows
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_minute_plan import normalize_archive_minute
from loaders.okx_venue import CONTRACT as VENUE_CONTRACT, OHLCV_ID
from storage_manifest import (
    read_release_manifest,
    release_manifest_path,
    validate_accepted_release_manifest,
    write_release_manifest,
)
from tools.okx_f4_clean.state import MANIFEST_LOCK, PHYSICAL, RUN_LOCK_PATH, exclusive_lock
from tools.okx_overnight import f_finish_f4_index as f4_index
from tools.okx_overnight import f_finish_f4_release as f4_release
from tools.okx_overnight import n03_acl
from tools.okx_overnight.f_finish_f4_placement import rename_new_directory
from tools.okx_overnight.night_n2_release_data import bar_projection

PHYSICAL_STORAGE = PHYSICAL / 'storage'
DEFAULT_STATE_DIR = PHYSICAL / 'state/okx_venue_backfill'
DEFAULT_SYMBOLS = ('BNB-USDT-SWAP', 'DOGE-USDT-SWAP', 'SOL-USDT-SWAP')
COMPARE_FIELDS = (
    'open',
    'high',
    'low',
    'close',
    'volume',
    'quote_volume',
    'volume_native',
    'volume_ccy',
)


def ts_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')


def _safe_sym_folder(symbol: str) -> str:
    return f'backfill-{symbol}'


def market_for_symbol(symbol: str) -> str:
    """Return OKX instType ('SWAP' or 'SPOT') inferred from native OKX symbol."""
    return 'SWAP' if symbol.endswith('-SWAP') else 'SPOT'


def load_existing_series_info(storage: Path, symbol: str) -> dict:
    """Read current published series metadata and first bar row for exact seam verification."""
    manifest = validate_accepted_release_manifest(read_release_manifest(storage))
    entry = next((d for d in manifest['datasets'] if d['dataset_id'] == OHLCV_ID), None)
    require(entry is not None, f'BACKFILL_MISSING_DATASET:{OHLCV_ID}')
    rel_ref = entry['release_index_reference']
    rel_path = storage / rel_ref['path']
    rel_raw = rel_path.read_bytes()
    require(hashlib.sha256(rel_raw).hexdigest() == rel_ref['sha256'], 'BACKFILL_RELEASE_SHA_MISMATCH')
    release_doc = json.loads(rel_raw)
    idx_ref = release_doc['index']
    idx_path = storage / idx_ref['path']
    require(sha(idx_path) == idx_ref['sha256'], 'BACKFILL_INDEX_SHA_MISMATCH')

    with closing(sqlite3.connect(idx_path.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        srow = db.execute(
            'SELECT id,market,instrument,kind,interval,rows,first_ms,last_ms,base,quote,expiry_ms,'
            'source_complete,source_disposition FROM series '
            "WHERE market='SWAP' AND instrument=? AND kind='bars' AND interval='1m'",
            (symbol,),
        ).fetchone()
        require(srow is not None, f'BACKFILL_SERIES_NOT_FOUND:{symbol}')
        sid = srow[0]
        first_part = db.execute(
            'SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts WHERE series_id=? ORDER BY first_ms ASC LIMIT 1',
            (sid,),
        ).fetchone()
        require(first_part is not None, f'BACKFILL_NO_PARTS:{symbol}')

    p_path = storage / first_part[0]
    require(sha(p_path) == first_part[1], f'BACKFILL_FIRST_PART_SHA_MISMATCH:{symbol}')
    with pq.ParquetFile(p_path) as pf:
        first_row = pf.read_row_group(0, use_threads=False).to_pylist()[0]
    require(first_row['time'] == srow[6], f'BACKFILL_FIRST_ROW_TIME_MISMATCH:{symbol}')
    return dict(
        series_id=sid,
        symbol=symbol,
        base=srow[8],
        quote=srow[9],
        expiry_ms=srow[10],
        existing_rows=srow[5],
        existing_first_ms=srow[6],
        existing_last_ms=srow[7],
        existing_first_bar={k: str(first_row[k]) for k in COMPARE_FIELDS},
        manifest_sha256=hashlib.sha256(release_manifest_path(storage).read_bytes()).hexdigest(),
        release_sha256=rel_ref['sha256'],
    )


def _okx_get_envelope(path: str, params: dict[str, str], *, timeout: float = 15.0, max_retries: int = 10) -> tuple[list, str, int]:
    """Rate-limit-resilient public OKX GET with jittered backoff returning (data, sha256, observed_ms)."""
    url = 'https://www.okx.com' + path + '?' + urllib.parse.urlencode(sorted(params.items()))
    for attempt in range(max_retries):
        try:
            raw, headers = public_get(url, timeout, 4 * 1024 * 1024)
            observed_ms = int(time.time() * 1000)
            status = headers.get('http_status', 200)
            if status != 200:
                retryable = status == 429 or 500 <= status <= 599
                if retryable and attempt + 1 < max_retries:
                    delay = max(float(headers.get('retry_after', 0) or 0), min(60.0, 1.5 * (2 ** attempt)))
                    time.sleep(delay + random.uniform(0.1, 0.5))
                    continue
                raise RuntimeError(f'OKX_HTTP_{status}: {url}')
            data = decode_envelope(raw)
            return data, hashlib.sha256(raw).hexdigest(), observed_ms
        except SourceError as exc:
            if exc.retryable and attempt + 1 < max_retries:
                delay = max(float(exc.retry_after or 0), min(60.0, 1.5 * (2 ** attempt)))
                time.sleep(delay + random.uniform(0.1, 0.5))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt + 1 < max_retries:
                time.sleep(min(60.0, 1.5 * (2 ** attempt)) + random.uniform(0.1, 0.5))
                continue
            raise
    raise RuntimeError(f'OKX_MAX_RETRIES_EXCEEDED: {url}')


def fetch_instrument_spec(symbol: str, *, getter=_okx_get_envelope) -> Instrument:
    """Fetch OKX SWAP or SPOT instrument metadata (omitting unreliable SPOT migration listTime)."""
    inst_type = market_for_symbol(symbol)
    data, _, _ = getter('/api/v5/public/instruments', {'instType': inst_type, 'instId': symbol})
    require(len(data) == 1 and data[0].get('instId') == symbol, f'OKX_INSTRUMENT_NOT_FOUND:{symbol}')
    rec = data[0]
    if inst_type == 'SPOT':
        pieces = symbol.split('-')
        require(len(pieces) == 2, f'OKX_SPOT_BAD_SYMBOL:{symbol}')
        base, quote = pieces
        listed_ms = None
    else:
        base, quote = rec['instFamily'].split('-')
        listed_ms = int(rec['listTime']) if rec.get('listTime') else None
    return Instrument(inst_id=symbol, inst_type=inst_type, base=base, quote=quote, expiry_ms=None, listed_ms=listed_ms).validate()


def verify_overlap_bar(candle: list[str], *, existing_first_bar: dict[str, str], inst: Instrument, observed_ms: int, source_sha256: str) -> None:
    norm = normalize_candle(candle, inst, interval='1m', observed_ms=observed_ms, source_sha256=source_sha256)
    require(norm is not None, 'OVERLAP_UNCONFIRMED_CANDLE')
    for field in COMPARE_FIELDS:
        require(norm[field] == Decimal(existing_first_bar[field]),
                f'OVERLAP_MISMATCH:{inst.inst_id}:{field}:{norm[field]}!={existing_first_bar[field]}')


def _open_checkpoint(db_path: Path, *, symbol: str, existing_first_ms: int, listed_ms: int | None, initial_cursor_ms: int) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path, timeout=30)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=NORMAL')
    db.execute('PRAGMA cache_size=-32768')
    db.executescript(
        '''
        CREATE TABLE IF NOT EXISTS meta(
            id INTEGER PRIMARY KEY CHECK(id=1),
            symbol TEXT NOT NULL,
            existing_first_ms INTEGER NOT NULL,
            listed_ms INTEGER,
            cursor_ms INTEGER NOT NULL,
            pages INTEGER NOT NULL,
            completed INTEGER NOT NULL,
            verified_overlap INTEGER NOT NULL,
            pre_listing_skipped INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS candles(
            time INTEGER PRIMARY KEY,
            raw_json TEXT NOT NULL,
            observed_ms INTEGER NOT NULL,
            source_sha256 TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'okx_history_candles'
        );
        CREATE TABLE IF NOT EXISTS cdn_months(
            ym TEXT PRIMARY KEY,
            zip_sha256 TEXT NOT NULL,
            rows INTEGER NOT NULL,
            min_ms INTEGER NOT NULL,
            max_ms INTEGER NOT NULL
        );
        '''
    )
    cols = {r[1] for r in db.execute('PRAGMA table_info(candles)')}
    if 'source' not in cols:
        db.execute("ALTER TABLE candles ADD COLUMN source TEXT NOT NULL DEFAULT 'okx_history_candles'")
    row = db.execute('SELECT existing_first_ms, listed_ms FROM meta WHERE id=1').fetchone()
    if row is None:
        with db:
            db.execute(
                'INSERT INTO meta VALUES(1,?,?,?,?,0,0,0,0)',
                (symbol, existing_first_ms, listed_ms, initial_cursor_ms),
            )
    else:
        require(row[0] == existing_first_ms, f'CHECKPOINT_FIRST_MS_CHANGED:{row[0]}!={existing_first_ms}')
    return db


TZ_OKX_MOD2 = timezone(timedelta(hours=8))


def _parse_cdn_range(spec: str) -> tuple[str, ...]:
    """Parse comma-separated YYYYMM tokens or YYYYMM:YYYYMM ranges into an ordered unique tuple."""
    if not spec:
        return ()
    out: list[str] = []
    for raw_tok in spec.split(','):
        tok = raw_tok.strip()
        if not tok:
            continue
        if ':' in tok:
            start_ym, end_ym = tok.split(':', 1)
            require(
                len(start_ym) == 6 and len(end_ym) == 6 and start_ym.isdigit() and end_ym.isdigit() and start_ym <= end_ym,
                f'INVALID_CDN_RANGE:{tok}',
            )
            y, m = int(start_ym[:4]), int(start_ym[4:])
            ey, em = int(end_ym[:4]), int(end_ym[4:])
            while (y, m) <= (ey, em):
                out.append(f'{y:04d}{m:02d}')
                y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        else:
            require(len(tok) == 6 and tok.isdigit(), f'INVALID_CDN_MONTH:{tok}')
            out.append(tok)
    return tuple(dict.fromkeys(out))


def _download_bytes(url: str, *, timeout: float = 30.0, max_retries: int = 7) -> bytes:
    for attempt in range(max_retries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'primus-hmd-backfill/1.0'})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            if (exc.code == 429 or 500 <= exc.code <= 599) and attempt + 1 < max_retries:
                time.sleep(min(30.0, 1.5 * (2 ** attempt)) + random.uniform(0.1, 0.5))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt + 1 < max_retries:
                time.sleep(min(30.0, 1.5 * (2 ** attempt)) + random.uniform(0.1, 0.5))
                continue
            raise
    raise RuntimeError(f'CDN_DOWNLOAD_FAILED:{url}')


def _month_interval_ms(ym: str) -> tuple[int, int]:
    start_dt = datetime(int(ym[:4]), int(ym[4:]), 1, tzinfo=TZ_OKX_MOD2)
    next_dt = start_dt.replace(year=start_dt.year + (start_dt.month == 12), month=start_dt.month % 12 + 1)
    return int(start_dt.timestamp() * 1000), int(next_dt.timestamp() * 1000)


def _day_interval_ms(stamp_ms: int) -> tuple[str, str, int, int]:
    d = datetime.fromtimestamp(stamp_ms / 1000, tz=TZ_OKX_MOD2).date()
    start_dt = datetime(d.year, d.month, d.day, tzinfo=TZ_OKX_MOD2)
    start_ms = int(start_dt.timestamp() * 1000)
    return d.strftime('%Y%m%d'), d.strftime('%Y-%m-%d'), start_ms, start_ms + DAY


def _parse_module2_zip(
    zbytes: bytes,
    *,
    inst: Instrument,
    observed_ms: int,
    file_start_ms: int,
    file_end_ms: int,
) -> tuple[str, dict[int, tuple[dict, list[str]]]]:
    zip_sha = hashlib.sha256(zbytes).hexdigest()
    parsed: dict[int, tuple[dict, list[str]]] = {}
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith('.csv')]
        require(len(csv_names) == 1, f'MOD2_ZIP_MEMBER_COUNT:{len(csv_names)}')
        with zf.open(csv_names[0], 'r') as raw_stream:
            reader = csv.reader(io.TextIOWrapper(raw_stream, encoding='utf-8'))
            header = next(reader, None)
            require(header is not None, 'MOD2_EMPTY_CSV')
            idx = {name: i for i, name in enumerate(header)}
            req_cols = ('open_time', 'open', 'high', 'low', 'close', 'vol', 'vol_ccy', 'vol_quote', 'confirm')
            require(all(c in idx for c in req_cols), f'MOD2_BAD_HEADER:{header}')
            for values in reader:
                if not values:
                    continue
                if values[idx['confirm']] != '1':
                    raise ValueError(f'MOD2_UNCONFIRMED_ROW:{values[idx["open_time"]]}')
                for vcol in ('vol', 'vol_ccy', 'vol_quote'):
                    if values[idx[vcol]] in ('', 'None'):
                        raise ValueError(f'MOD2_MISSING_VOLUME:{vcol}:{values[idx["open_time"]]}')
                norm = normalize_archive_minute(
                    values,
                    header,
                    inst,
                    observed_ms=observed_ms,
                    source_sha256=zip_sha,
                    file_start_ms=file_start_ms,
                    file_end_ms=file_end_ms,
                )
                raw9 = [values[idx[k]] for k in req_cols]
                parsed[norm['time']] = (norm, raw9)
    require(bool(parsed), f'MOD2_NO_ROWS:{inst.inst_id}:{file_start_ms}')
    return zip_sha, parsed


def _verify_norm_match(a: dict, b: dict, *, context: str) -> None:
    for field in COMPARE_FIELDS:
        require(a[field] == b[field], f'{context}:{field}:{a[field]}!={b[field]}')


def _fetch_daily_archive_bar(
    *,
    symbol: str,
    stamp: int,
    inst: Instrument,
    observed_ms: int,
    adj_confirmed: list[tuple[int, dict]],
    daily_cache: dict[str, tuple[str, dict[int, tuple[dict, list[str]]]]],
    zip_downloader=_download_bytes,
) -> tuple[int, str, int, str, str]:
    yyyymmdd, ymd_dash, d_start, d_end = _day_interval_ms(stamp)
    if yyyymmdd not in daily_cache:
        url = f'https://static.okx.com/cdn/okex/traderecords/candlesticks/daily/{yyyymmdd}/{symbol}-candlesticks-{ymd_dash}.zip'
        zbytes = zip_downloader(url)
        daily_cache[yyyymmdd] = _parse_module2_zip(
            zbytes, inst=inst, observed_ms=observed_ms, file_start_ms=d_start, file_end_ms=d_end
        )
    zip_sha, parsed = daily_cache[yyyymmdd]
    require(stamp in parsed, f'DAILY_ARCHIVE_MISSING_BAR:{symbol}:{stamp}')
    for adj_ts, adj_norm in adj_confirmed:
        if adj_ts in parsed:
            _verify_norm_match(parsed[adj_ts][0], adj_norm, context=f'DAILY_ADJ_MISMATCH:{symbol}:{adj_ts}')
    _, raw9 = parsed[stamp]
    return (stamp, json.dumps(raw9, separators=(',', ':')), observed_ms, zip_sha, 'okx_archive_module2')


def _fill_missing_windows_via_rest(
    symbol: str,
    *,
    db: sqlite3.Connection,
    inst: Instrument,
    range_start_ms: int,
    range_end_ms: int,
    getter,
    interval_sec: float,
    zip_downloader=_download_bytes,
) -> int:
    """Scan [range_start_ms, range_end_ms) in SQLite, fill any missing windows via REST (+ CDN cross-check)."""
    ts_list = [
        r[0]
        for r in db.execute(
            'SELECT time FROM candles WHERE time>=? AND time<? ORDER BY time ASC',
            (range_start_ms, range_end_ms),
        )
    ]
    missing_windows: list[tuple[int, int]] = []
    if not ts_list or ts_list[0] > range_start_ms:
        missing_windows.append((range_start_ms, ts_list[0] if ts_list else range_end_ms))
    for i in range(1, len(ts_list)):
        if ts_list[i] - ts_list[i - 1] > MINUTE:
            missing_windows.append((ts_list[i - 1] + MINUTE, ts_list[i]))
    if ts_list and ts_list[-1] + MINUTE < range_end_ms:
        missing_windows.append((ts_list[-1] + MINUTE, range_end_ms))

    daily_cache: dict = {}
    seam_verified_count = 0
    for g_start, g_end in missing_windows:
        # Query slightly past g_end (up to range_end_ms) so OKX REST cross-checks adjacent CDN candles if present.
        cur = min(range_end_ms, g_end + 3 * MINUTE)
        print(f'[{symbol}] Filling CDN gap via REST: {ts_iso(g_start)} .. {ts_iso(g_end)} ({(g_end - g_start)//MINUTE}m)', flush=True)
        while cur > g_start:
            if interval_sec > 0:
                time.sleep(interval_sec)
            data, resp_sha, obs_ms = getter(
                '/api/v5/market/history-candles',
                {'instId': symbol, 'bar': '1m', 'limit': '300', 'after': str(cur)},
            )
            require(bool(data), f'GAP_FILL_EMPTY:{symbol}:{cur}')
            confirmed_adj = []
            unconfirmed = []
            oldest = None
            for c in data:
                st = int(c[0])
                if oldest is None or st < oldest:
                    oldest = st
                if st >= range_end_ms or st < g_start - 3 * MINUTE:
                    continue
                norm = normalize_candle(c, inst, interval='1m', observed_ms=obs_ms, source_sha256=resp_sha)
                if st >= g_end or st < g_start:
                    # Cross-check against existing CDN bar if one sits right at the boundary
                    if norm is not None:
                        existing_row = db.execute(
                            'SELECT raw_json, observed_ms, source_sha256 FROM candles WHERE time=?',
                            (st,),
                        ).fetchone()
                        if existing_row is not None:
                            cdn_norm = normalize_candle(
                                json.loads(existing_row[0]), inst, interval='1m',
                                observed_ms=existing_row[1], source_sha256=existing_row[2],
                            )
                            _verify_norm_match(norm, cdn_norm, context=f'GAP_EDGE_CDN_MISMATCH:{symbol}:{st}')
                            seam_verified_count += 1
                    continue
                if norm is None:
                    unconfirmed.append((st, c))
                else:
                    confirmed_adj.append((st, norm))
                    with db:
                        db.execute(
                            'INSERT OR IGNORE INTO candles(time, raw_json, observed_ms, source_sha256, source) VALUES(?,?,?,?,?)',
                            (st, json.dumps(c, separators=(',', ':')), obs_ms, resp_sha, 'okx_history_candles'),
                        )
            for st, c in unconfirmed:
                require(obs_ms - st >= 7 * DAY, f'UNCONFIRMED_RECENT_BAR_IN_GAP:{symbol}:{st}')
                rec = _fetch_daily_archive_bar(
                    symbol=symbol, stamp=st, inst=inst, observed_ms=obs_ms,
                    adj_confirmed=confirmed_adj, daily_cache=daily_cache, zip_downloader=zip_downloader,
                )
                with db:
                    db.execute(
                        'INSERT OR IGNORE INTO candles(time, raw_json, observed_ms, source_sha256, source) VALUES(?,?,?,?,?)',
                        rec,
                    )
            require(oldest is not None and oldest < cur, f'GAP_FILL_NO_PROGRESS:{cur}')
            cur = oldest

    filled_cnt = db.execute(
        'SELECT count(*) FROM candles WHERE time>=? AND time<?',
        (range_start_ms, range_end_ms),
    ).fetchone()[0]
    expected_cnt = (range_end_ms - range_start_ms) // MINUTE
    require(filled_cnt == expected_cnt, f'CDN_UPPER_WINDOW_STILL_INCOMPLETE:{filled_cnt}!={expected_cnt}')
    return seam_verified_count


def ingest_module2_monthly_cdn(
    symbol: str,
    *,
    db: sqlite3.Connection,
    inst: Instrument,
    cdn_months: tuple[str, ...],
    existing_first_ms: int,
    existing_first_bar: dict[str, str] | None,
    getter,
    interval_sec: float,
    zip_downloader=_download_bytes,
) -> tuple[int | None, int]:
    """Ingest clean OKX module=2 monthly ZIPs, skip bad/404 months, cross-verify REST overlaps, fill gaps."""
    for ym in cdn_months:
        f_start, f_end = _month_interval_ms(ym)
        if f_start >= existing_first_ms:
            continue
        already = db.execute('SELECT zip_sha256 FROM cdn_months WHERE ym=?', (ym,)).fetchone()
        if already is not None:
            continue
        url = f'https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/{ym}/{symbol}-candlesticks-{ym[:4]}-{ym[4:]}.zip'
        try:
            zbytes = zip_downloader(url)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                print(f'[{symbol}] CDN skip {ym}: HTTP 404 (REST will fill)', flush=True)
                continue
            raise
        obs_ms = int(time.time() * 1000)
        try:
            zip_sha, parsed = _parse_module2_zip(
                zbytes, inst=inst, observed_ms=obs_ms, file_start_ms=f_start, file_end_ms=f_end
            )
        except Exception as exc:
            print(f'[{symbol}] CDN skip {ym}: {exc} (REST will fill)', flush=True)
            continue

        # Cross-verify against any existing REST rows in this monthly bucket
        existing_rows = db.execute(
            'SELECT time, raw_json, observed_ms, source_sha256 FROM candles WHERE time>=? AND time<?',
            (f_start, f_end),
        ).fetchall()
        for ex_ts, ex_raw_json, ex_obs, ex_sha in existing_rows:
            if ex_ts in parsed:
                ex_norm = normalize_candle(json.loads(ex_raw_json), inst, interval='1m', observed_ms=ex_obs, source_sha256=ex_sha)
                _verify_norm_match(parsed[ex_ts][0], ex_norm, context=f'CDN_REST_MISMATCH:{symbol}:{ym}:{ex_ts}')

        if existing_first_bar is not None and existing_first_ms in parsed:
            cdn_bar = parsed[existing_first_ms][0]
            for field in COMPARE_FIELDS:
                require(cdn_bar[field] == Decimal(existing_first_bar[field]),
                        f'CDN_EXISTING_OVERLAP_MISMATCH:{symbol}:{field}')
            with db:
                db.execute('UPDATE meta SET verified_overlap=1 WHERE id=1')

        rows_to_insert = [
            (ts, json.dumps(raw9, separators=(',', ':')), obs_ms, zip_sha, 'okx_archive_module2')
            for ts, (_, raw9) in parsed.items()
            if ts < existing_first_ms
        ]
        if not rows_to_insert:
            continue
        min_ts = min(parsed)
        max_ts = max(parsed)
        with db:
            db.executemany(
                'INSERT OR IGNORE INTO candles(time, raw_json, observed_ms, source_sha256, source) VALUES(?,?,?,?,?)',
                rows_to_insert,
            )
            db.execute(
                'INSERT INTO cdn_months VALUES(?,?,?,?,?)',
                (ym, zip_sha, len(parsed), min_ts, max_ts),
            )
        print(f'[{symbol}] CDN ingested {ym}: {len(parsed)} rows ({ts_iso(min_ts)} .. {ts_iso(max_ts)}) verified={len(existing_rows)} overlap rows', flush=True)

    cdn_min_ms = db.execute('SELECT MIN(min_ms) FROM cdn_months').fetchone()[0]
    if cdn_min_ms is None:
        return None, db.execute('SELECT verified_overlap FROM meta WHERE id=1').fetchone()[0]
    require(cdn_min_ms < existing_first_ms, f'CDN_INVALID_MIN:{cdn_min_ms}')

    seam_checks = _fill_missing_windows_via_rest(
        symbol,
        db=db,
        inst=inst,
        range_start_ms=cdn_min_ms,
        range_end_ms=existing_first_ms,
        getter=getter,
        interval_sec=interval_sec,
        zip_downloader=zip_downloader,
    )
    if existing_first_bar is None:
        # For new series with no pre-existing Parquet tail, mark overlap verified once CDN gaps/tail filled
        if seam_checks > 0 or db.execute('SELECT count(*) FROM cdn_months').fetchone()[0] > 0:
            with db:
                db.execute('UPDATE meta SET verified_overlap=1 WHERE id=1')
    verified_overlap = db.execute('SELECT verified_overlap FROM meta WHERE id=1').fetchone()[0]
    return cdn_min_ms, verified_overlap


def analyze_gaps(timestamps: list[int]) -> tuple[list[list[int]], list[dict]]:
    """Compute exact contiguous intervals [start_ms, end_excl_ms, count] and any missing-minute gaps."""
    require(len(timestamps) > 0, 'BACKFILL_EMPTY_TIMESTAMPS')
    intervals: list[list[int]] = []
    gaps: list[dict] = []
    cur_start = timestamps[0]
    cur_prev = timestamps[0]
    cur_count = 1
    for ts in timestamps[1:]:
        diff = ts - cur_prev
        require(diff >= MINUTE and diff % MINUTE == 0, f'BACKFILL_NON_MONOTONIC_OR_UNALIGNED:{cur_prev}->{ts}')
        if diff == MINUTE:
            cur_prev = ts
            cur_count += 1
        else:
            intervals.append([cur_start, cur_prev + MINUTE, cur_count])
            gaps.append(dict(
                gap_start_ms=cur_prev + MINUTE,
                gap_end_ms=ts,
                gap_start_utc=ts_iso(cur_prev + MINUTE),
                gap_end_utc=ts_iso(ts),
                missing_minutes=(diff // MINUTE) - 1,
            ))
            cur_start = ts
            cur_prev = ts
            cur_count = 1
    intervals.append([cur_start, cur_prev + MINUTE, cur_count])
    return intervals, gaps


def materialize_shards(
    *,
    db: sqlite3.Connection,
    inst: Instrument,
    existing_first_ms: int,
    state_dir: Path,
    symbol: str,
    report_extra: dict | None = None,
) -> dict:
    """Stream sorted raw candles from checkpoint SQLite into verified 4096-row canonical Parquet shards."""
    meta = db.execute('SELECT completed, verified_overlap, pre_listing_skipped, pages FROM meta WHERE id=1').fetchone()
    require(meta is not None and meta[0] == 1, f'BACKFILL_NOT_COMPLETED:{symbol}')
    require(meta[1] == 1, f'BACKFILL_OVERLAP_NOT_VERIFIED:{symbol}')

    total_rows = db.execute('SELECT count(*) FROM candles').fetchone()[0]
    require(total_rows > 0, f'BACKFILL_NO_NEW_ROWS:{symbol}')

    shards_root = state_dir / 'shards'
    shards_root.mkdir(parents=True, exist_ok=True)
    folder = _safe_sym_folder(symbol)
    target_dir = shards_root / folder
    tmp_folder = f'tmp-{symbol}-{os.getpid()}'
    tmp_dir = shards_root / tmp_folder
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(mode=0o700, parents=True)

    parts_meta: list[dict] = []
    intervals: list[list[int]] = []
    gaps: list[dict] = []
    cur_start: int | None = None
    cur_prev: int | None = None
    cur_count = 0
    ordinal = 0
    first_ms: int | None = None
    last_ms: int | None = None

    try:
        cursor = db.execute('SELECT time, raw_json, observed_ms, source_sha256, source FROM candles ORDER BY time ASC')
        while True:
            raw_batch = cursor.fetchmany(MAX_ROWS)
            if not raw_batch:
                break
            projected_rows = []
            for ts, raw_json, obs_ms, src_sha, src_col in raw_batch:
                candle = json.loads(raw_json)
                norm = normalize_candle(candle, inst, interval='1m', observed_ms=obs_ms, source_sha256=src_sha)
                require(norm is not None, f'BACKFILL_UNCONFIRMED_IN_MATERIALIZE:{symbol}:{ts}')
                norm['source'] = src_col
                row = bar_projection(norm)
                require(row['time'] == ts and ts < existing_first_ms, f'BACKFILL_TIME_RANGE:{symbol}:{ts}')
                if first_ms is None:
                    first_ms = ts
                last_ms = ts
                if cur_start is None:
                    cur_start = ts
                    cur_prev = ts
                    cur_count = 1
                else:
                    diff = ts - cur_prev
                    require(diff >= MINUTE and diff % MINUTE == 0, f'BACKFILL_ORDER_ERR:{cur_prev}->{ts}')
                    if diff == MINUTE:
                        cur_prev = ts
                        cur_count += 1
                    else:
                        intervals.append([cur_start, cur_prev + MINUTE, cur_count])
                        gaps.append(dict(
                            gap_start_ms=cur_prev + MINUTE,
                            gap_end_ms=ts,
                            gap_start_utc=ts_iso(cur_prev + MINUTE),
                            gap_end_utc=ts_iso(ts),
                            missing_minutes=(diff // MINUTE) - 1,
                        ))
                        cur_start = ts
                        cur_prev = ts
                        cur_count = 1
                projected_rows.append(row)

            rel = Path(tmp_folder) / f'part-{ordinal:08d}.parquet'
            receipt = write_canonical_rows(
                shards_root,
                rel,
                projected_rows,
                guard=lambda: None,
                charge=lambda k, v: None,
            )
            parts_meta.append(dict(
                filename=f'part-{ordinal:08d}.parquet',
                sha256=receipt['sha256'],
                bytes=receipt['bytes'],
                rows=receipt['rows'],
                first_ms=receipt['first_ms'],
                last_ms=receipt['last_ms'],
            ))
            ordinal += 1

        if cur_start is not None:
            intervals.append([cur_start, cur_prev + MINUTE, cur_count])
        require(last_ms is not None and last_ms + MINUTE == existing_first_ms,
                f'BACKFILL_SEAM_GAP:{symbol}:last={last_ms}+60000!=existing={existing_first_ms}')

        if target_dir.exists():
            shutil.rmtree(target_dir)
        tmp_dir.rename(target_dir)
    except BaseException:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)
        raise

    report = dict(
        symbol=symbol,
        instrument=dict(
            inst_id=inst.inst_id,
            inst_type=inst.inst_type,
            base=inst.base,
            quote=inst.quote,
            listed_ms=inst.listed_ms,
        ),
        existing_first_ms=existing_first_ms,
        first_ms=first_ms,
        last_ms=last_ms,
        first_utc=ts_iso(first_ms),
        last_utc=ts_iso(last_ms),
        rows=total_rows,
        shards_dir_rel=f'shards/{folder}',
        parts=parts_meta,
        intervals=intervals,
        gaps=gaps,
        missing_minutes=sum(g['missing_minutes'] for g in gaps),
        pre_listing_skipped=meta[2],
        pages=meta[3],
        verified_overlap=True,
    )
    if report_extra:
        report.update(report_extra)
    report_path = state_dir / 'work' / symbol / 'fetch_report.json'
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    return report


def _paginate_and_materialize(
    symbol: str,
    *,
    inst: Instrument,
    existing_first_ms: int,
    existing_first_bar: dict[str, str] | None,
    floor_ms: int | None,
    state_dir: Path,
    interval_sec: float,
    getter,
    progress_every: int,
    cdn_months: tuple[str, ...],
    zip_downloader,
    report_extra: dict | None = None,
) -> dict:
    """Shared resumable CDN + REST backward fetcher and Parquet shard materializer."""
    work_dir = state_dir / 'work' / symbol
    report_path = work_dir / 'fetch_report.json'
    ckpt_path = work_dir / 'checkpoint.sqlite'
    initial_cursor = existing_first_ms + 5 * MINUTE

    with closing(_open_checkpoint(
        ckpt_path,
        symbol=symbol,
        existing_first_ms=existing_first_ms,
        listed_ms=inst.listed_ms,
        initial_cursor_ms=initial_cursor,
    )) as db:
        row = db.execute('SELECT cursor_ms, pages, completed, verified_overlap FROM meta WHERE id=1').fetchone()
        cursor_ms, pages_total, done_flag, overlap_verified = row
        if done_flag == 1 and report_path.exists():
            rep = json.loads(report_path.read_text(encoding='utf-8'))
            if rep.get('existing_first_ms') == existing_first_ms:
                print(
                    f'[{symbol}] already completed: {rep["rows"]} rows '
                    f'({rep["first_utc"]} .. {rep["last_utc"]}), missing={rep["missing_minutes"]}',
                    flush=True,
                )
                return rep

        cdn_min_ms = None
        if cdn_months and done_flag == 0:
            cdn_min_ms, overlap_verified = ingest_module2_monthly_cdn(
                symbol,
                db=db,
                inst=inst,
                cdn_months=cdn_months,
                existing_first_ms=existing_first_ms,
                existing_first_bar=existing_first_bar,
                getter=getter,
                interval_sec=interval_sec,
                zip_downloader=zip_downloader,
            )
            if cdn_min_ms is not None and cursor_ms > cdn_min_ms:
                cursor_ms = cdn_min_ms + 5 * MINUTE
                with db:
                    db.execute('UPDATE meta SET cursor_ms=? WHERE id=1', (cursor_ms,))

        lower_seam_verified = cdn_min_ms is None or cursor_ms <= cdn_min_ms
        last_req_ts = 0.0
        buffered: list[tuple[int, str, int, str, str]] = []
        pages_since_commit = 0
        pre_skip_batch = 0
        daily_cache: dict = {}

        def flush_batch(new_cursor: int, *, done: bool) -> None:
            nonlocal pages_since_commit, pre_skip_batch, pages_total
            with db:
                if buffered:
                    db.executemany(
                        'INSERT OR IGNORE INTO candles(time, raw_json, observed_ms, source_sha256, source) VALUES(?,?,?,?,?)',
                        buffered,
                    )
                    buffered.clear()
                db.execute(
                    'UPDATE meta SET cursor_ms=?, pages=pages+?, completed=?, '
                    'verified_overlap=MAX(verified_overlap, ?), pre_listing_skipped=pre_listing_skipped+? WHERE id=1',
                    (new_cursor, pages_since_commit, 1 if done else 0, overlap_verified, pre_skip_batch),
                )
            pages_total += pages_since_commit
            pages_since_commit = 0
            pre_skip_batch = 0

        while done_flag == 0:
            elapsed = time.monotonic() - last_req_ts
            if interval_sec > 0 and elapsed < interval_sec:
                time.sleep(interval_sec - elapsed)
            last_req_ts = time.monotonic()

            data, resp_sha, observed_ms = getter(
                '/api/v5/market/history-candles',
                {'instId': symbol, 'bar': '1m', 'limit': '300', 'after': str(cursor_ms)},
            )
            pages_since_commit += 1
            if not data:
                flush_batch(cursor_ms, done=True)
                break

            oldest_ts = None
            all_pre_listing = True
            hit_floor = False
            prev_overlap = overlap_verified
            confirmed_adj: list[tuple[int, dict]] = []
            unconfirmed: list[tuple[int, list[str]]] = []

            for candle in data:
                stamp = int(candle[0])
                require(stamp % MINUTE == 0, f'UNALIGNED_CANDLE_TIME:{symbol}:{stamp}')
                if oldest_ts is None or stamp < oldest_ts:
                    oldest_ts = stamp
                if floor_ms is not None and stamp <= floor_ms:
                    hit_floor = True
                if floor_ms is not None and stamp < floor_ms:
                    pre_skip_batch += 1
                    continue
                if inst.listed_ms is not None and stamp + MINUTE <= inst.listed_ms:
                    pre_skip_batch += 1
                    continue
                all_pre_listing = False
                if stamp > existing_first_ms:
                    continue
                if stamp == existing_first_ms:
                    if existing_first_bar is not None:
                        verify_overlap_bar(
                            candle,
                            existing_first_bar=existing_first_bar,
                            inst=inst,
                            observed_ms=observed_ms,
                            source_sha256=resp_sha,
                        )
                        overlap_verified = 1
                    continue
                if existing_first_bar is None and stamp == existing_first_ms - MINUTE:
                    overlap_verified = 1
                norm = normalize_candle(candle, inst, interval='1m', observed_ms=observed_ms, source_sha256=resp_sha)
                if norm is None:
                    require(observed_ms - stamp >= 7 * DAY, f'UNCONFIRMED_RECENT_HISTORICAL_BAR:{symbol}:{stamp}')
                    unconfirmed.append((stamp, candle))
                    continue
                if cdn_min_ms is not None and cdn_min_ms <= stamp < cdn_min_ms + 5 * MINUTE:
                    cdn_row = db.execute(
                        'SELECT raw_json, observed_ms, source_sha256 FROM candles WHERE time=?', (stamp,)
                    ).fetchone()
                    require(cdn_row is not None, f'CDN_LOWER_SEAM_MISSING:{symbol}:{stamp}')
                    cdn_norm = normalize_candle(
                        json.loads(cdn_row[0]), inst, interval='1m', observed_ms=cdn_row[1], source_sha256=cdn_row[2]
                    )
                    _verify_norm_match(norm, cdn_norm, context=f'CDN_LOWER_SEAM_MISMATCH:{symbol}:{stamp}')
                    lower_seam_verified = True
                confirmed_adj.append((stamp, norm))
                buffered.append((stamp, json.dumps(candle, separators=(',', ':')), observed_ms, resp_sha, 'okx_history_candles'))

            for st, _ in unconfirmed:
                print(f'[{symbol}] resolving confirm=0 historical bar via module=2 daily archive: {ts_iso(st)}', flush=True)
                buffered.append(
                    _fetch_daily_archive_bar(
                        symbol=symbol,
                        stamp=st,
                        inst=inst,
                        observed_ms=observed_ms,
                        adj_confirmed=confirmed_adj,
                        daily_cache=daily_cache,
                        zip_downloader=zip_downloader,
                    )
                )
                if existing_first_bar is None and st == existing_first_ms - MINUTE:
                    overlap_verified = 1

            require(lower_seam_verified, f'CDN_LOWER_SEAM_UNVERIFIED:{symbol}:{cdn_min_ms}')
            require(oldest_ts is not None and oldest_ts < cursor_ms,
                    f'PAGINATION_NO_PROGRESS:{symbol}:oldest={oldest_ts}:cursor={cursor_ms}')
            cursor_ms = oldest_ts

            if (pages_total + pages_since_commit) % progress_every == 0:
                cnt = db.execute('SELECT count(*) FROM candles').fetchone()[0] + len(buffered)
                print(f'[{symbol}] pages={pages_total + pages_since_commit} rows={cnt} oldest={ts_iso(cursor_ms)}', flush=True)

            batch_done = all_pre_listing or hit_floor
            if batch_done or pages_since_commit >= 20 or overlap_verified != prev_overlap or bool(unconfirmed):
                flush_batch(cursor_ms, done=batch_done)
                if batch_done:
                    break

        return materialize_shards(
            db=db,
            inst=inst,
            existing_first_ms=existing_first_ms,
            state_dir=state_dir,
            symbol=symbol,
            report_extra=report_extra,
        )


def fetch_symbol(
    symbol: str,
    *,
    storage: Path = PHYSICAL_STORAGE,
    state_dir: Path = DEFAULT_STATE_DIR,
    interval_sec: float = 0.28,
    getter=_okx_get_envelope,
    progress_every: int = 200,
    cdn_months: tuple[str, ...] = (),
    zip_downloader=_download_bytes,
) -> dict:
    """Resumably fetch all closed 1m candles prior to existing_first_ms and write Parquet shards."""
    info = load_existing_series_info(storage, symbol)
    inst = fetch_instrument_spec(symbol, getter=getter)
    return _paginate_and_materialize(
        symbol,
        inst=inst,
        existing_first_ms=info['existing_first_ms'],
        existing_first_bar=info['existing_first_bar'],
        floor_ms=None,
        state_dir=state_dir,
        interval_sec=interval_sec,
        getter=getter,
        progress_every=progress_every,
        cdn_months=cdn_months,
        zip_downloader=zip_downloader,
    )


def fetch_new_series_history(
    symbol: str,
    *,
    target_end_ms: int,
    floor_ms: int | None = None,
    cdn_months: tuple[str, ...] = (),
    state_dir: Path = DEFAULT_STATE_DIR,
    interval_sec: float = 0.65,
    progress_every: int = 200,
    getter=_okx_get_envelope,
    zip_downloader=_download_bytes,
) -> dict:
    """Resumably fetch full closed 1m history for a newly added SPOT or SWAP symbol up to target_end_ms."""
    require(type(target_end_ms) is int and target_end_ms > 0 and target_end_ms % MINUTE == 0,
            f'INVALID_TARGET_END_MS:{target_end_ms}')
    if floor_ms is not None:
        require(type(floor_ms) is int and 0 < floor_ms < target_end_ms and floor_ms % MINUTE == 0,
                f'INVALID_FLOOR_MS:{floor_ms}')
    inst = fetch_instrument_spec(symbol, getter=getter)
    return _paginate_and_materialize(
        symbol,
        inst=inst,
        existing_first_ms=target_end_ms,
        existing_first_bar=None,
        floor_ms=floor_ms,
        state_dir=state_dir,
        interval_sec=interval_sec,
        getter=getter,
        progress_every=progress_every,
        cdn_months=cdn_months,
        zip_downloader=zip_downloader,
        report_extra=dict(
            is_new_series=True,
            market=inst.inst_type,
            floor_ms=floor_ms,
            target_end_ms=target_end_ms,
        ),
    )


SPOT_2020_FLOOR_SYMBOLS = frozenset(('BTC-USDT', 'ETH-USDT', 'DOGE-USDT'))
SPOT_2020_FLOOR_MS = 1577836800000  # 2020-01-01 00:00:00Z


def run_parallel_new_series(
    symbols: tuple[str, ...],
    *,
    workers: int = 6,
    interval_sec: float = 0.65,
    cdn_months_spec: str = '',
    spot_floor_ms: int = SPOT_2020_FLOOR_MS,
    target_end_ms: int | None = None,
    state_dir: Path = DEFAULT_STATE_DIR,
) -> list[dict]:
    """Run up to `workers` isolated `fetch-new-one` subprocesses concurrently with pinned target_end_ms."""
    require(len(symbols) > 0 and workers >= 1, 'PARALLEL_FETCH_ARGS')
    target_file = state_dir / 'work' / 'new_series_target.json'
    target_file.parent.mkdir(parents=True, exist_ok=True)
    if target_end_ms is None:
        if target_file.exists():
            saved = json.loads(target_file.read_text(encoding='utf-8'))
            target_end_ms = int(saved['target_end_ms'])
        else:
            target_end_ms = ((int(time.time() * 1000) - 5 * MINUTE) // MINUTE) * MINUTE
            target_file.write_text(json.dumps({'target_end_ms': target_end_ms}, indent=2) + '\n', encoding='utf-8')
    else:
        target_file.write_text(json.dumps({'target_end_ms': target_end_ms}, indent=2) + '\n', encoding='utf-8')

    repo_root = str(Path(__file__).resolve().parents[2])
    env = os.environ.copy()
    env['PYTHONPATH'] = repo_root + (':' + env['PYTHONPATH'] if env.get('PYTHONPATH') else '')
    env['PYTHONUNBUFFERED'] = '1'

    queue = list(symbols)
    active: list[tuple[str, subprocess.Popen, object, Path]] = []
    completed: dict[str, dict] = {}
    failures: list[str] = []
    last_status = 0.0

    def launch_next() -> None:
        sym = queue.pop(0)
        work_sym = state_dir / 'work' / sym
        work_sym.mkdir(parents=True, exist_ok=True)
        log_path = work_sym / 'fetch.log'
        log_f = open(log_path, 'a', encoding='utf-8')
        cmd = [
            sys.executable, '-B', '-m', 'tools.okx_venue_backfill.backfill_1m',
            'fetch-new-one',
            '--symbol', sym,
            '--target-end-ms', str(target_end_ms),
            '--state-dir', str(state_dir),
            '--interval-sec', str(interval_sec),
        ]
        if sym in SPOT_2020_FLOOR_SYMBOLS and spot_floor_ms > 0:
            cmd.extend(['--floor-ms', str(spot_floor_ms)])
        if cdn_months_spec:
            cmd.extend(['--cdn-months', cdn_months_spec])
        print(f'[orchestrator] START {sym} (log={log_path})', flush=True)
        proc = subprocess.Popen(cmd, cwd=repo_root, env=env, stdout=log_f, stderr=subprocess.STDOUT)
        active.append((sym, proc, log_f, log_path))

    while queue or active:
        while queue and len(active) < workers:
            launch_next()
        still = []
        for sym, proc, log_f, log_path in active:
            rc = proc.poll()
            if rc is None:
                still.append((sym, proc, log_f, log_path))
                continue
            log_f.close()
            if rc != 0:
                tail = log_path.read_text(encoding='utf-8', errors='replace').splitlines()[-10:]
                failures.append(f'{sym} (rc={rc}): ' + ' | '.join(tail))
                print(f'[orchestrator] FAIL {sym} rc={rc}', flush=True)
            else:
                rep = json.loads((state_dir / 'work' / sym / 'fetch_report.json').read_text(encoding='utf-8'))
                completed[sym] = {
                    'symbol': sym,
                    'rows': rep['rows'],
                    'first_utc': rep['first_utc'],
                    'last_utc': rep['last_utc'],
                    'missing_minutes': rep['missing_minutes'],
                    'gaps_count': len(rep['gaps']),
                }
                print(
                    f'[orchestrator] DONE {sym}: rows={rep["rows"]} ({rep["first_utc"]} .. {rep["last_utc"]}) missing={rep["missing_minutes"]}',
                    flush=True,
                )
        active = still
        if active:
            now_t = time.monotonic()
            if now_t - last_status >= 30.0:
                last_status = now_t
                parts = []
                for sym, _, _, lp in active:
                    lines = lp.read_text(encoding='utf-8', errors='replace').splitlines()
                    last_l = lines[-1] if lines else 'starting...'
                    parts.append(f'{sym}: {last_l}')
                print('[orchestrator] ACTIVE -> ' + ' ; '.join(parts), flush=True)
            time.sleep(2.0)

    require(not failures, 'PARALLEL_FETCH_FAILURES:\n' + '\n'.join(failures))
    return [completed[s] for s in symbols]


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
    expected_okx_ref: str,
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
        actual_sha = entries[OHLCV_ID]['release_index_reference']['sha256']
        require(actual_sha == expected_okx_ref, f'BACKFILL_CAS_CONFLICT:{actual_sha}!={expected_okx_ref}')

        ds_scratch = scratch_root / OHLCV_ID
        proof = stage_catalog(
            storage,
            ds_scratch,
            manifest_sha256=latest_sha,
            dataset_id=OHLCV_ID,
            contract=VENUE_CONTRACT,
            expected_current_sha256=expected_okx_ref,
            next_reference=next_ref,
            guard=lambda: None,
        )
        cat_rel = str(Path(next_ref['path']).parent / f'snapshots-{OHLCV_ID}.jsonl')
        cat_target = storage / cat_rel
        require(not cat_target.exists(), f'BACKFILL_CATALOG_EXISTS:{cat_rel}')
        os.link(ds_scratch / proof['path'], cat_target)
        try:
            if grant_acl:
                n03_acl.grant_read(cat_target, guard=lambda: None)
            sync_dir(cat_target.parent)
            cat_ref = dict(path=cat_rel, **{k: proof[k] for k in ('sha256', 'bytes', 'entries', 'format')})
            projected = project_advance(
                latest_doc,
                dataset_id=OHLCV_ID,
                contract=VENUE_CONTRACT,
                expected_current_sha256=expected_okx_ref,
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


def _link_symbol_shards(state_dir: Path, stage_snap: Path, prefix: str, sym: str, rep: dict, sid: int) -> list[tuple]:
    """Verify and hard-link all materialized Parquet shards for `sym` into `stage_snap`, returning `parts` rows."""
    folder = _safe_sym_folder(sym)
    dst_shard_dir = stage_snap / folder
    dst_shard_dir.mkdir(mode=0o700, parents=True)
    src_shard_dir = state_dir / rep['shards_dir_rel']
    part_rows = []
    for p in rep['parts']:
        src_p = src_shard_dir / p['filename']
        dst_p = dst_shard_dir / p['filename']
        require(src_p.stat().st_size == p['bytes'] and sha(src_p) == p['sha256'],
                f'BACKFILL_SHARD_MODIFIED:{sym}:{p["filename"]}')
        os.link(src_p, dst_p)
        rel_part_path = f'{prefix}/{folder}/{p["filename"]}'
        part_rows.append((sid, rel_part_path, p['sha256'], p['bytes'], p['rows'], p['first_ms'], p['last_ms']))
    return part_rows


def publish_backfill(
    symbols: tuple[str, ...],
    *,
    storage: Path = PHYSICAL_STORAGE,
    state_dir: Path = DEFAULT_STATE_DIR,
    run_lock_path: Path | None = RUN_LOCK_PATH,
    manifest_lock_path: Path | None = MANIFEST_LOCK,
    grant_acl: bool = True,
    snapshot_id: str | None = None,
) -> dict:
    """Atomically merge backfilled historical shards (prepend or new series) into okx_ohlcv_1m_v1."""
    reports = {}
    for sym in symbols:
        rpath = state_dir / 'work' / sym / 'fetch_report.json'
        require(rpath.exists(), f'BACKFILL_MISSING_FETCH_REPORT:{rpath}')
        rep = json.loads(rpath.read_text(encoding='utf-8'))
        require(rep.get('symbol') == sym and rep.get('verified_overlap') is True and rep.get('rows', 0) > 0,
                f'BACKFILL_INVALID_FETCH_REPORT:{sym}')
        reports[sym] = rep

    now_utc = datetime.now(timezone.utc)
    if snapshot_id is None:
        snapshot_id = f'backfill-{now_utc.strftime("%Y%m%dT%H%M%SZ")}-{os.getpid()}'
    prefix = f'crypto/okx/ohlcv/dataset={OHLCV_ID}/snapshot={snapshot_id}'

    run_ctx = exclusive_lock(run_lock_path, blocking=True) if run_lock_path is not None else _noop_lock()
    with run_ctx:
        manifest = validate_accepted_release_manifest(read_release_manifest(storage))
        entries = {d['dataset_id']: d for d in manifest['datasets']}
        entry = entries[OHLCV_ID]
        prev_rel_ref = entry['release_index_reference']
        prev_rel_doc = json.loads((storage / prev_rel_ref['path']).read_bytes())
        require(hashlib.sha256((storage / prev_rel_ref['path']).read_bytes()).hexdigest() == prev_rel_ref['sha256'],
                'BACKFILL_REL_SHA_CHANGED')
        prev_idx_ref = prev_rel_doc['index']
        prev_idx_path = storage / prev_idx_ref['path']
        require(sha(prev_idx_path) == prev_idx_ref['sha256'], 'BACKFILL_IDX_SHA_CHANGED')

        stage_parent = state_dir / 'publish' / snapshot_id
        require(not stage_parent.exists(), f'BACKFILL_STAGE_EXISTS:{stage_parent}')
        stage_snap = stage_parent / prefix
        stage_snap.mkdir(mode=0o700, parents=True)

        new_idx_path = stage_snap / 'index.sqlite'
        fd = os.open(new_idx_path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        os.close(fd)

        try:
            with closing(sqlite3.connect(prev_idx_path.as_uri() + '?mode=ro&immutable=1', uri=True)) as src_db:
                f4_index._schema(src_db)
                with closing(sqlite3.connect(new_idx_path)) as dst_db:
                    src_db.backup(dst_db, pages=256)
                    dst_db.execute('PRAGMA journal_mode=DELETE')
                    dst_db.execute('PRAGMA synchronous=FULL')
                    dst_db.execute('PRAGMA cache_size=-4096')
                    dst_db.execute('PRAGMA temp_store=FILE')

                    summary_per_symbol = {}
                    for sym in symbols:
                        rep = reports[sym]
                        if rep.get('is_new_series') is True:
                            inst_meta = rep['instrument']
                            market = inst_meta['inst_type']
                            base = inst_meta['base']
                            quote = inst_meta['quote']
                            require(market in {'SPOT', 'SWAP'} and inst_meta['inst_id'] == sym,
                                    f'BACKFILL_NEW_BAD_META:{sym}')
                            require(rep['missing_minutes'] == 0 and len(rep['intervals']) == 1,
                                    f'BACKFILL_NEW_SERIES_HAS_GAPS:{sym}')
                            existing = dst_db.execute(
                                "SELECT id FROM series WHERE market=? AND instrument=? AND kind='bars' AND interval='1m'",
                                (market, sym),
                            ).fetchone()
                            require(existing is None, f'BACKFILL_NEW_SERIES_ALREADY_EXISTS:{sym}')
                            sid = dst_db.execute('SELECT COALESCE(MAX(id), 0) FROM series').fetchone()[0] + 1
                            part_rows = _link_symbol_shards(state_dir, stage_snap, prefix, sym, rep, sid)
                            iv_start, iv_end, iv_cnt = rep['intervals'][0]
                            require(iv_start == rep['first_ms'] and iv_end == rep['last_ms'] + MINUTE and iv_cnt == rep['rows'],
                                    f'BACKFILL_NEW_INTERVAL_INVARIANT:{sym}')
                            with dst_db:
                                dst_db.execute(
                                    'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                                    (sid, market, sym, 'bars', '1m', rep['rows'], rep['first_ms'], rep['last_ms'],
                                     base, quote, None, 0, 'BACKFILLED_FROM_EXCHANGE_HISTORY_NO_FILL'),
                                )
                                dst_db.executemany('INSERT INTO parts VALUES(?,?,?,?,?,?,?)', part_rows)
                                dst_db.execute(
                                    'INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                                    (sid, iv_start, iv_end, iv_cnt, iv_cnt, 0),
                                )
                            summary_per_symbol[sym] = dict(
                                is_new_series=True,
                                market=market,
                                backfilled_first_ms=rep['first_ms'],
                                backfilled_last_ms=rep['last_ms'],
                                added_rows=rep['rows'],
                                total_rows=rep['rows'],
                                added_parts=len(part_rows),
                                gaps_count=0,
                                missing_minutes=0,
                            )
                            continue

                        srow = dst_db.execute(
                            'SELECT id,rows,first_ms,last_ms FROM series '
                            "WHERE market='SWAP' AND instrument=? AND kind='bars' AND interval='1m'",
                            (sym,),
                        ).fetchone()
                        require(srow is not None, f'BACKFILL_SERIES_MISSING_IN_LATEST:{sym}')
                        sid, old_rows, cur_first_ms, cur_last_ms = srow
                        require(rep['last_ms'] + MINUTE == cur_first_ms,
                                f'BACKFILL_STALE_SEAM:{sym}:rep_last={rep["last_ms"]}+60000!=cur_first={cur_first_ms}')

                        part_rows = _link_symbol_shards(state_dir, stage_snap, prefix, sym, rep, sid)

                        cov_rows = dst_db.execute(
                            'SELECT rowid,start_ms,end_ms,expected,observed,missing FROM coverage '
                            'WHERE series_id=? ORDER BY start_ms ASC',
                            (sid,),
                        ).fetchall()
                        require(len(cov_rows) > 0, f'BACKFILL_NO_COVERAGE_ROW:{sym}')
                        first_cov = cov_rows[0]
                        intervals = rep['intervals']
                        last_intv_start, last_intv_end, last_intv_count = intervals[-1]
                        require(last_intv_end == first_cov[1] and first_cov[5] == 0
                                and first_cov[3] == first_cov[4] == (first_cov[2] - first_cov[1]) // MINUTE,
                                f'BACKFILL_COVERAGE_SEAM_MISMATCH:{sym}:{last_intv_end}!={first_cov[1]}')

                        with dst_db:
                            dst_db.executemany('INSERT INTO parts VALUES(?,?,?,?,?,?,?)', part_rows)
                            # Merge final contiguous interval with existing first coverage interval
                            new_cov_expected = first_cov[3] + last_intv_count
                            new_cov_observed = first_cov[4] + last_intv_count
                            dst_db.execute(
                                'UPDATE coverage SET start_ms=?, expected=?, observed=? WHERE rowid=?',
                                (last_intv_start, new_cov_expected, new_cov_observed, first_cov[0]),
                            )
                            # Insert any earlier pre-gap contiguous intervals (if any exchange gaps existed)
                            for a, b, cnt in intervals[:-1]:
                                require(cnt == (b - a) // MINUTE, 'BACKFILL_CONTIGUOUS_INTERVAL_BUG')
                                dst_db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,0)', (sid, a, b, cnt, cnt))
                            dst_db.execute(
                                'UPDATE series SET rows=?, first_ms=?, source_complete=0, source_disposition=? WHERE id=?',
                                (old_rows + rep['rows'], rep['first_ms'], 'BACKFILLED_FROM_EXCHANGE_LISTING_PLUS_EXACT_TAIL', sid),
                            )

                        summary_per_symbol[sym] = dict(
                            previous_first_ms=cur_first_ms,
                            backfilled_first_ms=rep['first_ms'],
                            backfilled_last_ms=rep['last_ms'],
                            added_rows=rep['rows'],
                            total_rows=old_rows + rep['rows'],
                            added_parts=len(part_rows),
                            gaps_count=len(rep['gaps']),
                            missing_minutes=rep['missing_minutes'],
                            pre_listing_skipped=rep['pre_listing_skipped'],
                        )

                    f4_index._schema(dst_db)
                    require(dst_db.execute('PRAGMA integrity_check').fetchall() == [('ok',)],
                            'BACKFILL_INDEX_INTEGRITY_FAILED')
                    total_all_rows = dst_db.execute('SELECT COALESCE(SUM(rows), 0) FROM series').fetchone()[0]

            idx_bytes = new_idx_path.stat().st_size
            idx_sha = sha(new_idx_path)

            source_proof = dict(
                status='BACKFILL_EXCHANGE_LISTING_HISTORY_AND_OVERLAP_VERIFIED',
                dataset_id=OHLCV_ID,
                predecessor_release_sha256=prev_rel_ref['sha256'],
                predecessor_index_sha256=prev_idx_ref['sha256'],
                symbols=summary_per_symbol,
                total_dataset_rows=total_all_rows,
                consumer_released=False,
            )
            proof_raw = encoded(source_proof)
            f4_release.public_json(proof_raw)
            (stage_snap / 'backfill-source.json').write_bytes(proof_raw)
            proof_sha = hashlib.sha256(proof_raw).hexdigest()

            new_release_doc = deepcopy(prev_rel_doc)
            new_release_doc.update(
                predecessor_sha256=prev_rel_ref['sha256'],
                index=dict(path=f'{prefix}/index.sqlite', sha256=idx_sha, bytes=idx_bytes),
                incremental_source_reference=dict(path=f'{prefix}/backfill-source.json', sha256=proof_sha),
                backfill_source_reference=dict(path=f'{prefix}/backfill-source.json', sha256=proof_sha),
                consumer_released=True,
                source_proof_verified=True,
            )
            new_release_doc.pop('private_candidate_not_released', None)
            prior_bf = set(new_release_doc.get('quality', {}).get('backfilled_series', []))
            added_new = sorted(
                set(new_release_doc.get('quality', {}).get('added_series', []))
                | {s for s in symbols if reports[s].get('is_new_series')}
            )
            q_doc = dict(
                new_release_doc['quality'],
                rows=total_all_rows,
                backfilled_series=sorted(prior_bf | set(symbols)),
                backfill_source_endpoint='/api/v5/market/history-candles',
            )
            if added_new:
                q_doc['added_series'] = added_new
            new_release_doc['quality'] = q_doc
            rel_raw = (json.dumps(new_release_doc, indent=2, sort_keys=True) + '\n').encode('utf-8')
            f4_release.public_json(rel_raw)
            (stage_snap / 'release.json').write_bytes(rel_raw)
            new_rel_sha = hashlib.sha256(rel_raw).hexdigest()

            if grant_acl:
                _grant_tree_acl(stage_snap)

            target_snap = storage / prefix
            require(not target_snap.exists(), f'BACKFILL_TARGET_EXISTS:{target_snap}')
            target_snap.parent.mkdir(parents=True, exist_ok=True)
            if grant_acl:
                n03_acl.grant_read(target_snap.parent, guard=lambda: None)
            rename_new_directory(stage_snap, target_snap)
            sync_dir(target_snap.parent)

            scratch_root = state_dir / 'publish-scratch' / f'{snapshot_id}'
            scratch_root.mkdir(mode=0o700, parents=True, exist_ok=True)
            stamp = now_utc.replace(microsecond=0).isoformat()
            cas = _merge_manifest_cas(
                storage,
                expected_okx_ref=prev_rel_ref['sha256'],
                next_ref=dict(path=f'{prefix}/release.json', sha256=new_rel_sha),
                scratch_root=scratch_root,
                stamp=stamp,
                manifest_lock_path=manifest_lock_path,
                grant_acl=grant_acl,
            )
            receipt = dict(
                status='BACKFILL_PUBLISHED_PASS',
                snapshot_id=snapshot_id,
                prefix=prefix,
                symbols=summary_per_symbol,
                cas=cas,
            )
            (stage_parent / 'publication-receipt.json').write_text(
                json.dumps(receipt, indent=2, sort_keys=True) + '\n', encoding='utf-8'
            )
            return receipt
        except BaseException:
            if stage_parent.exists() and not (stage_parent / 'publication-receipt.json').exists():
                pass  # retain partial staging for inspection
            raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='OKX 1m SPOT/SWAP OHLCV historical backfill tool')
    sub = parser.add_subparsers(dest='cmd', required=True)

    p_fetch = sub.add_parser('fetch', help='Fetch historical 1m candles prior to existing series and materialize Parquet shards')
    p_fetch.add_argument('--symbols', default=','.join(DEFAULT_SYMBOLS))
    p_fetch.add_argument('--storage', type=Path, default=PHYSICAL_STORAGE)
    p_fetch.add_argument('--state-dir', type=Path, default=DEFAULT_STATE_DIR)
    p_fetch.add_argument('--interval-sec', type=float, default=0.28)
    p_fetch.add_argument('--cdn-months', default='', help='Optional comma/range YYYYMM spec for module=2 bulk CDN hybrid')

    p_new_one = sub.add_parser('fetch-new-one', help='Fetch full 1m history for one new SPOT or SWAP symbol')
    p_new_one.add_argument('--symbol', required=True)
    p_new_one.add_argument('--target-end-ms', type=int, required=True)
    p_new_one.add_argument('--floor-ms', type=int, default=None)
    p_new_one.add_argument('--state-dir', type=Path, default=DEFAULT_STATE_DIR)
    p_new_one.add_argument('--interval-sec', type=float, default=0.65)
    p_new_one.add_argument('--cdn-months', default='')

    p_new = sub.add_parser('fetch-new', help='Fetch full 1m history for multiple new SPOT/SWAP symbols in parallel')
    p_new.add_argument('--symbols', required=True)
    p_new.add_argument('--workers', type=int, default=6)
    p_new.add_argument('--interval-sec', type=float, default=0.65)
    p_new.add_argument('--cdn-months', default='')
    p_new.add_argument('--spot-floor-ms', type=int, default=SPOT_2020_FLOOR_MS)
    p_new.add_argument('--target-end-ms', type=int, default=None)
    p_new.add_argument('--state-dir', type=Path, default=DEFAULT_STATE_DIR)

    p_pub = sub.add_parser('publish', help='Atomically merge verified shards into okx_ohlcv_1m_v1 and advance manifest')
    p_pub.add_argument('--symbols', default=','.join(DEFAULT_SYMBOLS))
    p_pub.add_argument('--storage', type=Path, default=PHYSICAL_STORAGE)
    p_pub.add_argument('--state-dir', type=Path, default=DEFAULT_STATE_DIR)
    p_pub.add_argument('--no-acl', action='store_true')

    args = parser.parse_args(argv)
    if args.cmd == 'fetch':
        syms = tuple(s.strip() for s in args.symbols.split(',') if s.strip())
        cdn_months = _parse_cdn_range(args.cdn_months)
        out = [fetch_symbol(s, storage=args.storage, state_dir=args.state_dir, interval_sec=args.interval_sec, cdn_months=cdn_months) for s in syms]
        print(json.dumps(out, indent=2, sort_keys=True))
    elif args.cmd == 'fetch-new-one':
        cdn_months = _parse_cdn_range(args.cdn_months)
        out = fetch_new_series_history(
            args.symbol,
            target_end_ms=args.target_end_ms,
            floor_ms=args.floor_ms,
            cdn_months=cdn_months,
            state_dir=args.state_dir,
            interval_sec=args.interval_sec,
        )
        print(json.dumps({k: v for k, v in out.items() if k != 'parts'}, indent=2, sort_keys=True))
    elif args.cmd == 'fetch-new':
        syms = tuple(s.strip() for s in args.symbols.split(',') if s.strip())
        out = run_parallel_new_series(
            syms,
            workers=args.workers,
            interval_sec=args.interval_sec,
            cdn_months_spec=args.cdn_months,
            spot_floor_ms=args.spot_floor_ms,
            target_end_ms=args.target_end_ms,
            state_dir=args.state_dir,
        )
        print(json.dumps(out, indent=2, sort_keys=True))
    elif args.cmd == 'publish':
        syms = tuple(s.strip() for s in args.symbols.split(',') if s.strip())
        out = publish_backfill(syms, storage=args.storage, state_dir=args.state_dir, grant_acl=not args.no_acl)
        print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
