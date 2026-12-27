"""Clean compatibility helpers for OKX venue datasets (minute, 5m metrics, daily matrix).

Allows live F4 venue cycles and catch-up jobs to rotate, verify overlaps, and append new
closed windows for:
- okx_ohlcv_1m_v1 extra series (SPOT Core-5 + SWAP Priority-3)
- okx_futures_metrics_5m_v1 (Core-5 + SWAP Priority-3 = 9 topcoins, non-freezing overlap logs)
- okx_daily_universe_v1 (multi-day catch-up in 1 GET per symbol)
without modifying loaders/okx_venue.py, collectors/okx/, or tools/okx_overnight/.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time
import urllib.parse

from collectors.okx.client import SourceError, decode_envelope, public_get
from collectors.okx.venue_bars import (
    DAY,
    MINUTE,
    METRIC_ROUTES,
    RATIO_FIELDS,
    Instrument,
    normalize_candle,
    normalize_open_interest,
    normalize_ratio,
    require,
)
from collectors.okx.venue_canonical_writer import MAX_ARROW, MAX_ENCODED, MAX_FILE, MAX_ROWS, canonical_encoded, write_canonical_rows
from collectors.okx.venue_journal import encoded
from loaders.okx_venue import DAILY_ID, METRICS_ID, OHLCV_ID
from tools.okx_overnight import f4rm_rotation
from tools.okx_overnight.f4_production18_wire_wall import WireWall
from tools.okx_overnight.f_finish_f4_index import MIB, TailIndex, hash_file
from tools.okx_overnight.f_finish_f4_public import CycleReaders
from tools.okx_overnight.night_n2_release_data import bar_projection, metrics_projection, validate_row

SPOT_CORE5 = ('BTC-USDT', 'ETH-USDT', 'SOL-USDT', 'BNB-USDT', 'DOGE-USDT')
SWAP_P3 = ('XRP-USDT-SWAP', 'ADA-USDT-SWAP', 'AVAX-USDT-SWAP', 'LINK-USDT-SWAP')
ALLOWED_ADDED_OHLCV_1M = frozenset(SPOT_CORE5) | frozenset(SWAP_P3)
EXTRA_MINUTE_OUTSIDE_ORIG = ALLOWED_ADDED_OHLCV_1M
ORIG_CORE5_SWAP = frozenset(f'{b}-USDT-SWAP' for b in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))

METRICS_TOP9 = (
    'BTC-USDT-SWAP',
    'ETH-USDT-SWAP',
    'SOL-USDT-SWAP',
    'BNB-USDT-SWAP',
    'DOGE-USDT-SWAP',
    'XRP-USDT-SWAP',
    'ADA-USDT-SWAP',
    'AVAX-USDT-SWAP',
    'LINK-USDT-SWAP',
)
METRICS_TOP9_SET = frozenset(METRICS_TOP9)
METRICS_STEP_MS = 5 * MINUTE
METRIC_KINDS = ('open_interest', 'account_long_short', 'top_account_long_short', 'top_position_long_short')
METRICS_COMPARE_FIELDS = (
    'sum_open_interest',
    'sum_open_interest_value',
    'open_interest_contracts',
    'count_toptrader_long_short_ratio',
    'sum_toptrader_long_short_ratio',
    'count_long_short_ratio',
)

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


def compat_venue_tasks(records: list[dict], *, now_ms: int) -> tuple[list[dict], dict]:
    """Build bounded venue rotation tasks accepting Core-5..Top9 metrics and SPOT_CORE5+SWAP_P3 1m."""
    require(isinstance(records, list) and len(records) <= f4rm_rotation.MAX_TASKS, 'F4_VENUE_COMPAT_TASK_CAP')
    metrics_syms = [r['instrument'] for r in records if r['dataset_id'] == METRICS_ID]
    daily_cnt = sum(1 for r in records if r['dataset_id'] == DAILY_ID)
    require(len(metrics_syms) == len(set(metrics_syms)), 'F4_VENUE_COMPAT_DUP_METRICS')
    require(5 <= len(metrics_syms) <= 9 and daily_cnt == 531, f'F4_VENUE_COMPAT_COUNTS:{len(metrics_syms)}:{daily_cnt}')
    metrics_set = set(metrics_syms)
    require(ORIG_CORE5_SWAP <= metrics_set, 'F4_VENUE_COMPAT_MISSING_ORIG_METRICS_CORE5')
    unexpected_metrics = metrics_set - METRICS_TOP9_SET
    require(not unexpected_metrics, f'F4_VENUE_COMPAT_UNEXPECTED_METRICS:{sorted(unexpected_metrics)}')

    ohlcv_syms = [r['instrument'] for r in records if r['dataset_id'] == OHLCV_ID]
    require(len(ohlcv_syms) == len(set(ohlcv_syms)), 'F4_VENUE_COMPAT_DUP_OHLCV')
    ohlcv_set = set(ohlcv_syms)
    require(ORIG_CORE5_SWAP <= ohlcv_set, 'F4_VENUE_COMPAT_MISSING_ORIG_CORE5')
    unexpected = ohlcv_set - ORIG_CORE5_SWAP - ALLOWED_ADDED_OHLCV_1M
    require(not unexpected, f'F4_VENUE_COMPAT_UNEXPECTED_OHLCV:{sorted(unexpected)}')

    tasks = []
    lookup = {}
    for r in records:
        lane = 'metrics' if r['kind'] == 'open_interest' else r['kind']
        step = DAY if lane == 'daily' else 5 * MINUTE if lane == 'metrics' else MINUTE
        end = r['last_ms'] + step
        closed = max(0, now_ms - 2 * MINUTE) // step * step
        if r['expiry_ms'] is not None:
            closed = min(closed, r['expiry_ms'] // step * step)
        t = f4rm_rotation.task(lane, f"{r['dataset_id']}/{r['instrument']}", can_extend=end < closed)
        tasks.append(t)
        lookup[t['key']] = [r['dataset_id'], r['instrument']]
    return tasks, lookup


def extend_extra_minute(
    idx: TailIndex,
    *,
    storage: Path,
    manifest_sha: str,
    readers: CycleReaders,
    instrument_id: str,
    now_ms: int,
    pace,
    shared,
    cycle_id: str,
    guard,
    charge=None,
    getter=None,
) -> dict:
    """Verify published tail overlap, fetch new closed 1m candles, and append one verified shard."""
    require(instrument_id in ALLOWED_ADDED_OHLCV_1M, f'F4_VENUE_COMPAT_UNSUPPORTED:{instrument_id}')
    require(idx.db is not None and not idx.closed and idx.dataset_id == OHLCV_ID, 'F4_VENUE_COMPAT_OPEN_INDEX')
    require(readers.pin == manifest_sha and readers.root == storage, 'F4_VENUE_COMPAT_READER_CONTEXT')
    if charge is None:
        charge = idx.charge
    idx._unchanged()

    rows = idx.db.execute(
        'SELECT id,market,rows,first_ms,last_ms,base,quote,expiry_ms,source_complete,source_disposition '
        "FROM series WHERE instrument=? AND kind='bars' AND interval='1m'",
        (instrument_id,),
    ).fetchall()
    require(len(rows) == 1, f'F4_VENUE_COMPAT_SERIES_MISSING:{instrument_id}')
    sid, market, old_rows, first_ms, last_ms, base, quote, expiry_ms, _, _ = rows[0]
    inst = Instrument(instrument_id, market, base, quote, expiry_ms, listed_ms=None).validate()

    closed_ms = max(0, now_ms - 2 * MINUTE) // MINUTE * MINUTE
    if last_ms + MINUTE >= closed_ms:
        return dict(
            dataset_id=OHLCV_ID,
            instrument=instrument_id,
            market=market,
            new_rows=0,
            status='IDLE_NO_NEW_CLOSED_WINDOW',
        )

    overlap_start = max(first_ms, last_ms - 4 * MINUTE)
    target_end = min(closed_ms, last_ms + 295 * MINUTE)
    expected_overlap = list(range(overlap_start, last_ms + MINUTE, MINUTE))
    expected_new = list(range(last_ms + MINUTE, target_end, MINUTE))
    expected_all = expected_overlap + expected_new
    require(expected_overlap and expected_new, f'F4_VENUE_COMPAT_WINDOW_EMPTY:{instrument_id}')

    reader = readers.reader('minute', inst)
    overlap_res = reader.page(instrument_id, start_ms=overlap_start, end_ms=last_ms + MINUTE, max_rows=16)
    old_by_ts = {row['time']: row for row in overlap_res['table'].to_pylist()}
    require(sorted(old_by_ts) == expected_overlap, f'F4_VENUE_COMPAT_OVERLAP_READ_MISMATCH:{instrument_id}')

    pace()
    url = 'https://openapi.okx.com/api/v5/market/history-candles?' + urllib.parse.urlencode(
        sorted(
            {
                'instId': instrument_id,
                'bar': '1m',
                'limit': '300',
                'after': str(target_end),
                'before': str(overlap_start - 1),
            }.items()
        )
    )
    if getter is not None:
        raw, headers = getter(url, 15, 4 * MIB)
    else:
        raw, headers = WireWall(shared.db, cycle_id).run(lambda _: public_get(url, 15, 4 * MIB))
    require(headers.get('http_status') == 200, f'F4_VENUE_COMPAT_HTTP:{instrument_id}:{headers.get("http_status")}')

    observed_ms = max(now_ms, int(time.time() * 1000))
    if shared is not None:
        shared.clock(observed_ms)
    data = decode_envelope(raw)
    resp_sha = hashlib.sha256(raw).hexdigest()

    parsed_by_ts = {}
    for candle in data:
        stamp = int(candle[0])
        if not (overlap_start <= stamp < target_end):
            continue
        norm = normalize_candle(candle, inst, interval='1m', observed_ms=observed_ms, source_sha256=resp_sha)
        if norm is not None:
            parsed_by_ts[stamp] = norm

    require(
        sorted(parsed_by_ts) == expected_all,
        f'F4_VENUE_COMPAT_MISSING_OR_UNCONFIRMED:{instrument_id}:got={len(parsed_by_ts)}:exp={len(expected_all)}',
    )

    for ts in expected_overlap:
        old_row = old_by_ts[ts]
        new_norm = parsed_by_ts[ts]
        for field in COMPARE_FIELDS:
            require(
                new_norm[field] == old_row[field],
                f'F4_VENUE_COMPAT_OVERLAP_DIFF:{instrument_id}:{ts}:{field}:{new_norm[field]}!={old_row[field]}',
            )

    projected_new = [bar_projection(parsed_by_ts[ts]) for ts in expected_new]
    shard_folder = f'extra-minute-{instrument_id}'
    (idx.folder / shard_folder).mkdir(mode=0o700, exist_ok=True)
    rel_under_folder = Path(shard_folder) / 'part-00000000.parquet'
    receipt = write_canonical_rows(idx.folder, rel_under_folder, projected_new, guard=guard, charge=charge)
    require(
        receipt['rows'] == len(projected_new)
        and receipt['first_ms'] == expected_new[0]
        and receipt['last_ms'] == expected_new[-1],
        f'F4_VENUE_COMPAT_SHARD_MISMATCH:{instrument_id}',
    )

    relative = f'{idx.prefix}/{shard_folder}/part-00000000.parquet'
    part_path = idx.root / relative
    _, part_identity = hash_file(
        part_path,
        expected_size=receipt['bytes'],
        expected_sha=receipt['sha256'],
        maximum=16 * MIB,
        guard=guard,
        charge=charge,
    )

    start_new = expected_new[0]
    prior = idx.db.execute(
        'SELECT rowid,start_ms,end_ms,expected,observed,missing FROM coverage '
        'WHERE series_id=? ORDER BY end_ms DESC LIMIT 1',
        (sid,),
    ).fetchone()
    with idx.db:
        idx.db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (sid, relative, receipt['sha256'], receipt['bytes'], receipt['rows'], receipt['first_ms'], receipt['last_ms']),
        )
        if prior is not None and prior[2] == start_new and prior[5] == 0 and prior[3] == prior[4] == (prior[2] - prior[1]) // MINUTE:
            idx.db.execute(
                'UPDATE coverage SET end_ms=?, expected=expected+?, observed=observed+? WHERE rowid=?',
                (target_end, len(projected_new), len(projected_new), prior[0]),
            )
        else:
            idx.db.execute(
                'INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                (sid, start_new, target_end, len(projected_new), len(projected_new), 0),
            )
        idx.db.execute(
            'UPDATE series SET rows=rows+?, last_ms=?, source_complete=0, source_disposition=? WHERE id=?',
            (len(projected_new), receipt['last_ms'], 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY', sid),
        )
    idx._account()
    idx.part_identities[relative] = part_identity
    idx.touched[(market, instrument_id, 'bars', '1m')] = dict(
        series_id=sid,
        old_rows=old_rows,
        new_rows=len(projected_new),
        old_first_ms=first_ms,
        first_new_ms=start_new,
        last_new_ms=receipt['last_ms'],
        group_sha256=hashlib.sha256(encoded([OHLCV_ID, market, instrument_id, receipt['sha256']])).hexdigest(),
    )
    idx._unchanged()

    return dict(
        dataset_id=OHLCV_ID,
        instrument=instrument_id,
        market=market,
        status='F4_VENUE_COMPAT_MINUTE_EXTENDED',
        old_rows=old_rows,
        new_rows=len(projected_new),
        first_new_ms=start_new,
        last_new_ms=receipt['last_ms'],
        overlap_rows=len(expected_overlap),
        shard=relative,
        sha256=receipt['sha256'],
        bytes=receipt['bytes'],
    )


def _node(info) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _identity(info) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _write_venue_shard(
    root: Path,
    relative: Path,
    rows: list[dict],
    *,
    kind: str,
    amount_scale: int,
    expected_interval: str,
    guard,
    charge,
) -> dict:
    """Write one atomic, readback-verified OKX venue Parquet shard (metrics 5m or daily 1Dutc)."""
    require(callable(guard) and callable(charge), 'F4_VENUE_COMPAT_SHARD_METERS')
    require(kind in {'bars', 'metrics'} and amount_scale in {18, 24}, 'F4_VENUE_COMPAT_SHARD_PROFILE')
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and not root.is_symlink(), 'F4_VENUE_COMPAT_SHARD_ROOT')
    relative = Path(relative)
    require(
        not relative.is_absolute()
        and len(relative.parts) == 2
        and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', relative.parts[0]) is not None
        and re.fullmatch(r'part-[0-9]{8}\.parquet', relative.name) is not None,
        'F4_VENUE_COMPAT_SHARD_RELPATH',
    )
    folder = relative.parts[0]
    require(isinstance(rows, list) and 0 < len(rows) <= MAX_ROWS, 'F4_VENUE_COMPAT_SHARD_ROW_BOUND')
    require(sum(len(canonical_encoded(row)) for row in rows) <= MAX_ENCODED, 'F4_VENUE_COMPAT_SHARD_BYTE_BOUND')
    path = root / relative
    guard()

    import pyarrow as pa
    import pyarrow.parquet as pq
    from loaders.okx_venue import expected_schema

    schema = expected_schema(kind, amount_scale)
    dimensions = ('symbol', 'market', 'interval', 'base_currency', 'quote_currency', 'expiry_ms')
    identity = tuple(rows[0].get(key) for key in dimensions)
    previous = None
    for row in rows:
        require(
            set(row) == set(schema.names)
            and row['interval'] == expected_interval
            and tuple(row[key] for key in dimensions) == identity
            and (previous is None or previous < row['time']),
            'F4_VENUE_COMPAT_SHARD_FIELDS_OR_ORDER',
        )
        validate_row(row, kind)
        if kind == 'metrics':
            require(row['sum_taker_long_short_vol_ratio'] is None, 'F4_VENUE_COMPAT_NO_TAKER_RATIO')
        previous = row['time']

    table = pa.Table.from_pylist(rows, schema=schema)
    require(
        table.get_total_buffer_size() <= MAX_ARROW and table.to_pylist() == rows,
        'F4_VENUE_COMPAT_SHARD_ARROW_MISMATCH',
    )
    guard()
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    root_fd = os.open(root, dir_flags)
    try:
        root_node = os.fstat(root_fd)
        require(stat.S_ISDIR(root_node.st_mode), 'F4_VENUE_COMPAT_ROOT_DIR')
        folder_fd = os.open(folder, dir_flags, dir_fd=root_fd)
        try:
            folder_node = os.fstat(folder_fd)
            require(
                stat.S_ISDIR(folder_node.st_mode) and folder_node.st_dev == root_node.st_dev,
                'F4_VENUE_COMPAT_FOLDER_DEVICE',
            )
            fd = os.open(relative.name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=folder_fd)
            with os.fdopen(fd, 'w+b') as handle:
                require(os.fstat(handle.fileno()).st_dev == root_node.st_dev, 'F4_VENUE_COMPAT_FILE_DEVICE')
                pq.write_table(
                    table,
                    handle,
                    compression='zstd',
                    compression_level=6,
                    row_group_size=MAX_ROWS,
                    write_statistics=True,
                )
                handle.flush()
                os.fsync(handle.fileno())
                before = os.fstat(handle.fileno())
                require(0 < before.st_size <= MAX_FILE, 'F4_VENUE_COMPAT_SHARD_FILE_BOUND')
                charge('output_bytes', before.st_size)
                charge('read_bytes', before.st_size + table.get_total_buffer_size())
                guard()
                handle.seek(0)
                reader = pq.ParquetFile(handle)
                require(
                    reader.metadata.num_rows == len(rows)
                    and reader.num_row_groups == 1
                    and reader.metadata.row_group(0).total_byte_size <= MAX_ARROW
                    and reader.schema_arrow.equals(schema, check_metadata=True),
                    'F4_VENUE_COMPAT_SHARD_FOOTER',
                )
                actual = reader.read(use_threads=False)
                require(
                    actual.get_total_buffer_size() <= MAX_ARROW and actual.equals(table, check_metadata=True),
                    'F4_VENUE_COMPAT_SHARD_READBACK',
                )
                charge('read_bytes', before.st_size)
                guard()
                handle.seek(0)
                digest = hashlib.sha256()
                while True:
                    chunk = handle.read(MIB)
                    if not chunk:
                        break
                    digest.update(chunk)
                    guard()
                require(
                    _identity(before)
                    == _identity(os.fstat(handle.fileno()))
                    == _identity(os.stat(relative.name, dir_fd=folder_fd, follow_symlinks=False))
                    and _node(root_node) == _node(root.stat(follow_symlinks=False))
                    and _node(folder_node) == _node(os.stat(folder, dir_fd=root_fd, follow_symlinks=False))
                    and path.resolve() == path,
                    'F4_VENUE_COMPAT_SHARD_IDENTITY',
                )
                os.fsync(folder_fd)
        finally:
            os.close(folder_fd)
    finally:
        os.close(root_fd)
    guard()
    return dict(
        rows=len(rows),
        first_ms=rows[0]['time'],
        last_ms=rows[-1]['time'],
        relative_path=relative.as_posix(),
        sha256=digest.hexdigest(),
        bytes=before.st_size,
        amount_scale=amount_scale,
    )


def _contiguous_runs(timestamps: list[int], step_ms: int) -> list[tuple[int, int, int]]:
    """Group strictly sorted timestamps into contiguous (start_ms, end_ms_excl, count) runs."""
    if not timestamps:
        return []
    runs: list[tuple[int, int, int]] = []
    start = prev = timestamps[0]
    count = 1
    for ts in timestamps[1:]:
        require(ts > prev and (ts - prev) % step_ms == 0, 'F4_VENUE_COMPAT_RUN_GRID')
        if ts == prev + step_ms:
            prev = ts
            count += 1
        else:
            runs.append((start, prev + step_ms, count))
            start = prev = ts
            count = 1
    runs.append((start, prev + step_ms, count))
    return runs


def _update_coverage_runs(db, sid: int, timestamps: list[int], step_ms: int) -> list[tuple[int, int, int]]:
    """Append contiguous coverage intervals cleanly without bridging missing bars."""
    runs = _contiguous_runs(timestamps, step_ms)
    prior = db.execute(
        'SELECT rowid,start_ms,end_ms,expected,observed,missing FROM coverage '
        'WHERE series_id=? ORDER BY end_ms DESC LIMIT 1',
        (sid,),
    ).fetchone()
    for i, (run_start, run_end, run_count) in enumerate(runs):
        if (
            i == 0
            and prior is not None
            and prior[2] == run_start
            and prior[5] == 0
            and prior[3] == prior[4] == (prior[2] - prior[1]) // step_ms
        ):
            db.execute(
                'UPDATE coverage SET end_ms=?, expected=expected+?, observed=observed+? WHERE rowid=?',
                (run_end, run_count, run_count, prior[0]),
            )
        else:
            require(
                db.execute('SELECT count(*) FROM coverage WHERE series_id=?', (sid,)).fetchone()[0] < 4096,
                'F4_VENUE_COMPAT_COVERAGE_CAP',
            )
            db.execute(
                'INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                (sid, run_start, run_end, run_count, run_count, 0),
            )
    return runs


def fetch_metrics_5m_window(
    inst: Instrument,
    *,
    now_ms: int,
    stop_before_ms: int,
    max_pages: int = 4,
    pace=lambda: None,
    shared=None,
    cycle_id: str | None = None,
    getter=None,
) -> tuple[list[dict], dict]:
    """Fetch and outer-join all 4 OKX Rubik 5m metric endpoints backwards via `end=` pagination."""
    inst.validate()
    closed_ms = max(0, now_ms - 2 * MINUTE) // METRICS_STEP_MS * METRICS_STEP_MS
    native_by_key: dict[tuple[int, str], dict] = {}
    stats: dict[str, dict] = {}

    for kind in METRIC_KINDS:
        route = METRIC_ROUTES[kind]
        pages = 0
        raw_rows = 0
        cursor_end: int | None = None
        oldest_seen: int | None = None
        while pages < max_pages:
            params: dict[str, str] = {'instId': inst.inst_id, 'period': '5m', 'limit': '100'}
            if cursor_end is not None:
                params['end'] = str(cursor_end)
            url = 'https://openapi.okx.com' + route + '?' + urllib.parse.urlencode(sorted(params.items()))
            pace()
            if getter is not None:
                raw, headers = getter(url, 15, 4 * MIB)
            elif shared is not None and cycle_id is not None:
                raw, headers = WireWall(shared.db, cycle_id).run(lambda _: public_get(url, 15, 4 * MIB))
            else:
                raw, headers = public_get(url, 15, 4 * MIB)
            require(
                headers.get('http_status') == 200,
                f'F4_VENUE_COMPAT_METRICS_HTTP:{inst.inst_id}:{kind}:{headers.get("http_status")}',
            )
            observed_ms = max(now_ms, int(time.time() * 1000))
            if shared is not None:
                shared.clock(observed_ms)
            data = decode_envelope(raw)
            resp_sha = hashlib.sha256(raw).hexdigest()
            pages += 1
            if not data:
                break
            page_stamps: list[int] = []
            for item in data:
                stamp = int(item[0])
                page_stamps.append(stamp)
                if stamp >= closed_ms:
                    continue
                if kind == 'open_interest':
                    norm = normalize_open_interest(
                        item, inst, period='5m', observed_ms=observed_ms, source_sha256=resp_sha
                    )
                else:
                    norm = normalize_ratio(
                        item, inst, kind=kind, period='5m', observed_ms=observed_ms, source_sha256=resp_sha
                    )
                norm['series_kind'] = kind
                # Keep first-seen (most recent page) observation on page overlap.
                native_by_key.setdefault((stamp, kind), norm)
                raw_rows += 1
            page_oldest = min(page_stamps)
            if oldest_seen is not None and page_oldest >= oldest_seen:
                break
            oldest_seen = page_oldest
            if page_oldest <= stop_before_ms:
                break
            cursor_end = page_oldest
        stats[kind] = {'pages': pages, 'raw_rows': raw_rows, 'oldest_ms': oldest_seen}

    if not native_by_key:
        return [], {'closed_ms': closed_ms, 'endpoints': stats, 'joined_rows': 0}

    native_rows = [native_by_key[k] for k in sorted(native_by_key)]
    projected, _ = metrics_projection(native_rows)
    projected.sort(key=lambda r: r['time'])
    for row in projected:
        validate_row(row, 'metrics')
        require(row['sum_taker_long_short_vol_ratio'] is None, 'F4_VENUE_COMPAT_NO_TAKER_RATIO')
    return projected, {
        'closed_ms': closed_ms,
        'endpoints': stats,
        'joined_rows': len(projected),
        'first_ms': projected[0]['time'],
        'last_ms': projected[-1]['time'],
    }


def extend_metrics_5m(
    idx: TailIndex,
    *,
    storage: Path,
    manifest_sha: str,
    readers: CycleReaders,
    instrument_id: str,
    now_ms: int,
    pace,
    shared,
    cycle_id: str,
    guard,
    charge=None,
    getter=None,
    max_pages: int = 4,
) -> dict:
    """Extend an existing okx_futures_metrics_5m_v1 series without freezing on overlap rounding revisions."""
    require(instrument_id in METRICS_TOP9_SET, f'F4_VENUE_COMPAT_METRICS_UNSUPPORTED:{instrument_id}')
    require(idx.db is not None and not idx.closed and idx.dataset_id == METRICS_ID, 'F4_VENUE_COMPAT_METRICS_INDEX')
    require(readers.pin == manifest_sha and readers.root == storage, 'F4_VENUE_COMPAT_METRICS_READER')
    if charge is None:
        charge = idx.charge
    idx._unchanged()

    rows = idx.db.execute(
        'SELECT id,market,rows,first_ms,last_ms,base,quote,expiry_ms,source_complete,source_disposition '
        "FROM series WHERE instrument=? AND kind='metrics' AND interval='5m'",
        (instrument_id,),
    ).fetchall()
    require(len(rows) == 1, f'F4_VENUE_COMPAT_METRICS_SERIES_MISSING:{instrument_id}')
    sid, market, old_rows, first_ms, last_ms, base, quote, expiry_ms, _, old_disp = rows[0]
    inst = Instrument(instrument_id, market, base, quote, expiry_ms, listed_ms=None).validate()

    closed_ms = max(0, now_ms - 2 * MINUTE) // METRICS_STEP_MS * METRICS_STEP_MS
    if last_ms + METRICS_STEP_MS >= closed_ms:
        return dict(
            dataset_id=METRICS_ID,
            instrument=instrument_id,
            market=market,
            new_rows=0,
            status='IDLE_NO_NEW_CLOSED_WINDOW',
        )

    projected, fetch_stats = fetch_metrics_5m_window(
        inst,
        now_ms=now_ms,
        stop_before_ms=last_ms - METRICS_STEP_MS,
        max_pages=max_pages,
        pace=pace,
        shared=shared,
        cycle_id=cycle_id,
        getter=getter,
    )
    by_ts = {r['time']: r for r in projected}
    overlap_revisions: list[dict] = []
    if last_ms in by_ts:
        reader = readers.reader('open_interest', inst)
        overlap_res = reader.page(instrument_id, start_ms=last_ms, end_ms=last_ms + METRICS_STEP_MS, max_rows=4)
        pub_rows = overlap_res['table'].to_pylist()
        if pub_rows:
            pub_row = pub_rows[-1]
            live_row = by_ts[last_ms]
            for field in METRICS_COMPARE_FIELDS:
                if pub_row.get(field) != live_row.get(field):
                    overlap_revisions.append({
                        'time': last_ms,
                        'field': field,
                        'published': str(pub_row.get(field)),
                        'live': str(live_row.get(field)),
                    })

    new_rows = [r for r in projected if last_ms < r['time'] < closed_ms][:MAX_ROWS]
    if not new_rows:
        return dict(
            dataset_id=METRICS_ID,
            instrument=instrument_id,
            market=market,
            new_rows=0,
            status='IDLE_NO_NEW_ROWS',
            overlap_revisions=overlap_revisions,
            fetch=fetch_stats,
        )

    shard_folder = f'compat-metrics-{instrument_id}'
    (idx.folder / shard_folder).mkdir(mode=0o700, exist_ok=True)
    rel_under_folder = Path(shard_folder) / 'part-00000000.parquet'
    receipt = _write_venue_shard(
        idx.folder,
        rel_under_folder,
        new_rows,
        kind='metrics',
        amount_scale=24,
        expected_interval='5m',
        guard=guard,
        charge=charge,
    )
    relative = f'{idx.prefix}/{shard_folder}/part-00000000.parquet'
    part_path = idx.root / relative
    _, part_identity = hash_file(
        part_path,
        expected_size=receipt['bytes'],
        expected_sha=receipt['sha256'],
        maximum=16 * MIB,
        guard=guard,
        charge=charge,
    )

    timestamps = [r['time'] for r in new_rows]
    has_gap_before = timestamps[0] > last_ms + METRICS_STEP_MS
    with idx.db:
        idx.db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (sid, relative, receipt['sha256'], receipt['bytes'], receipt['rows'], receipt['first_ms'], receipt['last_ms']),
        )
        runs = _update_coverage_runs(idx.db, sid, timestamps, METRICS_STEP_MS)
        has_internal_gap = len(runs) > 1
        disp = (
            'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'
            if (has_gap_before or has_internal_gap or 'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' in (old_disp or ''))
            else 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'
        )
        idx.db.execute(
            'UPDATE series SET rows=rows+?, last_ms=?, source_complete=0, source_disposition=? WHERE id=?',
            (len(new_rows), receipt['last_ms'], disp, sid),
        )
    idx._account()
    idx.part_identities[relative] = part_identity
    idx.touched[(market, instrument_id, 'metrics', '5m')] = dict(
        series_id=sid,
        old_rows=old_rows,
        new_rows=len(new_rows),
        old_first_ms=first_ms,
        first_new_ms=timestamps[0],
        last_new_ms=receipt['last_ms'],
        group_sha256=hashlib.sha256(encoded([METRICS_ID, market, instrument_id, receipt['sha256']])).hexdigest(),
    )
    idx._unchanged()

    return dict(
        dataset_id=METRICS_ID,
        instrument=instrument_id,
        market=market,
        status='F4_VENUE_COMPAT_METRICS_EXTENDED',
        old_rows=old_rows,
        old_last_ms=last_ms,
        new_rows=len(new_rows),
        first_new_ms=timestamps[0],
        last_new_ms=receipt['last_ms'],
        gap_before_ms=timestamps[0] - (last_ms + METRICS_STEP_MS) if has_gap_before else 0,
        runs_inserted=len(runs),
        overlap_revisions=overlap_revisions,
        shard=relative,
        sha256=receipt['sha256'],
        bytes=receipt['bytes'],
    )


def extend_daily_tail(
    idx: TailIndex,
    *,
    storage: Path,
    manifest_sha: str,
    readers: CycleReaders,
    instrument_id: str,
    now_ms: int,
    pace,
    shared,
    cycle_id: str,
    guard,
    charge=None,
    getter=None,
    max_pages: int = 4,
) -> dict:
    """Extend an okx_daily_universe_v1 series up to closed T-1 in 1 GET per <=99 missing days."""
    require(idx.db is not None and not idx.closed and idx.dataset_id == DAILY_ID, 'F4_VENUE_COMPAT_DAILY_INDEX')
    require(readers.pin == manifest_sha and readers.root == storage, 'F4_VENUE_COMPAT_DAILY_READER')
    if charge is None:
        charge = idx.charge
    idx._unchanged()

    rows = idx.db.execute(
        'SELECT id,market,rows,first_ms,last_ms,base,quote,expiry_ms,source_complete,source_disposition '
        "FROM series WHERE instrument=? AND kind='bars' AND interval='1Dutc'",
        (instrument_id,),
    ).fetchall()
    require(len(rows) == 1, f'F4_VENUE_COMPAT_DAILY_SERIES_MISSING:{instrument_id}')
    sid, market, old_rows, first_ms, last_ms, base, quote, expiry_ms, _, old_disp = rows[0]
    inst = Instrument(instrument_id, market, base, quote, expiry_ms, listed_ms=None).validate()

    closed_ms = max(0, now_ms - 2 * MINUTE) // DAY * DAY
    if expiry_ms is not None:
        closed_ms = min(closed_ms, (expiry_ms // DAY) * DAY)
    if last_ms + DAY >= closed_ms:
        return dict(
            dataset_id=DAILY_ID,
            instrument=instrument_id,
            market=market,
            new_rows=0,
            status='IDLE_NO_NEW_CLOSED_WINDOW',
        )

    before_ms = max(0, last_ms - DAY)
    cursor_after = closed_ms
    parsed_by_ts: dict[int, dict] = {}
    pages = 0
    while pages < max_pages and cursor_after > last_ms:
        params = {
            'instId': instrument_id,
            'bar': '1Dutc',
            'limit': '100',
            'after': str(cursor_after),
        }
        if before_ms > 0:
            params['before'] = str(before_ms)
        url = 'https://openapi.okx.com/api/v5/market/history-candles?' + urllib.parse.urlencode(sorted(params.items()))
        pace()
        if getter is not None:
            raw, headers = getter(url, 15, 4 * MIB)
        elif shared is not None and cycle_id is not None:
            raw, headers = WireWall(shared.db, cycle_id).run(lambda _: public_get(url, 15, 4 * MIB))
        else:
            raw, headers = public_get(url, 15, 4 * MIB)
        status = headers.get('http_status')
        if status == 400 and b'"51001"' in raw:
            return dict(
                dataset_id=DAILY_ID,
                instrument=instrument_id,
                market=market,
                new_rows=0,
                status='SKIPPED_DELISTED_51001',
            )
        require(status == 200, f'F4_VENUE_COMPAT_DAILY_HTTP:{instrument_id}:{status}')
        observed_ms = max(now_ms, int(time.time() * 1000))
        if shared is not None:
            shared.clock(observed_ms)
        try:
            data = decode_envelope(raw)
        except SourceError as exc:
            if exc.code == 'BUSINESS_51001':
                return dict(
                    dataset_id=DAILY_ID,
                    instrument=instrument_id,
                    market=market,
                    new_rows=0,
                    status='SKIPPED_DELISTED_51001',
                )
            raise
        resp_sha = hashlib.sha256(raw).hexdigest()
        pages += 1
        if not data:
            break
        page_stamps: list[int] = []
        for candle in data:
            stamp = int(candle[0])
            page_stamps.append(stamp)
            if not (last_ms <= stamp < closed_ms):
                continue
            norm = normalize_candle(candle, inst, interval='1Dutc', observed_ms=observed_ms, source_sha256=resp_sha)
            if norm is not None:
                parsed_by_ts.setdefault(stamp, norm)
        page_oldest = min(page_stamps)
        if page_oldest <= last_ms or page_oldest >= cursor_after or len(data) < 100:
            break
        cursor_after = page_oldest

    overlap_revisions: list[dict] = []
    if last_ms in parsed_by_ts:
        reader = readers.reader('daily', inst)
        overlap_res = reader.page(instrument_id, start_ms=last_ms, end_ms=last_ms + DAY, max_rows=4)
        pub_rows = overlap_res['table'].to_pylist()
        if pub_rows:
            pub_row = pub_rows[-1]
            live_norm = parsed_by_ts[last_ms]
            for field in COMPARE_FIELDS:
                if pub_row.get(field) != live_norm.get(field):
                    overlap_revisions.append({
                        'time': last_ms,
                        'field': field,
                        'published': str(pub_row.get(field)),
                        'live': str(live_norm.get(field)),
                    })

    new_timestamps = sorted(ts for ts in parsed_by_ts if last_ms < ts < closed_ms)[:MAX_ROWS]
    if not new_timestamps:
        return dict(
            dataset_id=DAILY_ID,
            instrument=instrument_id,
            market=market,
            new_rows=0,
            status='IDLE_NO_NEW_ROWS',
            overlap_revisions=overlap_revisions,
            pages=pages,
        )

    projected_new = [bar_projection(parsed_by_ts[ts]) for ts in new_timestamps]
    shard_folder = f'compat-daily-{instrument_id}'
    (idx.folder / shard_folder).mkdir(mode=0o700, exist_ok=True)
    rel_under_folder = Path(shard_folder) / 'part-00000000.parquet'
    receipt = _write_venue_shard(
        idx.folder,
        rel_under_folder,
        projected_new,
        kind='bars',
        amount_scale=18,
        expected_interval='1Dutc',
        guard=guard,
        charge=charge,
    )
    relative = f'{idx.prefix}/{shard_folder}/part-00000000.parquet'
    part_path = idx.root / relative
    _, part_identity = hash_file(
        part_path,
        expected_size=receipt['bytes'],
        expected_sha=receipt['sha256'],
        maximum=16 * MIB,
        guard=guard,
        charge=charge,
    )

    has_gap_before = new_timestamps[0] > last_ms + DAY
    with idx.db:
        idx.db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (sid, relative, receipt['sha256'], receipt['bytes'], receipt['rows'], receipt['first_ms'], receipt['last_ms']),
        )
        runs = _update_coverage_runs(idx.db, sid, new_timestamps, DAY)
        has_internal_gap = len(runs) > 1
        disp = (
            'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'
            if (has_gap_before or has_internal_gap or 'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' in (old_disp or ''))
            else 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'
        )
        idx.db.execute(
            'UPDATE series SET rows=rows+?, last_ms=?, source_complete=0, source_disposition=? WHERE id=?',
            (len(projected_new), receipt['last_ms'], disp, sid),
        )
    idx._account()
    idx.part_identities[relative] = part_identity
    idx.touched[(market, instrument_id, 'bars', '1Dutc')] = dict(
        series_id=sid,
        old_rows=old_rows,
        new_rows=len(projected_new),
        old_first_ms=first_ms,
        first_new_ms=new_timestamps[0],
        last_new_ms=receipt['last_ms'],
        group_sha256=hashlib.sha256(encoded([DAILY_ID, market, instrument_id, receipt['sha256']])).hexdigest(),
    )
    if getattr(idx, '_rotation', None) is not None:
        idx._rotation.capture((market, instrument_id, 'bars', '1Dutc', base, quote, expiry_ms), projected_new)
    idx._unchanged()

    return dict(
        dataset_id=DAILY_ID,
        instrument=instrument_id,
        market=market,
        status='F4_VENUE_COMPAT_DAILY_EXTENDED',
        old_rows=old_rows,
        old_last_ms=last_ms,
        new_rows=len(projected_new),
        first_new_ms=new_timestamps[0],
        last_new_ms=receipt['last_ms'],
        runs_inserted=len(runs),
        overlap_revisions=overlap_revisions,
        pages=pages,
        shard=relative,
        sha256=receipt['sha256'],
        bytes=receipt['bytes'],
    )
