"""Tests for tools.okx_venue_backfill.backfill_1m."""
from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
import pytest
import sqlite3

from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import MINUTE, Instrument, normalize_candle
from collectors.okx.venue_canonical_writer import write_canonical_rows
from loaders.okx_venue import CONTRACT as VENUE_CONTRACT, OHLCV_ID, CryptoOKX1m, CryptoOKXSpot1m
from storage_manifest import write_release_manifest
from tools.okx_overnight import f_finish_f4_index as f4_index
from tools.okx_overnight.night_n2_release_data import bar_projection, create_index
from tools.okx_venue_backfill.backfill_1m import (
    _parse_cdn_range,
    analyze_gaps,
    fetch_new_series_history,
    fetch_symbol,
    publish_backfill,
    verify_overlap_bar,
)


def _make_candle(ts_ms: int, close_px: str = '10.50') -> list[str]:
    return [str(ts_ms), close_px, close_px, close_px, close_px, '2', '20', '210', '1']


def _build_synthetic_storage(root: Path, *, first_ms: int, count: int = 10, extra_tail_parts: int = 1) -> None:
    storage = root / 'storage'
    snap_id = 'init-v1'
    prefix = f'crypto/okx/ohlcv/dataset={OHLCV_ID}/snapshot={snap_id}'
    snap_dir = storage / prefix
    (snap_dir / 'sym').mkdir(parents=True)

    inst = Instrument('SOL-USDT-SWAP', 'SWAP', 'SOL', 'USDT', None, first_ms - 100 * MINUTE)
    rows = []
    for i in range(count):
        ts = first_ms + i * MINUTE
        norm = normalize_candle(
            _make_candle(ts, close_px=f'{100 + i}.25'),
            inst,
            interval='1m',
            observed_ms=ts + MINUTE + 5000,
            source_sha256='a' * 64,
        )
        rows.append(bar_projection(norm))

    db = create_index(snap_dir / 'index.sqlite')
    db.execute(
        'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (1, 'SWAP', 'SOL-USDT-SWAP', 'bars', '1m', count, rows[0]['time'], rows[-1]['time'],
         'SOL', 'USDT', None, 0, 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'),
    )
    split = count - extra_tail_parts if count > extra_tail_parts else count
    chunks = [rows[:split]]
    if split < count:
        chunks.append(rows[split:])
    for idx, chunk in enumerate(chunks):
        rec = write_canonical_rows(snap_dir, Path('sym') / f'part-{idx:08d}.parquet', chunk, guard=lambda: None, charge=lambda k, v: None)
        db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (1, f'{prefix}/sym/part-{idx:08d}.parquet', rec['sha256'], rec['bytes'], rec['rows'], rec['first_ms'], rec['last_ms']),
        )
    db.execute(
        'INSERT INTO coverage VALUES(?,?,?,?,?,?)',
        (1, rows[0]['time'], rows[-1]['time'] + MINUTE, count, count, 0),
    )
    db.commit()
    db.close()

    idx_bytes = (snap_dir / 'index.sqlite').stat().st_size
    idx_sha = sha(snap_dir / 'index.sqlite')
    rel_doc = {
        'amount_scale': 24,
        'consumer_released': True,
        'contract': VENUE_CONTRACT,
        'dataset_id': OHLCV_ID,
        'index': {'path': f'{prefix}/index.sqlite', 'sha256': idx_sha, 'bytes': idx_bytes},
        'qualification_reference': {'path': f'{prefix}/rel-qual.json', 'sha256': 'b' * 64},
        'quality': {'cadence': 'NATIVE_1m_NO_FILL', 'rows': count},
        'source_proof_verified': True,
        'status': 'ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
    }
    rel_raw = json.dumps(rel_doc, sort_keys=True, separators=(',', ':')).encode()
    (snap_dir / 'release.json').write_bytes(rel_raw)
    rel_sha = hashlib.sha256(rel_raw).hexdigest()

    manifest = {
        'schema_version': 1,
        'status': 'pass',
        'environment_id': 'test',
        'created_at': '2026-12-08T00:00:00Z',
        'updated_at': '2026-12-08T00:00:00Z',
        'source_inventory_reference': 'inv',
        'git': {'commit': 'abc', 'tag': 'v1'},
        'build': {'collector_image': 'x', 'python_base_image': 'x', 'python': '3.10', 'duckdb': '1.0', 'pyarrow': '15.0'},
        'storage': {
            'supported_loader_contract_versions': [VENUE_CONTRACT],
            'schema_migration_policy': 'additive',
            'incompatible_reader_policy': 'fail',
        },
        'datasets': [
            {
                'dataset_id': OHLCV_ID,
                'canonical_schema_version': '1',
                'partition_layout_version': '1',
                'supported_loader_contract_versions': [VENUE_CONTRACT],
                'source_report_reference': f'{prefix}/release.json',
                'release_index_reference': {'path': f'{prefix}/release.json', 'sha256': rel_sha},
            }
        ],
    }
    write_release_manifest(storage, manifest)


def test_analyze_gaps_contiguous_and_split() -> None:
    t0 = 1700000040000
    intv, gaps = analyze_gaps([t0, t0 + MINUTE, t0 + 2 * MINUTE])
    assert intv == [[t0, t0 + 3 * MINUTE, 3]]
    assert gaps == []

    intv2, gaps2 = analyze_gaps([t0, t0 + MINUTE, t0 + 4 * MINUTE])
    assert intv2 == [[t0, t0 + 2 * MINUTE, 2], [t0 + 4 * MINUTE, t0 + 5 * MINUTE, 1]]
    assert len(gaps2) == 1
    assert gaps2[0]['missing_minutes'] == 2


def test_verify_overlap_bar_decimal_equality() -> None:
    t0 = 1700000040000
    inst = Instrument('BNB-USDT-SWAP', 'SWAP', 'BNB', 'USDT', None, t0 - 10 * MINUTE)
    candle = [str(t0), '245.97', '246.13', '245.97', '246.13', '102', '1.02', '251.0002', '1']
    existing = {
        'open': '245.970000000000000000',
        'high': '246.130000000000000000',
        'low': '245.970000000000000000',
        'close': '246.130000000000000000',
        'volume': '1.020000000000000000000000',
        'quote_volume': '251.000200000000000000000000',
        'volume_native': '102.000000000000000000000000',
        'volume_ccy': '1.020000000000000000000000',
    }
    verify_overlap_bar(candle, existing_first_bar=existing, inst=inst, observed_ms=t0 + MINUTE, source_sha256='a' * 64)

    bad = dict(existing, close='246.140000000000000000')
    with pytest.raises(Exception, match='OVERLAP_MISMATCH'):
        verify_overlap_bar(candle, existing_first_bar=bad, inst=inst, observed_ms=t0 + MINUTE, source_sha256='a' * 64)


def test_fetch_and_publish_end_to_end(tmp_path: Path) -> None:
    existing_first = 1700000040000  # divisible by 60_000
    assert existing_first % MINUTE == 0
    listed_ms = existing_first - 12 * MINUTE
    _build_synthetic_storage(tmp_path, first_ms=existing_first, count=10, extra_tail_parts=2)

    storage = tmp_path / 'storage'
    state_dir = tmp_path / 'state'

    # Include 2 pre-listing bars before listed_ms, 12 valid historical bars, and 3 overlap bars >= existing_first
    all_bars = {}
    for offset in range(-14, 3):
        ts = existing_first + offset * MINUTE
        px = f'{100 + offset}.25' if offset >= 0 else f'{90 + offset}.50'
        all_bars[ts] = _make_candle(ts, close_px=px)

    def fake_getter(path: str, params: dict[str, str]):
        if path == '/api/v5/public/instruments':
            return [{'instId': 'SOL-USDT-SWAP', 'instType': 'SWAP', 'instFamily': 'SOL-USDT', 'listTime': str(listed_ms)}], 'b' * 64, existing_first + 20 * MINUTE
        assert path == '/api/v5/market/history-candles'
        after = int(params['after'])
        # Return max 6 bars per page strictly < after, newest first, to exercise multi-page + checkpointing
        pts = sorted([t for t in all_bars if t < after], reverse=True)[:6]
        rows = [all_bars[t] for t in pts]
        return rows, hashlib.sha256(str(after).encode()).hexdigest(), existing_first + 20 * MINUTE

    rep = fetch_symbol(
        'SOL-USDT-SWAP',
        storage=storage,
        state_dir=state_dir,
        interval_sec=0.0,
        getter=fake_getter,
        progress_every=100,
    )
    assert rep['rows'] == 12
    assert rep['first_ms'] == listed_ms
    assert rep['last_ms'] == existing_first - MINUTE
    assert rep['missing_minutes'] == 0
    assert rep['pre_listing_skipped'] == 2
    assert rep['verified_overlap'] is True

    pub = publish_backfill(
        ('SOL-USDT-SWAP',),
        storage=storage,
        state_dir=state_dir,
        run_lock_path=None,
        manifest_lock_path=None,
        grant_acl=False,
        snapshot_id='backfill-test1',
    )
    assert pub['status'] == 'BACKFILL_PUBLISHED_PASS'
    assert pub['symbols']['SOL-USDT-SWAP']['total_rows'] == 22

    # Verify via unchanged CryptoOKX1m SDK!
    reader = CryptoOKX1m(storage_root=storage)
    cov = reader.coverage('SOL-USDT-SWAP')
    assert cov['rows'] == 22
    assert cov['first_ms'] == listed_ms
    assert cov['last_ms'] == existing_first + 9 * MINUTE
    assert len(cov['intervals']) == 1
    assert cov['intervals'][0]['missing'] == 0
    assert cov['intervals'][0]['expected'] == 22

    # Read across stitch boundary and existing tail parts!
    from datetime import datetime, timezone
    df = reader.load(
        'SOL-USDT-SWAP',
        start_date=datetime.fromtimestamp(listed_ms / 1000, tz=timezone.utc).isoformat(),
        end_date=datetime.fromtimestamp((existing_first + 10 * MINUTE) / 1000, tz=timezone.utc).isoformat(),
        check_val=True,
    )
    assert len(df) == 22
    pg = reader.page('SOL-USDT-SWAP', start_ms=listed_ms, end_ms=existing_first + 10 * MINUTE, max_rows=50)
    assert pg['rows'] == 22
    assert pg['table']['time'].to_pylist() == [listed_ms + i * MINUTE for i in range(22)]

    # Verify index passes F4 TailIndex schema check!
    idx_path = storage / pub['prefix'] / 'index.sqlite'
    with sqlite3.connect(idx_path) as db:
        f4_index._schema(db)


def test_fetch_resumes_cleanly_from_partial_checkpoint(tmp_path: Path) -> None:
    existing_first = 1700000040000
    listed_ms = existing_first - 50 * MINUTE
    _build_synthetic_storage(tmp_path, first_ms=existing_first, count=5, extra_tail_parts=1)
    storage = tmp_path / 'storage'
    state_dir = tmp_path / 'state'

    all_bars = {
        existing_first + offset * MINUTE: _make_candle(
            existing_first + offset * MINUTE,
            close_px='100.25' if offset >= 0 else '10.50',
        )
        for offset in range(-50, 2)
    }
    calls = 0

    def flaky_getter(path: str, params: dict[str, str]):
        nonlocal calls
        if path == '/api/v5/public/instruments':
            return [{'instId': 'SOL-USDT-SWAP', 'instType': 'SWAP', 'instFamily': 'SOL-USDT', 'listTime': str(listed_ms)}], 'b' * 64, existing_first + 10 * MINUTE
        calls += 1
        if calls == 3:
            raise RuntimeError('SIMULATED_CRASH')
        after = int(params['after'])
        pts = sorted([t for t in all_bars if t < after], reverse=True)[:10]
        return [all_bars[t] for t in pts], hashlib.sha256(str(after).encode()).hexdigest(), existing_first + 10 * MINUTE

    with pytest.raises(RuntimeError, match='SIMULATED_CRASH'):
        fetch_symbol('SOL-USDT-SWAP', storage=storage, state_dir=state_dir, interval_sec=0.0, getter=flaky_getter)

    calls_before_resume = calls
    rep = fetch_symbol('SOL-USDT-SWAP', storage=storage, state_dir=state_dir, interval_sec=0.0, getter=flaky_getter)
    assert calls > calls_before_resume
    assert rep['rows'] == 50
    assert rep['first_ms'] == listed_ms
    assert rep['missing_minutes'] == 0


def test_cdn_hybrid_and_confirm0_daily_archive_readback(tmp_path: Path) -> None:
    import io
    import zipfile
    from datetime import datetime, timedelta, timezone

    # Month 2026-08 in UTC+8 starts 2026-07-31 16:00Z = 1785513600000
    # Use a tiny range inside 2026-08 (UTC+8):
    # existing_first = 2026-08-01 00:10Z -> look backwards across 20m:
    # 2026-08-01 00:00Z..00:09Z (from CDN 202608 ZIP, with 00:02 missing from CDN to test REST gap fill!)
    # and 2026-07-31 23:50Z..23:59Z (from REST, with 23:55 having confirm='0' resolved from daily ZIP!)
    existing_first = 1785543000000  # 2026-08-01 00:10:00Z -> check % 60000 == 0
    tz8 = timezone(timedelta(hours=8))
    dt0 = datetime.fromtimestamp(existing_first / 1000, tz=timezone.utc)
    assert existing_first % MINUTE == 0 and dt0.year == 2026 and dt0.month == 8

    # First ensure existing_first falls in UTC+8 August 2026: 2026-07-31 16:00Z is month start
    aug_start = int(datetime(2026, 8, 1, 0, 0, tzinfo=tz8).timestamp() * 1000)  # 2026-07-31 16:00:00Z
    cdn_start = aug_start  # 2026-07-31 16:00Z
    pre_cdn_listed = cdn_start - 10 * MINUTE  # 2026-07-31 15:50Z
    existing_first = cdn_start + 15 * MINUTE  # 2026-07-31 16:15Z

    _build_synthetic_storage(tmp_path, first_ms=existing_first, count=4, extra_tail_parts=1)
    storage = tmp_path / 'storage'
    state_dir = tmp_path / 'state'

    def _px(ts):
        return '100.25' if ts >= existing_first else '95.50'

    # Build 2026-08 monthly CDN ZIP covering [cdn_start .. existing_first), omitting cdn_start + 7*MINUTE to test gap fill
    def make_zip(timestamps):
        buf = io.BytesIO()
        lines = ['instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm']
        for ts in timestamps:
            px = _px(ts)
            lines.append(f'SOL-USDT-SWAP,{px},{px},{px},{px},2,20,210,{ts},1')
        with zipfile.ZipFile(buf, 'w') as zf:
            zf.writestr('SOL-USDT-SWAP-candlesticks.csv', '\n'.join(lines) + '\n')
        return buf.getvalue()

    monthly_zip = make_zip([cdn_start + i * MINUTE for i in range(16) if i != 7])
    # Daily ZIP for pre_cdn_listed + 4*MINUTE (2026-07-31 15:54Z, falls in 2026-07-31 UTC+8!)
    d_day_start = int(datetime(2026, 7, 31, 0, 0, tzinfo=tz8).timestamp() * 1000)
    assert d_day_start <= pre_cdn_listed < d_day_start + 86400_000
    daily_zip = make_zip([pre_cdn_listed + i * MINUTE for i in range(10)])

    def fake_zip(url: str) -> bytes:
        if 'candlesticks/monthly/202608/' in url:
            return monthly_zip
        if 'candlesticks/daily/20260731/' in url:
            return daily_zip
        raise AssertionError(f'unexpected zip url: {url}')

    all_rest = {}
    for offset in range(-10, 18):
        ts = pre_cdn_listed + offset * MINUTE
        if ts < pre_cdn_listed:
            continue
        conf = '0' if ts == pre_cdn_listed + 4 * MINUTE else '1'
        px = _px(ts)
        all_rest[ts] = [str(ts), px, px, px, px, '2', '20', '210', conf]

    def fake_getter(path: str, params: dict[str, str]):
        if path == '/api/v5/public/instruments':
            return [{'instId': 'SOL-USDT-SWAP', 'instType': 'SWAP', 'instFamily': 'SOL-USDT', 'listTime': str(pre_cdn_listed)}], 'b' * 64, existing_first + 30 * 86400_000
        after = int(params['after'])
        pts = sorted([t for t in all_rest if t < after], reverse=True)[:8]
        return [all_rest[t] for t in pts], hashlib.sha256(str(after).encode()).hexdigest(), existing_first + 30 * 86400_000

    rep = fetch_symbol(
        'SOL-USDT-SWAP',
        storage=storage,
        state_dir=state_dir,
        interval_sec=0.0,
        getter=fake_getter,
        cdn_months=('202608',),
        zip_downloader=fake_zip,
    )
    assert rep['rows'] == 25
    assert rep['first_ms'] == pre_cdn_listed
    assert rep['missing_minutes'] == 0

    pub = publish_backfill(
        ('SOL-USDT-SWAP',),
        storage=storage,
        state_dir=state_dir,
        run_lock_path=None,
        manifest_lock_path=None,
        grant_acl=False,
        snapshot_id='backfill-mod2test',
    )
    assert pub['status'] == 'BACKFILL_PUBLISHED_PASS'
    reader = CryptoOKX1m(storage_root=storage)
    cov = reader.coverage('SOL-USDT-SWAP')
    assert cov['rows'] == 29
    assert cov['intervals'][0]['missing'] == 0
    df = reader.load(
        'SOL-USDT-SWAP',
        start_date=datetime.fromtimestamp(pre_cdn_listed / 1000, tz=timezone.utc).isoformat(),
        end_date=datetime.fromtimestamp((existing_first + 4 * MINUTE) / 1000, tz=timezone.utc).isoformat(),
        check_val=True,
    )
    assert len(df) == 29
    pg = reader.page(
        'SOL-USDT-SWAP',
        start_ms=pre_cdn_listed,
        end_ms=existing_first + 4 * MINUTE,
        max_rows=50,
        columns=['time', 'source'],
    )
    assert set(pg['table']['source'].to_pylist()) == {'okx_history_candles', 'okx_archive_module2'}


def test_parse_cdn_range_and_new_spot_swap_fetch_and_publish(tmp_path: Path) -> None:
    import io
    import zipfile
    from datetime import datetime, timedelta, timezone

    assert _parse_cdn_range('202309:202311,202403:202404') == (
        '202309', '202310', '202311', '202403', '202404'
    )

    tz8 = timezone(timedelta(hours=8))
    # 2024-02 (UTC+8) = 2024-01-31 16:00Z .. 2024-02-29 16:00Z
    # Put clean CDN in 2024-01 (last 6m before Feb) and corrupted confirm=0 CDN in 2024-02,
    # then 6m tail in 2024-02 covered by REST + pre-2024-01 floor cutoff via REST!
    feb_start = int(datetime(2024, 2, 1, 0, 0, tzinfo=tz8).timestamp() * 1000)
    jan_tail_start = feb_start - 6 * MINUTE
    floor_ms = jan_tail_start - 4 * MINUTE
    target_end = feb_start + 6 * MINUTE

    _build_synthetic_storage(tmp_path, first_ms=feb_start, count=5, extra_tail_parts=1)
    storage = tmp_path / 'storage'
    state_dir = tmp_path / 'state'

    def make_zip(sym: str, timestamps: list[int], confirm_val: str = '1') -> bytes:
        buf = io.BytesIO()
        lines = ['instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm']
        for ts in timestamps:
            px = '42000.5' if sym == 'BTC-USDT' else '0.55'
            lines.append(f'{sym},{px},{px},{px},{px},2,200,210,{ts},{confirm_val}')
        with zipfile.ZipFile(buf, 'w') as zf:
            zf.writestr(f'{sym}.csv', '\n'.join(lines) + '\n')
        return buf.getvalue()

    spot_jan_zip = make_zip('BTC-USDT', [jan_tail_start + i * MINUTE for i in range(6)], '1')
    spot_feb_bad_zip = make_zip('BTC-USDT', [feb_start + i * MINUTE for i in range(6)], '0')

    def fake_zip(url: str) -> bytes:
        if 'candlesticks/monthly/202401/BTC-USDT-' in url:
            return spot_jan_zip
        if 'candlesticks/monthly/202402/BTC-USDT-' in url:
            return spot_feb_bad_zip
        raise AssertionError(f'unexpected zip url: {url}')

    def make_rest_bars(sym: str, start_off: int, end_off: int) -> dict[int, list[str]]:
        px = '42000.5' if sym == 'BTC-USDT' else '0.55'
        return {
            floor_ms + o * MINUTE: [str(floor_ms + o * MINUTE), px, px, px, px, '2', '200', '210', '1']
            for o in range(start_off, end_off)
        }

    spot_rest = make_rest_bars('BTC-USDT', -3, 20)  # includes bars < floor_ms and >= target_end
    swap_listed = floor_ms
    swap_rest = make_rest_bars('XRP-USDT-SWAP', -3, 20)

    def fake_getter(path: str, params: dict[str, str]):
        if path == '/api/v5/public/instruments':
            inst_id = params['instId']
            if inst_id == 'BTC-USDT':
                # Bogus future v5 migration listTime MUST be ignored for SPOT!
                return [{'instId': 'BTC-USDT', 'instType': 'SPOT', 'listTime': str(target_end + 86400_000)}], 's' * 64, target_end + 10 * MINUTE
            return [{'instId': 'XRP-USDT-SWAP', 'instType': 'SWAP', 'instFamily': 'XRP-USDT', 'listTime': str(swap_listed)}], 'x' * 64, target_end + 10 * MINUTE
        sym = params['instId']
        after = int(params['after'])
        pool = spot_rest if sym == 'BTC-USDT' else swap_rest
        pts = sorted([t for t in pool if t < after], reverse=True)[:5]
        return [pool[t] for t in pts], hashlib.sha256(f'{sym}:{after}'.encode()).hexdigest(), target_end + 10 * MINUTE

    spot_rep = fetch_new_series_history(
        'BTC-USDT',
        target_end_ms=target_end,
        floor_ms=floor_ms,
        cdn_months=('202401', '202402'),
        state_dir=state_dir,
        interval_sec=0.0,
        getter=fake_getter,
        zip_downloader=fake_zip,
    )
    assert spot_rep['is_new_series'] is True
    assert spot_rep['market'] == 'SPOT'
    assert spot_rep['rows'] == 16  # 4m REST (<jan) + 6m CDN (jan) + 6m REST (feb skipped CDN)
    assert spot_rep['first_ms'] == floor_ms
    assert spot_rep['last_ms'] == target_end - MINUTE
    assert spot_rep['missing_minutes'] == 0

    swap_rep = fetch_new_series_history(
        'XRP-USDT-SWAP',
        target_end_ms=target_end,
        floor_ms=None,
        cdn_months=(),
        state_dir=state_dir,
        interval_sec=0.0,
        getter=fake_getter,
        zip_downloader=fake_zip,
    )
    assert swap_rep['is_new_series'] is True
    assert swap_rep['market'] == 'SWAP'
    assert swap_rep['rows'] == 16
    assert swap_rep['first_ms'] == swap_listed
    assert swap_rep['last_ms'] == target_end - MINUTE
    assert swap_rep['missing_minutes'] == 0

    pub = publish_backfill(
        ('BTC-USDT', 'XRP-USDT-SWAP'),
        storage=storage,
        state_dir=state_dir,
        run_lock_path=None,
        manifest_lock_path=None,
        grant_acl=False,
        snapshot_id='backfill-new2',
    )
    assert pub['status'] == 'BACKFILL_PUBLISHED_PASS'
    assert set(pub['symbols']) == {'BTC-USDT', 'XRP-USDT-SWAP'}

    spot_reader = CryptoOKXSpot1m(storage_root=storage)
    assert spot_reader.symbols() == ['BTC-USDT']
    scov = spot_reader.coverage('BTC-USDT')
    assert scov['rows'] == 16 and scov['intervals'][0]['missing'] == 0
    sdf = spot_reader.load(
        'BTC-USDT',
        start_date=datetime.fromtimestamp(floor_ms / 1000, tz=timezone.utc).isoformat(),
        end_date=datetime.fromtimestamp(target_end / 1000, tz=timezone.utc).isoformat(),
        check_val=True,
    )
    assert len(sdf) == 16

    swap_reader = CryptoOKX1m(storage_root=storage)
    assert set(swap_reader.symbols()) == {'SOL-USDT-SWAP', 'XRP-USDT-SWAP'}
    xcov = swap_reader.coverage('XRP-USDT-SWAP')
    assert xcov['rows'] == 16 and xcov['intervals'][0]['missing'] == 0
    assert swap_reader.coverage('SOL-USDT-SWAP')['rows'] == 5

    idx_path = storage / pub['prefix'] / 'index.sqlite'
    with sqlite3.connect(idx_path) as db:
        f4_index._schema(db)
