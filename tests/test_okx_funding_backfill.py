"""Unit tests for tools.okx_venue_backfill.backfill_funding."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from collectors.okx.history_storage import numeric_row, schema as history_schema
from loaders.okx_history import CONTRACT as CORE_CONTRACT, DATASET_ID as CORE_ID, OkxFundingRates
from storage_manifest import write_release_manifest
from tools.okx_f4_clean.core_compat import FUNDING_SETTLE_MS, normalize_settlement_funding_row
from tools.okx_venue_backfill.backfill_funding import publish_core5_funding


def _make_funding_zip(symbol: str, rows: list[tuple[int, str]]) -> bytes:
    buf = io.BytesIO()
    lines = ['instrument_name,funding_rate,funding_time']
    for ts, rate in rows:
        lines.append(f'{symbol},{rate},{ts}')
    with zipfile.ZipFile(buf, 'w') as zf:
        zf.writestr(f'{symbol}-fundingrates.csv', '\n'.join(lines) + '\n')
    return buf.getvalue()


def test_backfill_core5_funding_prepend_eth_and_publish(tmp_path: Path) -> None:
    storage = tmp_path / 'storage'
    state_dir = tmp_path / 'state'
    prefix = 'crypto/okx/core_history/version=v1/snapshot=init1'
    snap = storage / prefix
    snap.mkdir(parents=True)

    # 8h settlements across 2 months: t0..t5
    t0 = 1793491200000  # 2026-11-01 00:00Z
    times = [t0 + i * FUNDING_SETTLE_MS for i in range(6)]
    eth_tail_rows = [
        normalize_settlement_funding_row(
            {'instId': 'ETH-USDT-SWAP', 'fundingTime': str(ts), 'realizedRate': f'0.000{i + 1}'},
            instrument='ETH-USDT-SWAP',
            observed_ms=ts + 1000,
            source_sha256='a' * 64,
            source_endpoint='/api/v5/public/funding-rate-history',
            source_rate_field='realizedRate',
            event_ts_ms=ts,
            native_rate_raw=f'0.000{i + 1}',
            predicted_rate_raw=f'0.000{i + 1}',
        )
        for i, ts in enumerate(times[3:], start=3)
    ]
    tbl = pa.Table.from_pylist([numeric_row(r) for r in eth_tail_rows], schema=history_schema())
    part_path = snap / 'eth-tail.parquet'
    pq.write_table(tbl, part_path, compression='zstd', compression_level=6, row_group_size=4096, write_statistics=True)
    eth_prof = {
        'kind': 'funding',
        'identity': 'ETH-USDT-SWAP',
        'series_kind': 'settlement',
        'start_ms': times[3],
        'end_ms': times[5] + 60000,
        'first_event_ms': times[3],
        'last_event_ms': times[5],
        'requested_start_ms': times[3],
        'requested_end_ms': times[5] + 60000,
        'rows': 3,
        'parts': [
            {
                'path': f'{prefix}/eth-tail.parquet',
                'sha256': hashlib.sha256(part_path.read_bytes()).hexdigest(),
                'bytes': part_path.stat().st_size,
                'rows': 3,
                'min_ms': times[3],
                'max_ms': times[5],
                'min_trade_id': 0,
                'max_trade_id': 0,
            }
        ],
        'acquisition_status': 'REQUEST_BOUNDARY_REACHED',
        'coverage_basis': 'OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF',
        'source_history_complete': False,
    }
    idx_stub = {
        'kind': 'index',
        'identity': 'ETH-USD',
        'bar': '1m',
        'price_role': 'INDEX',
        'start_ms': times[0],
        'end_ms': times[0] + 60000,
        'first_event_ms': times[0],
        'last_event_ms': times[0],
        'rows': 1,
        'parts': [],
        'acquisition_status': 'REQUEST_BOUNDARY_REACHED',
        'coverage_basis': 'EXACT_CLOSED_MINUTES',
        'source_history_complete': False,
    }
    bundle_doc = {
        'status': 'PASS',
        'contract': CORE_CONTRACT,
        'series': [idx_stub, eth_prof],
    }
    bundle_raw = json.dumps(bundle_doc, sort_keys=True, separators=(',', ':')).encode()
    (snap / 'bundle.json').write_bytes(bundle_raw)
    bsha = hashlib.sha256(bundle_raw).hexdigest()

    manifest = {
        'schema_version': 1,
        'status': 'pass',
        'environment_id': 'test',
        'created_at': '2026-12-08T00:00:00Z',
        'updated_at': '2026-12-08T00:00:00Z',
        'source_inventory_reference': 'inv',
        'git': {'commit': 'abc', 'tag': 'v1'},
        'build': {'collector_image': 'x', 'python_base_image': 'x', 'python': '3.12', 'duckdb': '1.0', 'pyarrow': '15.0'},
        'storage': {
            'supported_loader_contract_versions': [CORE_CONTRACT],
            'schema_migration_policy': 'additive',
            'incompatible_reader_policy': 'fail',
        },
        'datasets': [
            {
                'dataset_id': CORE_ID,
                'canonical_schema_version': '1',
                'partition_layout_version': '1',
                'supported_loader_contract_versions': [CORE_CONTRACT],
                'source_report_reference': f'{prefix}/bundle.json',
                'release_index_reference': {'path': f'{prefix}/bundle.json', 'sha256': bsha},
            }
        ],
    }
    write_release_manifest(storage, manifest)

    def fake_zip(url: str, *, cache_path=None):
        sym = 'ETH-USDT-SWAP' if 'ETH-USDT-SWAP' in url else 'BTC-USDT-SWAP'
        rows = [(ts, f'0.000{i + 1}') for i, ts in enumerate(times[:5])]
        return _make_funding_zip(sym, rows)

    def fake_rest(path: str, params: dict[str, str]):
        if 'after' in params:
            return [], 'c' * 64, times[5] + 1000
        data = [
            {'instId': 'BTC-USDT-SWAP', 'fundingTime': str(ts), 'realizedRate': f'0.000{i + 1}', 'fundingRate': f'0.000{i + 1}'}
            for i, ts in enumerate(times[2:], start=2)
        ]
        return list(reversed(data)), 'd' * 64, times[5] + 1000

    res = publish_core5_funding(
        specs=(('ETH-USDT-SWAP', '202611', '202611'), ('BTC-USDT-SWAP', '202611', '202611')),
        storage=storage,
        state_dir=state_dir,
        run_lock_path=None,
        manifest_lock_path=None,
        grant_acl=False,
        snapshot_id='backfill-fund-test1',
        rest_getter=fake_rest,
        zip_downloader=fake_zip,
        min_overlap=2,
    )
    assert res['status'] == 'CORE5_FUNDING_PUBLISHED_PASS'
    assert res['symbols']['ETH-USDT-SWAP']['rows'] == 6
    assert res['symbols']['BTC-USDT-SWAP']['rows'] == 6

    reader = OkxFundingRates(storage_root=storage)
    for sym in ('ETH-USDT-SWAP', 'BTC-USDT-SWAP'):
        df = reader.load(
            instruments=[sym],
            series_kind='settlement',
            start_date=datetime.fromtimestamp(times[0] / 1000, tz=timezone.utc).isoformat(),
            end_date=datetime.fromtimestamp((times[5] + 60000) / 1000, tz=timezone.utc).isoformat(),
            end_exclusive=True,
            check_val=True,
        )
        assert len(df) == 6
        assert list(df['native_rate']) == [Decimal(f'0.000{i + 1}') for i in range(6)]

    # Mismatch in REST vs CDN must fail closed!
    def bad_rest(path: str, params: dict[str, str]):
        if 'after' in params:
            return [], 'e' * 64, times[5] + 1000
        return [
            {'instId': 'BTC-USDT-SWAP', 'fundingTime': str(times[3]), 'realizedRate': '0.9999', 'fundingRate': '0.9999'},
            {'instId': 'BTC-USDT-SWAP', 'fundingTime': str(times[2]), 'realizedRate': '0.0003', 'fundingRate': '0.0003'},
        ], 'e' * 64, times[5] + 1000

    with pytest.raises(Exception, match='FUNDING_CDN_REST_MISMATCH'):
        publish_core5_funding(
            specs=(('BTC-USDT-SWAP', '202611', '202611'),),
            storage=storage,
            state_dir=state_dir,
            run_lock_path=None,
            manifest_lock_path=None,
            grant_acl=False,
            snapshot_id='backfill-fund-bad',
            rest_getter=bad_rest,
            zip_downloader=fake_zip,
            min_overlap=2,
        )
