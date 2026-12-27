"""Unit tests for OKX 5m metrics Top-9 extension/seeding and Daily Matrix multi-day catch-up."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import (
    DAY,
    MINUTE,
    Instrument,
    normalize_candle,
    normalize_open_interest,
    normalize_ratio,
)
from loaders.okx_venue import (
    CONTRACT as VENUE_CONTRACT,
    DAILY_ID,
    METRICS_ID,
    OHLCV_ID,
    OKXDailyMatrix,
    OKXFuturesMetrics5m,
)
from storage_manifest import read_release_manifest, write_release_manifest
from tools.okx_f4_clean import publish, venue_catchup, venue_compat
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tools.okx_overnight.f_finish_f4_public import CycleReaders
from tools.okx_overnight.night_n2_release_data import bar_projection, create_index, metrics_projection


def _write_manifest(storage: Path, datasets: list[dict]) -> str:
    manifest = {
        'schema_version': 1,
        'status': 'pass',
        'environment_id': 'test',
        'created_at': '2026-12-08T00:00:00+00:00',
        'updated_at': '2026-12-08T00:00:00+00:00',
        'source_inventory_reference': 'inv',
        'git': {'commit': 'a' * 40, 'tag': 'v1'},
        'build': {'collector_image': 'x', 'python_base_image': 'x', 'python': '3.12', 'duckdb': '1.0', 'pyarrow': '15.0'},
        'storage': {
            'supported_loader_contract_versions': [VENUE_CONTRACT],
            'schema_migration_policy': 'additive',
            'incompatible_reader_policy': 'fail_closed',
        },
        'datasets': datasets,
    }
    write_release_manifest(storage, manifest)
    return hashlib.sha256((storage / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()


def _make_metrics_rows(inst: Instrument, stamps: list[int], *, oi_base: str = '100', ratio: str = '1.25') -> list[dict]:
    obs = stamps[-1] + 60_000
    native = []
    for ts in stamps:
        oi = normalize_open_interest([str(ts), '10', oi_base, '10000'], inst, period='5m', observed_ms=obs, source_sha256='a' * 64)
        oi['series_kind'] = 'open_interest'
        native.append(oi)
        for kind in ('account_long_short', 'top_account_long_short', 'top_position_long_short'):
            rt = normalize_ratio([str(ts), ratio], inst, kind=kind, period='5m', observed_ms=obs, source_sha256='b' * 64)
            rt['series_kind'] = kind
            native.append(rt)
    projected, _ = metrics_projection(native)
    return projected


def _metrics_getter(oi_by_sym: dict[str, str], stamps_by_sym: dict[str, list[int]]):
    def getter(url: str, timeout: float, max_bytes: int):
        if 'end=' in url:
            return json.dumps({'code': '0', 'data': []}).encode(), {'http_status': 200}
        sym = next(s for s in stamps_by_sym if f'instId={s}&' in url or url.endswith(f'instId={s}'))
        stamps = list(reversed(stamps_by_sym[sym]))
        if 'open-interest-history' in url:
            data = [[str(ts), '10', oi_by_sym[sym], '10000'] for ts in stamps]
        else:
            data = [[str(ts), '1.25'] for ts in stamps]
        return json.dumps({'code': '0', 'data': data}).encode(), {'http_status': 200}

    return getter


def _build_metrics_fixture(root: Path, base_ts: int) -> tuple[Path, str, str, dict]:
    storage = root / 'storage'
    snap_id = 'init-metrics'
    prefix = f'crypto/okx/metrics/dataset={METRICS_ID}/snapshot={snap_id}'
    snap_dir = storage / prefix
    snap_dir.mkdir(parents=True)
    db = create_index(snap_dir / 'index.sqlite')
    stamps = [base_ts + i * 5 * MINUTE for i in range(4)]
    for sid, sym in enumerate(sorted(venue_compat.ORIG_CORE5_SWAP), 1):
        base, quote, _ = sym.split('-')
        inst = Instrument(sym, 'SWAP', base, quote, None, None)
        rows = _make_metrics_rows(inst, stamps, oi_base='100')
        (snap_dir / sym).mkdir()
        rec = venue_compat._write_venue_shard(
            snap_dir, Path(sym) / 'part-00000000.parquet', rows,
            kind='metrics', amount_scale=24, expected_interval='5m',
            guard=lambda: None, charge=lambda *a: None,
        )
        db.execute(
            'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (sid, 'SWAP', sym, 'metrics', '5m', len(rows), stamps[0], stamps[-1],
             base, quote, None, 0, 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'),
        )
        db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (sid, f'{prefix}/{sym}/part-00000000.parquet', rec['sha256'], rec['bytes'], rec['rows'], rec['first_ms'], rec['last_ms']),
        )
        db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)', (sid, stamps[0], stamps[-1] + 5 * MINUTE, len(rows), len(rows), 0))
    db.commit()
    db.close()

    idx_path = snap_dir / 'index.sqlite'
    rel_doc = {
        'amount_scale': 24,
        'consumer_released': True,
        'contract': VENUE_CONTRACT,
        'dataset_id': METRICS_ID,
        'index': {'path': f'{prefix}/index.sqlite', 'sha256': sha(idx_path), 'bytes': idx_path.stat().st_size},
        'quality': {'cadence': 'NATIVE_5m_NO_FILL', 'rows': 20},
        'source_proof_verified': True,
        'status': 'ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
    }
    rel_raw = json.dumps(rel_doc, sort_keys=True, separators=(',', ':')).encode()
    (snap_dir / 'release.json').write_bytes(rel_raw)
    rel_sha = hashlib.sha256(rel_raw).hexdigest()
    m_sha = _write_manifest(storage, [{
        'dataset_id': METRICS_ID,
        'canonical_schema_version': '1',
        'partition_layout_version': '1',
        'supported_loader_contract_versions': [VENUE_CONTRACT],
        'source_report_reference': f'{prefix}/release.json',
        'release_index_reference': {'path': f'{prefix}/release.json', 'sha256': rel_sha},
    }])
    return storage, m_sha, rel_sha, rel_doc


def _build_daily_fixture(root: Path, day0: int) -> tuple[Path, str, str, dict]:
    storage = root / 'storage'
    snap_id = 'init-daily'
    prefix = f'crypto/okx/ohlcv/dataset={DAILY_ID}/snapshot={snap_id}'
    snap_dir = storage / prefix
    snap_dir.mkdir(parents=True)
    db = create_index(snap_dir / 'index.sqlite')
    specs = [
        (1, Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT', None, None)),
        (2, Instrument('SOL-USDT', 'SPOT', 'SOL', 'USDT', None, None)),
        (3, Instrument('DEAD-USDT', 'SPOT', 'DEAD', 'USDT', None, None)),
    ]
    for sid, inst in specs:
        rows = []
        for i in range(3):
            ts = day0 + i * DAY
            c = [str(ts), '10', '12', '9', '11', '5', '50', '550', '1']
            rows.append(bar_projection(normalize_candle(c, inst, interval='1Dutc', observed_ms=ts + DAY + 1000, source_sha256='a' * 64)))
        (snap_dir / inst.inst_id).mkdir()
        rec = venue_compat._write_venue_shard(
            snap_dir, Path(inst.inst_id) / 'part-00000000.parquet', rows,
            kind='bars', amount_scale=18, expected_interval='1Dutc',
            guard=lambda: None, charge=lambda *a: None,
        )
        db.execute(
            'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (sid, inst.inst_type, inst.inst_id, 'bars', '1Dutc', len(rows), rows[0]['time'], rows[-1]['time'],
             inst.base, inst.quote, None, 0, 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'),
        )
        db.execute(
            'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (sid, f'{prefix}/{inst.inst_id}/part-00000000.parquet', rec['sha256'], rec['bytes'], rec['rows'], rec['first_ms'], rec['last_ms']),
        )
        db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)', (sid, rows[0]['time'], rows[-1]['time'] + DAY, len(rows), len(rows), 0))
    db.commit()
    db.close()

    idx_path = snap_dir / 'index.sqlite'
    rel_doc = {
        'amount_scale': 18,
        'consumer_released': True,
        'contract': VENUE_CONTRACT,
        'dataset_id': DAILY_ID,
        'index': {'path': f'{prefix}/index.sqlite', 'sha256': sha(idx_path), 'bytes': idx_path.stat().st_size},
        'quality': {'cadence': 'NATIVE_1Dutc_NO_FILL', 'rows': 9},
        'source_proof_verified': True,
        'status': 'ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
    }
    rel_raw = json.dumps(rel_doc, sort_keys=True, separators=(',', ':')).encode()
    (snap_dir / 'release.json').write_bytes(rel_raw)
    rel_sha = hashlib.sha256(rel_raw).hexdigest()
    m_sha = _write_manifest(storage, [{
        'dataset_id': DAILY_ID,
        'canonical_schema_version': '1',
        'partition_layout_version': '1',
        'supported_loader_contract_versions': [VENUE_CONTRACT],
        'source_report_reference': f'{prefix}/release.json',
        'release_index_reference': {'path': f'{prefix}/release.json', 'sha256': rel_sha},
    }])
    return storage, m_sha, rel_sha, rel_doc


class OkxVenueCompatMetricsDailyTests(unittest.TestCase):
    def test_compat_venue_tasks_accepts_5_to_9_metrics_and_rejects_invalid(self):
        t0 = 1796000000000
        day0 = (t0 // DAY) * DAY - 2 * DAY
        base_recs = [
            {'dataset_id': OHLCV_ID, 'kind': 'minute', 'instrument': s, 'last_ms': t0, 'expiry_ms': None}
            for s in sorted(venue_compat.ORIG_CORE5_SWAP)
        ] + [
            {'dataset_id': DAILY_ID, 'kind': 'daily', 'instrument': f'S{i}-USDT-SWAP', 'last_ms': day0, 'expiry_ms': None}
            for i in range(531)
        ]
        # 5 metrics works
        m5 = [{'dataset_id': METRICS_ID, 'kind': 'open_interest', 'instrument': s, 'last_ms': t0, 'expiry_ms': None}
              for s in venue_compat.METRICS_TOP9[:5]]
        tasks5, _ = venue_compat.compat_venue_tasks(base_recs + m5, now_ms=t0 + 10 * MINUTE)
        self.assertEqual(len(tasks5), 5 + 5 + 531)

        # 9 metrics works
        m9 = [{'dataset_id': METRICS_ID, 'kind': 'open_interest', 'instrument': s, 'last_ms': t0, 'expiry_ms': None}
              for s in venue_compat.METRICS_TOP9]
        tasks9, _ = venue_compat.compat_venue_tasks(base_recs + m9, now_ms=t0 + 10 * MINUTE)
        self.assertEqual(len(tasks9), 5 + 9 + 531)

        # 10 metrics rejected
        m10 = m9 + [{'dataset_id': METRICS_ID, 'kind': 'open_interest', 'instrument': 'OP-USDT-SWAP', 'last_ms': t0, 'expiry_ms': None}]
        with self.assertRaisesRegex(Exception, 'F4_VENUE_COMPAT_COUNTS'):
            venue_compat.compat_venue_tasks(base_recs + m10, now_ms=t0 + 10 * MINUTE)

        # Unknown metrics symbol rejected
        mbad = m5 + [{'dataset_id': METRICS_ID, 'kind': 'open_interest', 'instrument': 'FOO-USDT-SWAP', 'last_ms': t0, 'expiry_ms': None}]
        with self.assertRaisesRegex(Exception, 'F4_VENUE_COMPAT_UNEXPECTED_METRICS'):
            venue_compat.compat_venue_tasks(base_recs + mbad, now_ms=t0 + 10 * MINUTE)

    def test_extend_metrics_5m_logs_overlap_revision_and_handles_gap(self):
        base_ts = 1796688000000  # exact 5m boundary
        last_ts = base_ts + 3 * 5 * MINUTE
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage, m_sha, rel_sha, rel_doc = _build_metrics_fixture(root, base_ts)
            cand_root = root / 'candidate'
            cand_root.mkdir()
            cycle_id = 'a' * 64
            new_prefix = f'crypto/okx/metrics/dataset={METRICS_ID}/snapshot=f4-{cycle_id}'

            # ETH: contiguous + minor overlap revision (oi_base changed 100 -> 100.5 on last_ts)
            eth_stamps = [last_ts, last_ts + 5 * MINUTE, last_ts + 10 * MINUTE]
            # BTC: 2-day retention gap before new bars
            btc_gap_start = last_ts + 2 * DAY
            btc_stamps = [btc_gap_start, btc_gap_start + 5 * MINUTE]
            getter = _metrics_getter(
                {'ETH-USDT-SWAP': '100.5', 'BTC-USDT-SWAP': '200'},
                {'ETH-USDT-SWAP': eth_stamps, 'BTC-USDT-SWAP': btc_stamps},
            )
            now_ms = btc_gap_start + 15 * MINUTE
            idx = TailIndex(
                storage, cand_root, dataset_id=METRICS_ID, snapshot_sha256=rel_sha,
                index=rel_doc['index'], prefix=new_prefix, guard=lambda: None, charge=lambda *a: None,
            )
            with CycleReaders(storage, manifest_sha256=m_sha, guard=lambda: None, charge=lambda *a: None) as readers:
                r_eth = venue_compat.extend_metrics_5m(
                    idx, storage=storage, manifest_sha=m_sha, readers=readers,
                    instrument_id='ETH-USDT-SWAP', now_ms=now_ms, pace=lambda: None,
                    shared=None, cycle_id=cycle_id, guard=lambda: None, getter=getter,
                )
                r_btc = venue_compat.extend_metrics_5m(
                    idx, storage=storage, manifest_sha=m_sha, readers=readers,
                    instrument_id='BTC-USDT-SWAP', now_ms=now_ms, pace=lambda: None,
                    shared=None, cycle_id=cycle_id, guard=lambda: None, getter=getter,
                )
            self.assertEqual(r_eth['new_rows'], 2)
            self.assertEqual(r_eth['gap_before_ms'], 0)
            self.assertEqual(len(r_eth['overlap_revisions']), 1)
            self.assertEqual(r_eth['overlap_revisions'][0]['field'], 'sum_open_interest')

            self.assertEqual(r_btc['new_rows'], 2)
            self.assertGreater(r_btc['gap_before_ms'], 0)
            self.assertEqual(r_btc['runs_inserted'], 1)

            receipt = idx.finish()
            new_rel = dict(rel_doc, index=receipt['index'], predecessor_sha256=rel_sha)
            new_rel_raw = json.dumps(new_rel, sort_keys=True).encode()
            (cand_root / new_prefix / 'release.json').write_bytes(new_rel_raw)
            shutil.copytree(cand_root / new_prefix, storage / new_prefix)
            cur_m = read_release_manifest(storage)
            cur_m['datasets'][0]['release_index_reference'] = {
                'path': f'{new_prefix}/release.json',
                'sha256': hashlib.sha256(new_rel_raw).hexdigest(),
            }
            write_release_manifest(storage, cur_m)

            reader = OKXFuturesMetrics5m(storage_root=storage)
            eth_cov = reader.coverage('ETH-USDT-SWAP')
            self.assertEqual(len(eth_cov['intervals']), 1)
            self.assertEqual(eth_cov['rows'], 6)
            eth_df = reader.load(
                'ETH-USDT-SWAP',
                start_date=dt.datetime.fromtimestamp(base_ts / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((eth_stamps[-1] + 5 * MINUTE) / 1000, tz=dt.timezone.utc).isoformat(),
                check_val=True,
            )
            self.assertEqual(len(eth_df), 6)
            self.assertTrue(eth_df['sum_taker_long_short_vol_ratio'].isna().all())

            btc_cov = reader.coverage('BTC-USDT-SWAP')
            self.assertEqual(len(btc_cov['intervals']), 2)
            self.assertEqual(btc_cov['source_disposition'], 'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS')
            self.assertTrue(all(iv['missing'] == 0 for iv in btc_cov['intervals']))

    def test_catchup_metrics_seeds_new_p3_symbols(self):
        base_ts = 1796688000000
        last_ts = base_ts + 3 * 5 * MINUTE
        new_stamps = [last_ts + 5 * MINUTE, last_ts + 10 * MINUTE]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage, _, _, _ = _build_metrics_fixture(root, base_ts)
            lock_file = root / 'state/run.lock'
            man_lock = root / 'state/manifest.lock'
            state_root = root / 'state'
            getter = _metrics_getter(
                {s: '50' for s in venue_compat.METRICS_TOP9},
                {s: new_stamps for s in venue_compat.METRICS_TOP9},
            )
            with patch.object(publish, 'MANIFEST_LOCK', man_lock), \
                 patch.object(publish, 'STATE_ROOT', state_root), \
                 patch('tools.okx_f4_clean.publish.n03_acl.grant_read', lambda *a, **kw: None):
                summary = venue_catchup.catchup_metrics(
                    storage=storage,
                    reader_storage=storage,
                    lock_path=lock_file,
                    state_root=state_root,
                    max_pages=2,
                    pace_seconds=0.0,
                    getter=getter,
                    run_probes=False,
                    now_ms=new_stamps[-1] + 15 * MINUTE,
                )
            self.assertEqual(summary['seeded_count'], 4)
            self.assertEqual(summary['updated_count'], 5)
            reader = OKXFuturesMetrics5m(storage_root=storage)
            self.assertEqual(set(reader.symbols()), set(venue_compat.METRICS_TOP9))
            xrp_df = reader.load(
                'XRP-USDT-SWAP',
                start_date=dt.datetime.fromtimestamp(new_stamps[0] / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((new_stamps[-1] + 5 * MINUTE) / 1000, tz=dt.timezone.utc).isoformat(),
                check_val=True,
            )
            self.assertEqual(len(xrp_df), 2)
            self.assertTrue(xrp_df['sum_taker_long_short_vol_ratio'].isna().all())

    def test_extend_daily_tail_multiday_and_51001_and_catchup_daily(self):
        day0 = 1795564800000  # 2026-11-25T00:00:00Z
        last_day = day0 + 2 * DAY  # 2026-11-27
        target_days = [last_day + i * DAY for i in range(0, 21)]  # last + 20 new days
        now_ms = target_days[-1] + DAY + 3600_000

        def fake_daily_getter(url: str, timeout: float, max_bytes: int):
            if 'instId=DEAD-USDT' in url:
                return json.dumps({'code': '51001', 'msg': 'Instrument ID does not exist', 'data': []}).encode(), {'http_status': 400}
            data = [
                [str(ts), '10', '12', '9', '11', '5', '50', '550', '1']
                for ts in reversed(target_days)
            ]
            return json.dumps({'code': '0', 'data': data}).encode(), {'http_status': 200}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage, _, _, _ = _build_daily_fixture(root, day0)
            lock_file = root / 'state/run.lock'
            man_lock = root / 'state/manifest.lock'
            state_root = root / 'state'
            with patch.object(publish, 'MANIFEST_LOCK', man_lock), \
                 patch.object(publish, 'STATE_ROOT', state_root), \
                 patch('tools.okx_f4_clean.publish.n03_acl.grant_read', lambda *a, **kw: None):
                summary = venue_catchup.catchup_daily(
                    storage=storage,
                    reader_storage=storage,
                    lock_path=lock_file,
                    state_root=state_root,
                    max_pages=2,
                    pace_seconds=0.0,
                    getter=fake_daily_getter,
                    run_probes=False,
                    now_ms=now_ms,
                )
            self.assertEqual(summary['updated_count'], 2)
            self.assertEqual(summary['skipped_delisted_count'], 1)
            self.assertEqual(summary['skipped_other_count'], 0)
            self.assertEqual(summary['total_new_rows'], 40)

            reader = OKXDailyMatrix(storage_root=storage)
            eth_df = reader.load(
                'close',
                symbols=['ETH-USDT-SWAP'],
                start_date=dt.datetime.fromtimestamp(day0 / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((target_days[-1] + DAY) / 1000, tz=dt.timezone.utc).isoformat(),
                check_val=True,
            )
            self.assertEqual(len(eth_df), 23)
            self.assertEqual(reader.coverage('ETH-USDT-SWAP')['intervals'][0]['missing'], 0)


if __name__ == '__main__':
    unittest.main()
