"""Unit tests for clean F5 ETH-2025 6-group backfill catalog, checkpoint, floors, and CAS publish."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from storage_manifest import read_release_manifest, write_release_manifest
from tools.okx_f5_backfill import fetch, publish, runner, state


def _sample_f5_manifest(core_sha: str, deriv_sha: str, binance_sha: str) -> dict:
    return {
        'schema_version': 1,
        'status': 'pass',
        'environment_id': 'test',
        'created_at': '2026-11-01T00:00:00+00:00',
        'updated_at': '2026-12-01T05:00:00+00:00',
        'source_inventory_reference': 'inv.json',
        'git': {'commit': 'a' * 40, 'tag': 'v1'},
        'build': {'collector_image': 'img', 'python_base_image': 'py', 'python': '3.12', 'duckdb': '1.5.5', 'pyarrow': '20.0.0'},
        'storage': {
            'supported_loader_contract_versions': ['hmd-okx-books-v1', 'v1'],
            'schema_migration_policy': 'additive',
            'incompatible_reader_policy': 'fail_closed',
        },
        'datasets': [
            {
                'dataset_id': 'binance_daily_matrix',
                'canonical_schema_version': 'v1',
                'partition_layout_version': 'v1',
                'supported_loader_contract_versions': ['v1'],
                'source_report_reference': 'binance.json',
                'audit_sha256': binance_sha,
            },
            {
                'dataset_id': 'okx_orderbook_v1',
                'canonical_schema_version': 'okx-native-i64-v1',
                'partition_layout_version': 'okx-core-day-v1',
                'supported_loader_contract_versions': ['hmd-okx-books-v1'],
                'source_report_reference': 'crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z/policy.json',
                'canonical_components': ['crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z'],
                'release_index_reference': {
                    'path': 'crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z/bundle.json',
                    'sha256': core_sha,
                },
            },
            {
                'dataset_id': 'okx_eth_coin_derivatives_v1',
                'canonical_schema_version': 'okx.native_messages.numeric.v1',
                'partition_layout_version': 'immutable-chain-member-index-v1',
                'supported_loader_contract_versions': ['hmd-okx-books-v1'],
                'source_report_reference': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/indexes/qualification.json',
                'canonical_components': ['crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z'],
                'release_index_reference': {
                    'path': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/indexes/bundle.json',
                    'sha256': deriv_sha,
                },
            },
        ],
    }


class CleanF5BackfillTests(unittest.TestCase):
    def test_catalog_query_params_all_six_groups(self):
        self.assertEqual(len(state.GROUPS), 6)
        qs = {g.name: fetch.catalog_query(g, '2025-01-01') for g in state.GROUPS}
        self.assertEqual(qs['ETH-USDT']['instType'], 'SPOT')
        self.assertEqual(qs['ETH-USDT']['instIdList'], 'ETH-USDT')
        self.assertEqual(qs['ETH-USD-SWAP']['instType'], 'SWAP')
        self.assertEqual(qs['ETH-USD-SWAP']['instFamilyList'], 'ETH-USD')
        self.assertEqual(qs['ETH-USDT-SWAP']['instFamilyList'], 'ETH-USDT')
        self.assertEqual(qs['ETH-USD-futureschain']['instType'], 'FUTURES')
        self.assertEqual(qs['ETH-USD-optionchain']['instType'], 'OPTION')

    def test_checkpoint_idempotent_and_resume_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / 'checkpoint.sqlite'
            days = runner.date_range('2025-01-01', '2025-01-02')
            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, days)
                state.ensure_day_items(conn, days)
                cnt = conn.execute('SELECT count(*) FROM backfill_items').fetchone()[0]
                self.assertEqual(cnt, 12)
                state.update_item(
                    conn, '2025-01-01', 'BETH-ETH', status='NORMALIZED',
                    raw_bytes=100, parquet_bytes=200, rows=50, wall_sec=1.5, cpu_sec=0.9,
                )
                row = conn.execute("SELECT status, rows FROM backfill_items WHERE day='2025-01-01' AND group_name='BETH-ETH'").fetchone()
                self.assertEqual((row['status'], row['rows']), ('NORMALIZED', 50))

    def test_host_floor_refuses_low_disk_before_download(self):
        from types import SimpleNamespace
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
            low_vfs = SimpleNamespace(f_bavail=1024, f_frsize=4096, f_favail=200_000)
            with patch('tools.okx_f4_clean.state.os.statvfs', return_value=low_vfs):
                with self.assertRaisesRegex(QualificationError, 'F4_CLEAN_(STORAGE_DISK_FLOOR|ROOT_DISK_FLOOR|INODE_FLOOR|MEM_FLOOR)'):
                    state.check_host_floors(storage=Path(tmp), min_mem=1)

    def test_additive_f5_cas_preserves_2026_core_default_and_binance(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            scratch = t / 'scratch'
            lock_file = t / 'state/locks/manifest__storage_release.lock'

            core26_rel = 'crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z/bundle.json'
            core25_rel = 'crypto/okx/orderbook_l400/version=v1/snapshot=f5-2025-test/bundle.json'
            deriv26_rel = 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/indexes/bundle.json'
            deriv25_rel = 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-test/indexes/bundle.json'

            for rel in (core26_rel, core25_rel, deriv26_rel, deriv25_rel):
                p = storage / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(json.dumps({'contract_version': 'hmd-okx-books-v1', 'rel': rel}), encoding='utf-8')

            core26_sha = hashlib.sha256((storage / core26_rel).read_bytes()).hexdigest()
            core25_sha = hashlib.sha256((storage / core25_rel).read_bytes()).hexdigest()
            deriv26_sha = hashlib.sha256((storage / deriv26_rel).read_bytes()).hexdigest()
            deriv25_sha = hashlib.sha256((storage / deriv25_rel).read_bytes()).hexdigest()

            write_release_manifest(storage, _sample_f5_manifest(core26_sha, deriv26_sha, 'c' * 64))
            staged = [
                {
                    'dataset_id': 'okx_orderbook_v1',
                    'prefix': 'crypto/okx/orderbook_l400/version=v1/snapshot=f5-2025-test',
                    'bundle_ref': {'path': core25_rel, 'sha256': core25_sha},
                    'advance_default': False,
                },
                {
                    'dataset_id': 'okx_eth_coin_derivatives_v1',
                    'prefix': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-test',
                    'bundle_ref': {'path': deriv25_rel, 'sha256': deriv25_sha},
                    'advance_default': True,
                },
            ]
            with patch.object(publish, 'MANIFEST_LOCK', lock_file), \
                 patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None):
                res = publish.merge_f5_manifest_cas(storage, staged=staged, scratch_root=scratch, stamp='2026-12-01T06:00:00+00:00')

            merged = read_release_manifest(storage)
            ds = {d['dataset_id']: d for d in merged['datasets']}
            self.assertEqual(ds['binance_daily_matrix']['audit_sha256'], 'c' * 64)
            # okx_orderbook_v1 preserves 2026 default while adding snapshot catalog with 2025!
            self.assertEqual(ds['okx_orderbook_v1']['release_index_reference']['sha256'], core26_sha)
            self.assertIn('snapshot_catalog_reference', ds['okx_orderbook_v1'])
            # okx_eth_coin_derivatives_v1 advances combined default bundle
            self.assertEqual(ds['okx_eth_coin_derivatives_v1']['release_index_reference']['sha256'], deriv25_sha)
            self.assertEqual(len(res['published']), 2)

    def test_f5_numeric_handles_scientific_notation_exact(self):
        from collectors.okx.numeric_archive import ArchiveError
        from tools.okx_f5_backfill import worker
        self.assertEqual(worker.f5_numeric('4.4e-05', 'i64'), 44000)
        self.assertEqual(worker.f5_numeric('0.9999', 'i64'), 999900000)
        self.assertEqual(worker.f5_numeric('1e-9', 'i64'), 1)
        with self.assertRaises(ArchiveError):
            worker.f5_numeric('1e-10', 'i64')
        with self.assertRaises(ArchiveError):
            worker.f5_numeric('-0.1', 'i64')

    def test_f5_messages_allows_clean_eof_without_newline_and_blocks_oversized(self):
        import io, tarfile, gzip
        from collectors.okx.numeric_archive import ArchiveError, MIB
        from tools.okx_f5_backfill import worker

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'BETH-ETH-L2orderbook-400lv-2025-01-01.tar.gz'
            payload = (
                b'{"instId":"BETH-ETH","action":"snapshot","ts":"1735689600000","bids":[],"asks":[]}\n'
                b'{"instId":"BETH-ETH","action":"update","ts":"1735689601000","bids":[],"asks":[]}'
            )
            with gzip.open(p, 'wb') as gz:
                with tarfile.open(fileobj=gz, mode='w') as tf:
                    info = tarfile.TarInfo('BETH-ETH-L2orderbook-400lv-2025-01-01.data')
                    info.size = len(payload)
                    tf.addfile(info, io.BytesIO(payload))
            item = {'day': '2025-01-01', 'product': 'BETH-ETH', 'inst_type': 'SPOT'}
            rows = list(worker.f5_messages(p, item, {'expanded': 0, 'expanded_cap': 10 * MIB}))
            self.assertEqual(len(rows), 2)
            self.assertFalse(rows[1][3].endswith(b'\n'))

            # Oversized line without newline must still fail closed.
            big_p = Path(tmp) / 'big.tar.gz'
            big_payload = b'x' * (4 * MIB + 16)
            with gzip.open(big_p, 'wb') as gz:
                with tarfile.open(fileobj=gz, mode='w') as tf:
                    info = tarfile.TarInfo('BETH-ETH-L2orderbook-400lv-2025-01-01.data')
                    info.size = len(big_payload)
                    tf.addfile(info, io.BytesIO(big_payload))
            with self.assertRaises(ArchiveError):
                list(worker.f5_messages(big_p, item, {'expanded': 0, 'expanded_cap': 16 * MIB}))

    def test_bounded_snapshot_member_audit_collapses_group_snapshots(self):
        from collectors.okx import derivative_fastpath
        from tools.okx_f5_backfill import worker
        from collectors.okx import derivative_batch

        prev_ev = derivative_batch.BookEvidence
        derivative_batch.BookEvidence = derivative_fastpath.FastBookEvidence
        try:
            item = {
                'product': 'ETH-USD-optionchain',
                'day': '2025-01-01',
                'inst_type': 'OPTION',
                'raw_sha256': 'a' * 64,
                'raw_bytes': 123,
            }
            audit = worker.BoundedSnapshotMemberAudit(item)
            inst = 'ETH-USD-250103-3300-C'
            bids = [(100000000, 1000000000, 1)]
            asks = [(200000000, 1000000000, 1)]
            g0 = [(0, i, inst, 0, 1735689600000 + i * 100, bids, asks) for i in range(60)]
            g1 = [(0, 60 + i, inst, 0, 1735689610000 + i * 100, bids, asks) for i in range(40)]
            audit.accept(g0, 0)
            audit.accept(g1, 1)
            audit.finish_member()
            m = audit.members[inst]
            self.assertEqual(m['status'], 'PASS')
            self.assertEqual(m['rows'], 100)
            self.assertEqual(m['metrics']['snapshots'], 100)
            self.assertEqual(m['groups'], [0, 1])
            self.assertEqual(len(m['snapshots']), 2)
            self.assertEqual([s['group'] for s in m['snapshots']], [0, 1])
        finally:
            derivative_batch.BookEvidence = prev_ev

    def test_core30_fastpath_matches_standard_digest(self):
        import gzip, hashlib, io, tarfile
        from collectors.okx import core30, numeric_archive as num_mod
        from tools.okx_f5_backfill import worker

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            raw_p = t / 'BETH-ETH-L2orderbook-400lv-2025-01-01.tar.gz'
            payload = (
                b'{"instId":"BETH-ETH","action":"snapshot","ts":"1735689605000","bids":[["1.0","2.5","1"]],"asks":[["1.1","3.0","1"]]}\n'
                b'{"instId":"BETH-ETH","action":"update","ts":"1735689606000","bids":[],"asks":[]}\n'
                b'{"instId":"BETH-ETH","action":"update","ts":"1735689607000","bids":[["0.9999","4.4e-05","1"]],"asks":[]}'
            )
            with gzip.open(raw_p, 'wb') as gz:
                with tarfile.open(fileobj=gz, mode='w') as tf:
                    info = tarfile.TarInfo('BETH-ETH-L2orderbook-400lv-2025-01-01.data')
                    info.size = len(payload)
                    tf.addfile(info, io.BytesIO(payload))
            raw_bytes = raw_p.read_bytes()
            raw_sha = hashlib.sha256(raw_bytes).hexdigest()
            receipt = {
                'day': '2025-01-01',
                'product': 'BETH-ETH',
                'inst_type': 'SPOT',
                'raw_path': str(raw_p),
                'raw_bytes': len(raw_bytes),
                'raw_sha256': raw_sha,
            }

            # Standard core30 parse + BookEvidence (with f5_numeric/f5_messages)
            prev_num, prev_msg, prev_cmsg = num_mod.numeric, num_mod.messages, core30.messages
            std_dir = t / 'std'
            try:
                num_mod.numeric = worker.f5_numeric
                num_mod.messages = worker.f5_messages
                core30.messages = worker.f5_messages
                std_item = worker._item_from_receipt(receipt)
                std_res = core30.normalize(raw_p, std_item, std_dir, {'expanded': 0, 'expanded_cap': 10 * worker.MIB}, lambda: None)
            finally:
                num_mod.numeric, num_mod.messages, core30.messages = prev_num, prev_msg, prev_cmsg

            # Fastpath normalize_item
            norm_root = t / 'norm'
            try:
                with patch('tools.okx_f5_backfill.worker.check_host_floors', lambda **k: None):
                    summary = worker.normalize_item(receipt, norm_root=norm_root, container_storage=t)
            finally:
                num_mod.numeric, num_mod.messages, core30.messages = prev_num, prev_msg, prev_cmsg

            fast_res = json.loads((Path(summary['norm_dir']) / 'result.json').read_text(encoding='utf-8'))
            self.assertEqual(fast_res['rows'], std_res['rows'])
            self.assertEqual(fast_res['row_groups'], std_res['row_groups'])
            self.assertEqual(fast_res['snapshots'], std_res['snapshots'])
            self.assertEqual(fast_res['diagnostics']['metrics'], std_res['diagnostics']['metrics'])

    def test_contiguous_core_runs_splits_gaps(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, ['2025-01-01', '2025-01-02', '2025-01-04', '2026-11-30'])
                for day, st in [('2025-01-01', 'PUBLISHED'), ('2025-01-02', 'NORMALIZED'), ('2026-11-30', 'NORMALIZED')]:
                    for grp in state.CORE_GROUPS:
                        ndir = t / 'norm' / grp / day
                        ndir.mkdir(parents=True, exist_ok=True)
                        (ndir / 'messages.parquet').write_bytes(b'PAR1')
                        (ndir / 'result.json').write_text('{}', encoding='utf-8')
                        state.update_item(conn, day, grp, status=st, norm_dir=str(ndir))
                # Leave 2025-01-04 incomplete (only 3 of 4 core groups normalized)
                for grp in state.CORE_GROUPS[:3]:
                    ndir = t / 'norm' / grp / '2025-01-04'
                    ndir.mkdir(parents=True, exist_ok=True)
                    (ndir / 'messages.parquet').write_bytes(b'PAR1')
                    (ndir / 'result.json').write_text('{}', encoding='utf-8')
                    state.update_item(conn, '2025-01-04', grp, status='NORMALIZED', norm_dir=str(ndir))
                self.assertEqual(
                    publish._contiguous_core_runs(conn),
                    [['2025-01-01', '2025-01-02'], ['2026-11-30']],
                )

    def test_runner_quarantines_upstream_archive_error_and_continues(self):
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            raw_root = t / 'raw'
            latest_path = t / 'latest.json'
            lock_path = t / 'run.lock'

            def fake_fetch(group, day):
                p = raw_root / group.name / day
                p.mkdir(parents=True, exist_ok=True)
                (p / 'raw-receipt.json').write_text('{}', encoding='utf-8')
                return {'raw_path': str(p / 'raw.tar.gz'), 'raw_bytes': 10, 'raw_sha256': 'a' * 64}

            long_tb = 'Traceback (most recent call last):\n' + ('  File "x.py", line 1, in f\n' * 15) + 'collectors.okx.numeric_archive.ArchiveError: empty archive or missing initial snapshot'
            norm_calls = []
            def fake_norm(receipt_path, *, day, group_name):
                norm_calls.append((day, group_name))
                if group_name == 'ETH-USDT':
                    raise QualificationError(f'F5_DOCKER_FAILED:{group_name}:{day}:rc=1,exit=1,oom=False,err={long_tb}')
                return {
                    'norm_dir': str(t / 'norm' / group_name / day),
                    'parquet_bytes': 123,
                    'rows': 5,
                    'wall_sec': 1.0,
                    'cpu_sec': 0.9,
                    'peak_rss_kib': 1000,
                }

            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'LOCK_PATH', lock_path), \
                 patch.object(runner, 'RAW_ROOT', raw_root), \
                 patch.object(runner, 'LATEST_PATH', latest_path), \
                 patch.object(runner, 'checkpoint_session', lambda: state.checkpoint_session(db_path)), \
                 patch.object(runner, 'check_host_floors', lambda **kw: {'storage_free_bytes': 500 * state.GIB}), \
                 patch.object(runner, 'fetch_raw_archive', side_effect=fake_fetch), \
                 patch.object(runner, 'run_docker_normalize', side_effect=fake_norm), \
                 patch.object(runner, 'publish_backfill', lambda conn, **kw: {'status': 'PUBLISHED'}):
                out = runner.run_backfill(start_date='2025-01-03', end_date='2025-01-03', run_probes=False)

            self.assertEqual(out['status'], 'COMPLETE')
            self.assertEqual(len(norm_calls), len(state.GROUPS))
            statuses = {i['group_name']: i['status'] for i in out['items']}
            self.assertEqual(statuses['ETH-USDT'], 'QUARANTINED')
            for g in state.GROUPS:
                if g.name != 'ETH-USDT':
                    self.assertEqual(statuses[g.name], 'NORMALIZED')

    def test_run_f5_reader_probes_uses_midday_core_window(self):
        import datetime as dt
        captured_cfgs = []
        class FakeProc:
            returncode = 0
            stdout = '{"core_2025":{"BETH-ETH":1},"core_2026":{"ETH-USDT":1},"deriv":{}}\n'
            stderr = ''
        def fake_run(cmd, **kw):
            captured_cfgs.append(json.loads(cmd[-2]))
            return FakeProc()

        with patch('tools.okx_f5_backfill.publish.subprocess.run', side_effect=fake_run):
            out = publish.run_f5_reader_probes(
                core_snapshot_id='c' * 64,
                core_sample_day='2025-01-09',
                deriv_snapshot_id=None,
                deriv_samples={},
            )
        self.assertEqual(len(out), 3)
        s_ms = int(dt.datetime(2025, 1, 9, tzinfo=dt.timezone.utc).timestamp() * 1000)
        self.assertEqual(captured_cfgs[0]['core_sample_ms'], [s_ms + 12 * 3600_000, s_ms + 13 * 3600_000])

    def test_run_docker_normalize_default_has_no_host_queue_timeout(self):
        import inspect
        self.assertIsNone(inspect.signature(runner.run_docker_normalize).parameters['timeout_s'].default)

    def test_runner_quarantines_missing_historical_catalog_file_and_continues(self):
        import datetime as dt
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            raw_root = t / 'raw'
            latest_path = t / 'latest.json'
            lock_path = t / 'run.lock'

            def fake_fetch(group, day):
                if group.name == 'ETH-USD-optionchain':
                    raise QualificationError(f'F5_CATALOG_FILE_COUNT:{group.name}:{day}:0')
                p = raw_root / group.name / day
                p.mkdir(parents=True, exist_ok=True)
                (p / 'raw-receipt.json').write_text('{}', encoding='utf-8')
                return {'raw_path': str(p / 'raw.tar.gz'), 'raw_bytes': 10, 'raw_sha256': 'a' * 64}

            def fake_norm(receipt_path, *, day, group_name):
                return {'norm_dir': str(t / 'norm' / group_name / day), 'parquet_bytes': 123, 'rows': 5, 'wall_sec': 1.0, 'cpu_sec': 0.9, 'peak_rss_kib': 1000}

            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'LOCK_PATH', lock_path), \
                 patch.object(runner, 'RAW_ROOT', raw_root), \
                 patch.object(runner, 'LATEST_PATH', latest_path), \
                 patch.object(runner, 'checkpoint_session', lambda: state.checkpoint_session(db_path)), \
                 patch.object(runner, 'check_host_floors', lambda **kw: {'storage_free_bytes': 500 * state.GIB}), \
                 patch.object(runner, 'fetch_raw_archive', side_effect=fake_fetch), \
                 patch.object(runner, 'run_docker_normalize', side_effect=fake_norm), \
                 patch.object(runner, 'publish_backfill', lambda conn, **kw: {'status': 'PUBLISHED'}):
                out = runner.run_backfill(start_date='2025-01-19', end_date='2025-01-19', run_probes=False)
                self.assertEqual(out['status'], 'COMPLETE')
                statuses = {i['group_name']: i['status'] for i in out['items']}
                self.assertEqual(statuses['ETH-USD-optionchain'], 'QUARANTINED')
                self.assertEqual(statuses['ETH-USD-futureschain'], 'NORMALIZED')

                # Recent T-1 day must still raise so eth-archive can handle ARCHIVE_NOT_PUBLISHED_YET cleanly.
                recent_day = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)).isoformat()
                with self.assertRaisesRegex(QualificationError, 'F5_CATALOG_FILE_COUNT:ETH-USD-optionchain'):
                    runner.run_backfill(start_date=recent_day, end_date=recent_day, run_probes=False)

    def test_stage_deriv_snapshot_respects_latest_catalog_snapshot_when_default_frozen(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            publish_root = t / 'publish'
            db_path = t / 'cp.sqlite'
            norm_root = t / 'normalized'

            def _write_seg(snap: str, day_str: str, start_ms: int) -> dict:
                rel = f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/ETH-USD-futureschain-{day_str}.json'
                p = storage / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                doc = {
                    'day': day_str,
                    'family': 'ETH-USD-futureschain',
                    'start_ms': start_ms,
                    'end_ms': start_ms + 86_400_000,
                    'part': {'path': rel, 'bytes': 10, 'sha256': 'a' * 64},
                    'members': {'ETH-USD-250307': {'status': 'PASS', 'first_ms': start_ms, 'last_ms': start_ms + 1000, 'rows': 2}},
                }
                p.write_text(json.dumps(doc), encoding='utf-8')
                return {'path': rel, 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}

            s04_ref = _write_seg('f5-2025-old', '2025-03-04', 1741046400000)
            s05_ref = _write_seg('f5-2025-cat', '2025-03-05', 1741132800000)

            def _write_snap_indexes(snap: str, refs: list[dict]) -> dict:
                base = storage / f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes'
                base.mkdir(parents=True, exist_ok=True)
                qual_p = base / 'qualification.json'
                qual_p.write_text(json.dumps({'qualified_days': refs}), encoding='utf-8')
                bundle_p = base / 'bundle.json'
                bundle_p.write_text(
                    json.dumps({
                        'contract_version': 'hmd-okx-books-v1',
                        'qualification_reference': {
                            'path': f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/qualification.json',
                            'sha256': hashlib.sha256(qual_p.read_bytes()).hexdigest(),
                        },
                        'instruments': {'ETH-USD-250307': {'segments': refs}},
                    }),
                    encoding='utf-8',
                )
                return {
                    'path': f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/bundle.json',
                    'sha256': hashlib.sha256(bundle_p.read_bytes()).hexdigest(),
                }

            def_ref = _write_snap_indexes('f5-2025-old', [s04_ref])
            _write_snap_indexes('f5-2025-cat', [s04_ref, s05_ref])
            cat_p = storage / 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-cat/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl'
            cat_p.write_text('{}\n', encoding='utf-8')

            manifest = _sample_f5_manifest('b' * 64, def_ref['sha256'], 'c' * 64)
            deriv_entry = next(d for d in manifest['datasets'] if d['dataset_id'] == 'okx_eth_coin_derivatives_v1')
            deriv_entry['release_index_reference'] = def_ref
            deriv_entry['snapshot_catalog_reference'] = {
                'path': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-cat/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl',
                'sha256': hashlib.sha256(cat_p.read_bytes()).hexdigest(),
                'bytes': cat_p.stat().st_size,
                'entries': 1,
                'format': 'hmd-okx-snapshot-catalog-jsonl-v1',
            }
            write_release_manifest(storage, manifest)

            def _seed_norm(day_str: str, start_ms: int) -> Path:
                ndir = norm_root / 'ETH-USD-futureschain' / day_str
                ndir.mkdir(parents=True, exist_ok=True)
                pq = ndir / 'i64-zstd6.parquet'
                pq.write_bytes(b'PAR1testbytes' + day_str.encode('utf-8'))
                qdoc = {
                    'status': publish.DAY_PASS,
                    'logical_readback': 'PASS_REHASHED_ALL_NUMERIC_GROUPS',
                    'day': day_str,
                    'family': 'ETH-USD-futureschain',
                    'start_ms': start_ms,
                    'end_ms': start_ms + 86_400_000,
                    'part': {'path': 'i64-zstd6.parquet', 'bytes': pq.stat().st_size, 'sha256': hashlib.sha256(pq.read_bytes()).hexdigest()},
                    'members': {'ETH-USD-250307': {'status': 'PASS', 'first_ms': start_ms, 'last_ms': start_ms + 1000, 'rows': 2}},
                }
                (ndir / 'qualified.json').write_text(json.dumps(qdoc), encoding='utf-8')
                return ndir

            ndir04 = _seed_norm('2025-03-04', 1741046400000)
            ndir05 = _seed_norm('2025-03-05', 1741132800000)

            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, ['2025-03-04', '2025-03-05', '2025-03-06'])
                state.update_item(conn, '2025-03-04', 'ETH-USD-futureschain', status='PUBLISHED', norm_dir=str(ndir04))
                state.update_item(conn, '2025-03-05', 'ETH-USD-futureschain', status='NORMALIZED', norm_dir=str(ndir05))

                with patch.object(publish, 'PUBLISH_ROOT', publish_root), \
                     patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None), \
                     patch('tools.okx_f5_backfill.publish._grant_tree_acl', lambda *a, **kw: None):
                    self.assertIsNone(publish.stage_deriv_snapshot(conn, snap_id='f5-noop', storage=storage, norm_root=norm_root))
                    self.assertFalse((publish_root / 'deriv-f5-noop').exists())

                    ndir06 = _seed_norm('2025-03-06', 1741219200000)
                    state.update_item(conn, '2025-03-06', 'ETH-USD-futureschain', status='NORMALIZED', norm_dir=str(ndir06))
                    staged = publish.stage_deriv_snapshot(conn, snap_id='f5-add06', storage=storage, norm_root=norm_root)

                self.assertIsNotNone(staged)
                self.assertEqual(staged['new_days'], ['ETH-USD-futureschain:2025-03-06'])
                staged_bundle = json.loads((storage / staged['bundle_ref']['path']).read_text(encoding='utf-8'))
                staged_qual = json.loads((storage / staged_bundle['qualification_reference']['path']).read_text(encoding='utf-8'))
                self.assertEqual(len(staged_qual['qualified_days']), 3)
                self.assertEqual(len(staged_bundle['instruments']['ETH-USD-250307']['segments']), 3)

    def test_run_backfill_skips_publish_for_already_published_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            raw_root = t / 'raw'
            latest_path = t / 'latest.json'
            lock_path = t / 'run.lock'

            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, ['2025-01-08', '2025-01-09'])
                for day in ('2025-01-08', '2025-01-09'):
                    for g in state.GROUPS:
                        state.update_item(conn, day, g.name, status='PUBLISHED')

            def fake_fetch(group, day):
                p = raw_root / group.name / day
                p.mkdir(parents=True, exist_ok=True)
                (p / 'raw-receipt.json').write_text('{}', encoding='utf-8')
                return {'raw_path': str(p / 'raw.tar.gz'), 'raw_bytes': 10, 'raw_sha256': 'a' * 64}

            def fake_norm(receipt_path, *, day, group_name):
                return {'norm_dir': str(t / 'norm' / group_name / day), 'parquet_bytes': 123, 'rows': 5, 'wall_sec': 1.0, 'cpu_sec': 0.9, 'peak_rss_kib': 1000}

            publish_calls = []

            def fake_publish(conn, **kw):
                pending_norm = conn.execute("SELECT DISTINCT day FROM backfill_items WHERE status='NORMALIZED' ORDER BY day").fetchall()
                publish_calls.append([r['day'] for r in pending_norm])
                for r in pending_norm:
                    conn.execute("UPDATE backfill_items SET status='PUBLISHED' WHERE day=?", (r['day'],))
                return {'status': 'F5_PUBLISHED_AND_VERIFIED'}

            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'LOCK_PATH', lock_path), \
                 patch.object(runner, 'RAW_ROOT', raw_root), \
                 patch.object(runner, 'LATEST_PATH', latest_path), \
                 patch.object(runner, 'checkpoint_session', lambda: state.checkpoint_session(db_path)), \
                 patch.object(runner, 'check_host_floors', lambda **kw: {'storage_free_bytes': 500 * state.GIB}), \
                 patch.object(runner, 'fetch_raw_archive', side_effect=fake_fetch), \
                 patch.object(runner, 'run_docker_normalize', side_effect=fake_norm), \
                 patch.object(runner, 'publish_backfill', side_effect=fake_publish):
                out = runner.run_backfill(start_date='2025-01-08', end_date='2025-01-10', publish_each_day=True, run_probes=False)

            self.assertEqual(out['status'], 'COMPLETE')
            self.assertEqual(publish_calls, [['2025-01-10']])

    def test_merge_f5_manifest_cas_acquires_f4_lock_before_manifest_lock_on_physical_storage(self):
        from contextlib import contextmanager
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            scratch = t / 'scratch'
            f4_lock = t / 'f4_run.lock'
            manifest_lock = t / 'manifest.lock'

            core26_rel = 'crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z/bundle.json'
            core25_rel = 'crypto/okx/orderbook_l400/version=v1/snapshot=f5-2025-test/bundle.json'
            deriv26_rel = 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/indexes/bundle.json'
            for rel in (core26_rel, core25_rel, deriv26_rel):
                p = storage / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(json.dumps({'contract_version': 'hmd-okx-books-v1', 'rel': rel}), encoding='utf-8')

            core26_sha = hashlib.sha256((storage / core26_rel).read_bytes()).hexdigest()
            core25_sha = hashlib.sha256((storage / core25_rel).read_bytes()).hexdigest()
            deriv26_sha = hashlib.sha256((storage / deriv26_rel).read_bytes()).hexdigest()
            write_release_manifest(storage, _sample_f5_manifest(core26_sha, deriv26_sha, 'c' * 64))

            staged = [{
                'dataset_id': 'okx_orderbook_v1',
                'prefix': 'crypto/okx/orderbook_l400/version=v1/snapshot=f5-2025-test',
                'bundle_ref': {'path': core25_rel, 'sha256': core25_sha},
                'advance_default': False,
            }]
            lock_order = []

            @contextmanager
            def _rec_lock(path, **kw):
                lock_order.append(Path(path))
                yield 1

            with patch.object(publish, 'PHYSICAL_STORAGE', storage), \
                 patch.object(publish, 'F4_RUN_LOCK_PATH', f4_lock), \
                 patch.object(publish, 'MANIFEST_LOCK', manifest_lock), \
                 patch.object(publish, 'exclusive_lock', side_effect=_rec_lock), \
                 patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None):
                publish.merge_f5_manifest_cas(storage, staged=staged, scratch_root=scratch, stamp='2026-12-10T08:30:00+00:00')

            self.assertEqual(lock_order, [f4_lock, manifest_lock])

    def _deriv_test_helpers(self, t: Path):
        storage = t / 'storage'
        norm_root = t / 'normalized'

        def write_seg(snap: str, day_str: str, start_ms: int, instruments: list[str]) -> dict:
            rel = f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/ETH-USD-futureschain-{day_str}.json'
            p = storage / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            doc = {
                'day': day_str,
                'family': 'ETH-USD-futureschain',
                'start_ms': start_ms,
                'end_ms': start_ms + 86_400_000,
                'part': {'path': rel, 'bytes': 10, 'sha256': 'a' * 64},
                'members': {
                    inst: {'status': 'PASS', 'first_ms': start_ms, 'last_ms': start_ms + 1000, 'rows': 2}
                    for inst in instruments
                },
            }
            p.write_text(json.dumps(doc), encoding='utf-8')
            return {'path': rel, 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}

        def write_snap_indexes(snap: str, qual_refs: list[dict], inst_map: dict[str, list[dict]]) -> dict:
            base = storage / f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes'
            base.mkdir(parents=True, exist_ok=True)
            qual_p = base / 'qualification.json'
            qual_p.write_text(json.dumps({'qualified_days': qual_refs}), encoding='utf-8')
            bundle_p = base / 'bundle.json'
            bundle_p.write_text(
                json.dumps({
                    'contract_version': 'hmd-okx-books-v1',
                    'qualification_reference': {
                        'path': f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/qualification.json',
                        'sha256': hashlib.sha256(qual_p.read_bytes()).hexdigest(),
                    },
                    'instruments': {inst: {'segments': refs} for inst, refs in inst_map.items()},
                }),
                encoding='utf-8',
            )
            return {
                'path': f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap}/indexes/bundle.json',
                'sha256': hashlib.sha256(bundle_p.read_bytes()).hexdigest(),
            }

        def seed_norm(day_str: str, start_ms: int, inst: str) -> Path:
            ndir = norm_root / 'ETH-USD-futureschain' / day_str
            ndir.mkdir(parents=True, exist_ok=True)
            pq = ndir / 'i64-zstd6.parquet'
            pq.write_bytes(b'PAR1testbytes' + day_str.encode('utf-8'))
            qdoc = {
                'status': publish.DAY_PASS,
                'logical_readback': 'PASS_REHASHED_ALL_NUMERIC_GROUPS',
                'day': day_str,
                'family': 'ETH-USD-futureschain',
                'start_ms': start_ms,
                'end_ms': start_ms + 86_400_000,
                'part': {'path': 'i64-zstd6.parquet', 'bytes': pq.stat().st_size, 'sha256': hashlib.sha256(pq.read_bytes()).hexdigest()},
                'members': {inst: {'status': 'PASS', 'first_ms': start_ms, 'last_ms': start_ms + 1000, 'rows': 2}},
            }
            (ndir / 'qualified.json').write_text(json.dumps(qdoc), encoding='utf-8')
            return ndir

        return storage, norm_root, write_seg, write_snap_indexes, seed_norm

    def test_stage_deriv_snapshot_rolls_to_fresh_window_when_active_bundle_exceeds_max_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage, norm_root, write_seg, write_snap_indexes, seed_norm = self._deriv_test_helpers(t)
            publish_root = t / 'publish'
            db_path = t / 'cp.sqlite'

            heavy_insts = [f'ETH-USD-250328-{1000 + i * 50}-C' for i in range(15)]
            heavy_2026 = [f'ETH-USD-261030-{2000 + i * 50}-C' for i in range(15)]
            s04_ref = write_seg('f5-2025-def', '2025-03-04', 1741046400000, ['ETH-USD-250307'])
            s26_ref = write_seg('f5-2025-def', '2026-10-05', 1791158400000, heavy_2026)
            s05_ref = write_seg('f5-2025-w1', '2025-03-05', 1741132800000, heavy_insts)

            def_ref = write_snap_indexes(
                'f5-2025-def',
                [s04_ref, s26_ref],
                {'ETH-USD-250307': [s04_ref], **{inst: [s26_ref] for inst in heavy_2026}},
            )
            w1_inst_map = {'ETH-USD-250307': [s04_ref], **{inst: [s05_ref] for inst in heavy_insts}}
            write_snap_indexes('f5-2025-w1', [s04_ref, s05_ref], w1_inst_map)
            cat_p = storage / 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-w1/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl'
            cat_p.write_text('{}\n', encoding='utf-8')

            manifest = _sample_f5_manifest('b' * 64, def_ref['sha256'], 'c' * 64)
            deriv_entry = next(d for d in manifest['datasets'] if d['dataset_id'] == 'okx_eth_coin_derivatives_v1')
            deriv_entry['release_index_reference'] = def_ref
            deriv_entry['snapshot_catalog_reference'] = {
                'path': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-w1/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl',
                'sha256': hashlib.sha256(cat_p.read_bytes()).hexdigest(),
                'bytes': cat_p.stat().st_size,
                'entries': 1,
                'format': 'hmd-okx-snapshot-catalog-jsonl-v1',
            }
            write_release_manifest(storage, manifest)

            ndir06 = seed_norm('2025-03-06', 1741219200000, 'ETH-USD-250627')
            ndir07 = seed_norm('2025-03-07', 1741305600000, 'ETH-USD-250627')

            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, ['2025-03-04', '2025-03-05', '2025-03-06', '2025-03-07'])
                state.update_item(conn, '2025-03-04', 'ETH-USD-futureschain', status='PUBLISHED')
                state.update_item(conn, '2025-03-05', 'ETH-USD-futureschain', status='PUBLISHED')
                state.update_item(conn, '2025-03-06', 'ETH-USD-futureschain', status='NORMALIZED', norm_dir=str(ndir06))

                with patch.object(publish, 'PUBLISH_ROOT', publish_root), \
                     patch.object(publish, 'MAX_BUNDLE_BYTES', 2500), \
                     patch.object(publish, 'READER_MAX_BUNDLE_BYTES', 65536), \
                     patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None), \
                     patch('tools.okx_f5_backfill.publish._grant_tree_acl', lambda *a, **kw: None):
                    st1 = publish.stage_deriv_snapshot(conn, snap_id='f5-w2-d1', storage=storage, norm_root=norm_root)

                self.assertIsNotNone(st1)
                self.assertFalse(st1['advance_default'])
                self.assertLessEqual(st1['bundle_bytes'], 2500)
                b1 = json.loads((storage / st1['bundle_ref']['path']).read_text(encoding='utf-8'))
                q1 = json.loads((storage / b1['qualification_reference']['path']).read_text(encoding='utf-8'))
                self.assertEqual(list(b1['instruments'].keys()), ['ETH-USD-250627'])
                self.assertEqual(len(b1['instruments']['ETH-USD-250627']['segments']), 1)
                self.assertEqual(q1['scope'], 'F5_ETH_DERIVATIVES_2025_WINDOW')
                self.assertEqual(len(q1['qualified_days']), 1)

                # Advance catalog reference to Window 2 Day 1 and add 2025-03-07 -> should accumulate Window 2 only.
                cat2 = storage / 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-w2-d1/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl'
                cat2.write_text('{}\n', encoding='utf-8')
                deriv_entry['snapshot_catalog_reference'] = {
                    'path': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-w2-d1/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl',
                    'sha256': hashlib.sha256(cat2.read_bytes()).hexdigest(),
                    'bytes': cat2.stat().st_size,
                    'entries': 2,
                    'format': 'hmd-okx-snapshot-catalog-jsonl-v1',
                }
                write_release_manifest(storage, manifest)
                state.update_item(conn, '2025-03-06', 'ETH-USD-futureschain', status='PUBLISHED')
                state.update_item(conn, '2025-03-07', 'ETH-USD-futureschain', status='NORMALIZED', norm_dir=str(ndir07))

                with patch.object(publish, 'PUBLISH_ROOT', publish_root), \
                     patch.object(publish, 'MAX_BUNDLE_BYTES', 2500), \
                     patch.object(publish, 'READER_MAX_BUNDLE_BYTES', 65536), \
                     patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None), \
                     patch('tools.okx_f5_backfill.publish._grant_tree_acl', lambda *a, **kw: None):
                    st2 = publish.stage_deriv_snapshot(conn, snap_id='f5-w2-d2', storage=storage, norm_root=norm_root)

                self.assertIsNotNone(st2)
                self.assertFalse(st2['advance_default'])
                b2 = json.loads((storage / st2['bundle_ref']['path']).read_text(encoding='utf-8'))
                q2 = json.loads((storage / b2['qualification_reference']['path']).read_text(encoding='utf-8'))
                self.assertEqual(list(b2['instruments'].keys()), ['ETH-USD-250627'])
                self.assertEqual(len(b2['instruments']['ETH-USD-250627']['segments']), 2)
                self.assertEqual(len(q2['qualified_days']), 2)

    def test_stage_deriv_snapshot_ignores_unreadable_oversized_latest_catalog_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage, norm_root, write_seg, write_snap_indexes, seed_norm = self._deriv_test_helpers(t)
            publish_root = t / 'publish'
            db_path = t / 'cp.sqlite'

            many_insts = [f'ETH-USD-250425-{1000 + i * 50}-C' for i in range(25)]
            s04_ref = write_seg('f5-2025-def', '2025-03-04', 1741046400000, ['ETH-USD-250307'])
            s26_ref = write_seg('f5-2025-def', '2026-10-05', 1791158400000, ['ETH-USD-261009'])
            s05_ref = write_seg('f5-2025-over', '2025-04-21', 1745193600000, many_insts)

            def_ref = write_snap_indexes(
                'f5-2025-def',
                [s04_ref, s26_ref],
                {'ETH-USD-250307': [s04_ref], 'ETH-USD-261009': [s26_ref]},
            )
            over_ref = write_snap_indexes(
                'f5-2025-over',
                [s04_ref, s05_ref],
                {'ETH-USD-250307': [s04_ref], **{inst: [s05_ref] for inst in many_insts}},
            )
            over_size = (storage / over_ref['path']).stat().st_size
            cat_p = storage / 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-over/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl'
            cat_p.write_text('{}\n', encoding='utf-8')

            manifest = _sample_f5_manifest('b' * 64, def_ref['sha256'], 'c' * 64)
            deriv_entry = next(d for d in manifest['datasets'] if d['dataset_id'] == 'okx_eth_coin_derivatives_v1')
            deriv_entry['release_index_reference'] = def_ref
            deriv_entry['snapshot_catalog_reference'] = {
                'path': 'crypto/okx/eth_coin_derivatives/version=v1/snapshot=f5-2025-over/indexes/snapshots-okx_eth_coin_derivatives_v1.jsonl',
                'sha256': hashlib.sha256(cat_p.read_bytes()).hexdigest(),
                'bytes': cat_p.stat().st_size,
                'entries': 1,
                'format': 'hmd-okx-snapshot-catalog-jsonl-v1',
            }
            write_release_manifest(storage, manifest)

            ndir22 = seed_norm('2025-04-22', 1745280000000, 'ETH-USD-250627')
            with state.checkpoint_session(db_path) as conn:
                state.ensure_day_items(conn, ['2025-03-04', '2025-04-21', '2025-04-22'])
                state.update_item(conn, '2025-03-04', 'ETH-USD-futureschain', status='PUBLISHED')
                state.update_item(conn, '2025-04-21', 'ETH-USD-futureschain', status='PUBLISHED')
                state.update_item(conn, '2025-04-22', 'ETH-USD-futureschain', status='NORMALIZED', norm_dir=str(ndir22))

                reader_cap = over_size - 10
                with patch.object(publish, 'PUBLISH_ROOT', publish_root), \
                     patch.object(publish, 'MAX_BUNDLE_BYTES', 2000), \
                     patch.object(publish, 'READER_MAX_BUNDLE_BYTES', reader_cap), \
                     patch('tools.okx_f5_backfill.publish.n03_acl.grant_read', lambda *a, **kw: None), \
                     patch('tools.okx_f5_backfill.publish._grant_tree_acl', lambda *a, **kw: None):
                    st = publish.stage_deriv_snapshot(conn, snap_id='f5-recover', storage=storage, norm_root=norm_root)

                self.assertIsNotNone(st)
                self.assertFalse(st['advance_default'])
                self.assertEqual(st['new_days'], ['ETH-USD-futureschain:2025-04-22'])
                self.assertLess(st['bundle_bytes'], reader_cap)
                b_rec = json.loads((storage / st['bundle_ref']['path']).read_text(encoding='utf-8'))
                self.assertEqual(list(b_rec['instruments'].keys()), ['ETH-USD-250627'])

    def _seed_reclaim_case(self, t: Path, conn, *, day: str, group_name: str, status: str = 'PUBLISHED', hardlink: bool = True):
        raw_root = t / 'raw'
        norm_root = t / 'normalized'
        storage = t / 'storage'
        spec = state.GROUP_MAP[group_name]

        rdir = raw_root / group_name / day
        rdir.mkdir(parents=True, exist_ok=True)
        raw_p = rdir / f'{group_name}-L2orderbook-400lv-{day}.tar.gz'
        raw_p.write_bytes(f'fake-gzip-tar-{group_name}-{day}'.encode('utf-8'))
        raw_bytes = raw_p.stat().st_size
        raw_sha = hashlib.sha256(raw_p.read_bytes()).hexdigest()
        receipt = {
            'status': 'RAW_VERIFIED_RETAINED',
            'day': day,
            'product': group_name,
            'dataset_id': spec.dataset_id,
            'raw_path': str(raw_p),
            'raw_bytes': raw_bytes,
            'raw_sha256': raw_sha,
        }
        (rdir / 'raw-receipt.json').write_text(json.dumps(receipt), encoding='utf-8')

        ndir = norm_root / group_name / day
        ndir.mkdir(parents=True, exist_ok=True)
        pq_name = 'messages.parquet' if spec.family_kind == 'core30' else 'i64-zstd6.parquet'
        pq_p = ndir / pq_name
        pq_p.write_bytes(f'PAR1-{group_name}-{day}'.encode('utf-8'))
        pq_bytes = pq_p.stat().st_size
        pq_sha = hashlib.sha256(pq_p.read_bytes()).hexdigest()

        if hardlink:
            canon = storage / 'canonical' / group_name / day / pq_name
            canon.parent.mkdir(parents=True, exist_ok=True)
            canon.unlink(missing_ok=True)
            import os
            os.link(pq_p, canon)

        if spec.family_kind == 'core30':
            (ndir / 'result.json').write_text(json.dumps({
                'logical_readback': 'PASS',
                'gzip_eof_crc': 'PASS',
                'raw': {'raw_sha256': raw_sha, 'raw_bytes': raw_bytes},
                'part': {'path': str(pq_p), 'bytes': pq_bytes, 'sha256': pq_sha},
            }), encoding='utf-8')
        else:
            (ndir / 'qualified.json').write_text(json.dumps({
                'status': publish.DAY_PASS,
                'logical_readback': 'PASS_REHASHED_ALL_NUMERIC_GROUPS',
                'gzip_eof_crc': 'PASS',
                'raw': {'raw_sha256': raw_sha, 'raw_bytes': raw_bytes},
                'part': {'path': pq_name, 'bytes': pq_bytes, 'sha256': pq_sha},
            }), encoding='utf-8')

        (ndir / 'worker-summary.json').write_text(json.dumps({
            'status': 'NORMALIZED_VERIFIED',
            'raw_sha256': raw_sha,
            'raw_bytes': raw_bytes,
            'parquet_sha256': pq_sha,
            'parquet_bytes': pq_bytes,
        }), encoding='utf-8')

        state.ensure_day_items(conn, [day])
        state.update_item(
            conn, day, group_name, status=status,
            raw_path=str(raw_p), raw_bytes=raw_bytes, raw_sha256=raw_sha,
            norm_dir=str(ndir), parquet_bytes=pq_bytes, rows=10,
        )
        return raw_p, pq_p

    def test_reclaim_verified_published_raw_unlinks_archive_and_preserves_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            raw_root = t / 'raw'
            db_path = t / 'cp.sqlite'
            write_release_manifest(storage, _sample_f5_manifest('a' * 64, 'b' * 64, 'c' * 64))

            with state.checkpoint_session(db_path) as conn:
                core_raw, core_pq = self._seed_reclaim_case(t, conn, day='2025-05-14', group_name='BETH-ETH', status='PUBLISHED')
                deriv_raw, deriv_pq = self._seed_reclaim_case(t, conn, day='2025-05-14', group_name='ETH-USD-futureschain', status='PUBLISHED')
                norm_raw, _ = self._seed_reclaim_case(t, conn, day='2025-05-15', group_name='ETH-USDT', status='NORMALIZED')

                dry = publish.reclaim_verified_published_raw(conn, storage=storage, raw_root=raw_root, dry_run=True)
                expected_bytes = core_raw.stat().st_size + deriv_raw.stat().st_size
                self.assertEqual(dry['reclaimed_files'], 2)
                self.assertEqual(dry['reclaimed_bytes'], expected_bytes)
                self.assertTrue(core_raw.exists() and deriv_raw.exists() and norm_raw.exists())

                res = publish.reclaim_verified_published_raw(conn, storage=storage, raw_root=raw_root, dry_run=False)
                self.assertEqual(res['reclaimed_files'], 2)
                self.assertEqual(res['reclaimed_bytes'], expected_bytes)
                self.assertEqual(res['skipped'], [])
                self.assertFalse(core_raw.exists())
                self.assertFalse(deriv_raw.exists())
                self.assertTrue(norm_raw.exists())
                self.assertTrue((core_raw.parent / 'raw-receipt.json').is_file())
                self.assertTrue((core_raw.parent / 'raw-reclaimed.json').is_file())
                self.assertTrue((deriv_raw.parent / 'raw-receipt.json').is_file())
                self.assertTrue((deriv_raw.parent / 'raw-reclaimed.json').is_file())
                self.assertTrue(core_pq.is_file() and deriv_pq.is_file())

                # Re-running is idempotent and counts markers as already_reclaimed.
                res2 = publish.reclaim_verified_published_raw(conn, storage=storage, raw_root=raw_root, dry_run=False)
                self.assertEqual(res2['reclaimed_files'], 0)
                self.assertEqual(res2['already_reclaimed'], 2)

    def test_reclaim_verified_published_raw_refuses_unverified_or_non_published(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            raw_root = t / 'raw'
            db_path = t / 'cp.sqlite'
            write_release_manifest(storage, _sample_f5_manifest('a' * 64, 'b' * 64, 'c' * 64))

            with state.checkpoint_session(db_path) as conn:
                # 1. Missing hardlink into storage (st_nlink == 1)
                raw_nolink, _ = self._seed_reclaim_case(t, conn, day='2025-05-10', group_name='BETH-ETH', hardlink=False)
                # 2. Corrupted/tampered Parquet (sha mismatch)
                raw_badpq, bad_pq = self._seed_reclaim_case(t, conn, day='2025-05-11', group_name='ETH-USDT', hardlink=True)
                bad_pq.write_bytes(b'CORRUPTED' + b'!' * (bad_pq.stat().st_size - 9))
                # 3. Receipt raw_sha256 mismatch
                raw_badsha, _ = self._seed_reclaim_case(t, conn, day='2025-05-12', group_name='ETH-USD-futureschain', hardlink=True)
                rec_p = raw_badsha.parent / 'raw-receipt.json'
                rec_doc = json.loads(rec_p.read_text(encoding='utf-8'))
                rec_doc['raw_sha256'] = '0' * 64
                rec_p.write_text(json.dumps(rec_doc), encoding='utf-8')
                # 4. Quarantined / Non-published item must never be touched
                raw_quar, _ = self._seed_reclaim_case(t, conn, day='2025-05-13', group_name='ETH-USD-optionchain', status='QUARANTINED', hardlink=False)

                res = publish.reclaim_verified_published_raw(conn, storage=storage, raw_root=raw_root, verify_parquet_sha=True)
                self.assertEqual(res['reclaimed_files'], 0)
                reasons = {x['day']: x['reason'] for x in res['skipped']}
                self.assertEqual(reasons['2025-05-10'], 'parquet_not_hardlinked_to_storage')
                self.assertEqual(reasons['2025-05-11'], 'parquet_sha256_mismatch')
                self.assertEqual(reasons['2025-05-12'], 'receipt_or_size_mismatch')
                self.assertTrue(all(p.is_file() for p in (raw_nolink, raw_badpq, raw_badsha, raw_quar)))

    def test_run_docker_normalize_builds_valid_slot2_argv(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            norm_root = t / 'normalized'
            state_root = t / 'state'
            summary_dir = norm_root / 'ETH-USD-futureschain' / '2025-05-15'
            summary_dir.mkdir(parents=True, exist_ok=True)
            (summary_dir / 'worker-summary.json').write_text(json.dumps({'status': 'NORMALIZED_VERIFIED'}), encoding='utf-8')
            calls = []

            class FakeProc:
                def __init__(self, rc=0, stdout='', stderr=''):
                    self.returncode = rc
                    self.stdout = stdout
                    self.stderr = stderr

            def fake_run(cmd, **kw):
                calls.append(cmd)
                if len(calls) == 2:
                    return FakeProc(0, stdout=json.dumps([{'State': {'ExitCode': 0, 'Status': 'exited', 'OOMKilled': False}, 'RestartCount': 0}]))
                return FakeProc(0)

            with patch.object(runner, 'NORM_ROOT', norm_root), \
                 patch.object(runner, 'STATE_ROOT', state_root), \
                 patch('tools.okx_f5_backfill.runner.subprocess.run', side_effect=fake_run):
                res = runner.run_docker_normalize(t / 'receipt.json', day='2025-05-15', group_name='ETH-USD-futureschain')

            self.assertEqual(res['status'], 'NORMALIZED_VERIFIED')
            argv = calls[0]
            self.assertEqual(argv[:4], [runner.PRIMUS_BUILD, '--wait', '--', 'sudo'])
            self.assertEqual(argv[argv.index('--cgroup-parent') + 1], runner.PRIMUS_BUILD_SLICE)

    def test_runner_waits_and_retries_on_transient_mem_floor_without_marking_failed(self):
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            raw_root = t / 'raw'
            latest_path = t / 'latest.json'
            lock_path = t / 'run.lock'

            def fake_fetch(group, day):
                p = raw_root / group.name / day
                p.mkdir(parents=True, exist_ok=True)
                (p / 'raw-receipt.json').write_text('{}', encoding='utf-8')
                return {'raw_path': str(p / 'raw.tar.gz'), 'raw_bytes': 10, 'raw_sha256': 'a' * 64}

            attempts = {'ETH-USD-futureschain': 0}
            def fake_norm(receipt_path, *, day, group_name):
                if group_name == 'ETH-USD-futureschain':
                    attempts[group_name] += 1
                    if attempts[group_name] == 1:
                        raise QualificationError(
                            'F5_DOCKER_FAILED:ETH-USD-futureschain:2025-05-15:rc=1,exit=1,oom=False,'
                            'err=collectors.okx.catalog.QualificationError: F4_CLEAN_MEM_FLOOR:2128134144'
                        )
                return {
                    'norm_dir': str(t / 'norm' / group_name / day),
                    'parquet_bytes': 123, 'rows': 5, 'wall_sec': 1.0, 'cpu_sec': 0.9, 'peak_rss_kib': 1000,
                }

            retry_floor_calls = {'n': 0}
            def fake_floors(**kw):
                if kw.get('min_mem') == runner.MEM_RETRY_MIN_BYTES:
                    retry_floor_calls['n'] += 1
                    if retry_floor_calls['n'] == 1:
                        raise QualificationError('F4_CLEAN_MEM_FLOOR:2128134144')
                return {'storage_free_bytes': 500 * state.GIB}

            sleeps = []
            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'LOCK_PATH', lock_path), \
                 patch.object(runner, 'RAW_ROOT', raw_root), \
                 patch.object(runner, 'LATEST_PATH', latest_path), \
                 patch.object(runner, 'MEM_RETRY_POLL_SEC', 0.0), \
                 patch('tools.okx_f5_backfill.runner.time.sleep', side_effect=lambda s: sleeps.append(s)), \
                 patch.object(runner, 'checkpoint_session', lambda: state.checkpoint_session(db_path)), \
                 patch.object(runner, 'check_host_floors', side_effect=fake_floors), \
                 patch.object(runner, 'fetch_raw_archive', side_effect=fake_fetch), \
                 patch.object(runner, 'run_docker_normalize', side_effect=fake_norm), \
                 patch.object(runner, 'publish_backfill', lambda conn, **kw: {'status': 'IDLE_NOTHING_TO_PUBLISH'}):
                out = runner.run_backfill(start_date='2025-05-15', end_date='2025-05-15', run_probes=False)

            self.assertEqual(out['status'], 'COMPLETE')
            self.assertEqual(attempts['ETH-USD-futureschain'], 2)
            self.assertGreaterEqual(len(sleeps), 1)
            statuses = {i['group_name']: i['status'] for i in out['items']}
            self.assertEqual(statuses['ETH-USD-futureschain'], 'NORMALIZED')

    def test_runner_stops_immediately_on_disk_floor_without_retrying(self):
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            db_path = t / 'cp.sqlite'
            raw_root = t / 'raw'
            latest_path = t / 'latest.json'
            lock_path = t / 'run.lock'
            sleeps = []
            norm_calls = []

            def fake_floors(**kw):
                if kw.get('min_mem') == 1:
                    return {'storage_free_bytes': 100}
                raise QualificationError('F4_CLEAN_STORAGE_DISK_FLOOR:100')

            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'LOCK_PATH', lock_path), \
                 patch.object(runner, 'RAW_ROOT', raw_root), \
                 patch.object(runner, 'LATEST_PATH', latest_path), \
                 patch('tools.okx_f5_backfill.runner.time.sleep', side_effect=lambda s: sleeps.append(s)), \
                 patch.object(runner, 'checkpoint_session', lambda: state.checkpoint_session(db_path)), \
                 patch.object(runner, 'check_host_floors', side_effect=fake_floors), \
                 patch.object(runner, 'run_docker_normalize', side_effect=lambda *a, **kw: norm_calls.append(a)), \
                 patch.object(runner, 'publish_backfill', lambda conn, **kw: {'status': 'IDLE_NOTHING_TO_PUBLISH'}):
                out = runner.run_backfill(start_date='2025-05-15', end_date='2025-05-15', run_probes=False)

            self.assertEqual(out['status'], 'STOPPED_FLOOR')
            self.assertIn('F4_CLEAN_STORAGE_DISK_FLOOR', out['stopped_reason'])
            self.assertEqual(sleeps, [])
            self.assertEqual(norm_calls, [])


if __name__ == '__main__':
    unittest.main()
