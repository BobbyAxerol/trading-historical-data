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
        from collectors.okx.catalog import QualificationError
        with tempfile.TemporaryDirectory() as tmp:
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


if __name__ == '__main__':
    unittest.main()
