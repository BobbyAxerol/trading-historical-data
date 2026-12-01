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


if __name__ == '__main__':
    unittest.main()
