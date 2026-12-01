"""Unit tests for clean F4 state, CAS manifest merge, alerts, and systemd units."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from storage_manifest import read_release_manifest, write_release_manifest
from tools.okx_f4_clean import alerts, publish, state, systemd_install


def _sample_manifest(binance_sha: str, okx_sha: str, *, updated_at: str) -> dict:
    return {
        'schema_version': 1,
        'status': 'pass',
        'environment_id': 'test',
        'created_at': '2026-11-01T00:00:00+00:00',
        'updated_at': updated_at,
        'source_inventory_reference': 'inv.json',
        'git': {'commit': 'a' * 40, 'tag': 'v1'},
        'build': {'collector_image': 'img', 'python_base_image': 'py', 'python': '3.12', 'duckdb': '1.5.5', 'pyarrow': '20.0.0'},
        'storage': {
            'supported_loader_contract_versions': ['hmd-okx-venue-consumer-v1', 'v1'],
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
                'dataset_id': 'okx_ohlcv_1m_v1',
                'canonical_schema_version': 'v1',
                'partition_layout_version': 'v1',
                'supported_loader_contract_versions': ['hmd-okx-venue-consumer-v1'],
                'source_report_reference': 'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=old/release.json',
                'release_index_reference': {
                    'path': 'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=old/release.json',
                    'sha256': okx_sha,
                },
            },
        ],
    }


class CleanF4Tests(unittest.TestCase):
    def test_systemd_unit_render(self):
        for mode in ('venue', 'eth-rest', 'eth-archive'):
            svc = systemd_install.render_service(mode)
            tmr = systemd_install.render_timer(mode)
            self.assertIn('/usr/local/bin/primus-build --wait --', svc)
            self.assertIn(f'--mode {mode}', svc)
            self.assertIn('Restart=no', svc)
            self.assertIn(f'Unit=primus-hmd-okx-f4-{mode}.service', tmr)

    def test_host_floors_pass_and_refuse_low_mem(self):
        from collectors.okx.catalog import QualificationError
        floors = state.check_host_floors(min_mem=1)
        self.assertGreater(floors['storage_free_bytes'], state.STORAGE_FREE_FLOOR)
        with tempfile.TemporaryDirectory() as tmp:
            with patch('tools.okx_f4_clean.state.mem_available_bytes', return_value=512 * 1024**2):
                with self.assertRaisesRegex(QualificationError, 'F4_CLEAN_(STORAGE_DISK_FLOOR|MEM_FLOOR)'):
                    state.check_host_floors(storage=Path(tmp), min_mem=4 * state.GIB)
        with patch('tools.okx_f4_clean.state.mem_available_bytes', return_value=512 * 1024**2):
            with self.assertRaisesRegex(QualificationError, 'F4_CLEAN_MEM_FLOOR'):
                state.check_host_floors(min_mem=4 * state.GIB)

    def test_heartbeat_and_alert_receipt_no_secret_leak(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            hb_path = t / 'heartbeat.json'
            secret = t / 'webhook'
            secret.write_text('https://discord.com/api/webhooks/123456/secret-token-xyz\n', encoding='utf-8')
            beat = alerts.write_heartbeat(
                mode='venue', phase='PUBLISHED', cycle='a' * 64, manifest_sha256='b' * 64,
                observed_ms=1796100000000, last_progress_ms=1796100000000, heartbeat_path=hb_path,
            )
            self.assertTrue(hb_path.is_file())
            sent = []
            with patch('tools.okx_f4_clean.alerts.send_discord_message', side_effect=lambda u, c: sent.append((u, c))):
                receipt = alerts.send_alert(beat, reason='COMMISSIONING_TEST', detail='test', secret_path=secret, receipt_dir=t)
            self.assertEqual(receipt['status'], 'DELIVERED')
            self.assertNotIn('secret-token-xyz', json.dumps(receipt))
            self.assertEqual(len(sent), 1)
            self.assertNotIn('secret-token-xyz', sent[0][1])

    def test_cas_preserves_concurrent_binance_audit_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            lock_file = t / 'state/locks/manifest__storage_release.lock'
            scratch = t / 'scratch'
            storage.mkdir(parents=True)

            old_okx_rel = 'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=old/release.json'
            new_okx_rel = 'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=new/release.json'
            for rel in (old_okx_rel, new_okx_rel):
                p = storage / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(json.dumps({'contract': 'hmd-okx-venue-consumer-v1', 'rel': rel}), encoding='utf-8')
            old_okx_sha = hashlib.sha256((storage / old_okx_rel).read_bytes()).hexdigest()
            new_okx_sha = hashlib.sha256((storage / new_okx_rel).read_bytes()).hexdigest()

            # Simulate Binance updating audit_sha256 (plus float coverage ratio) concurrently before CAS lock acquisition!
            concurrent_binance_sha = 'c' * 64
            manifest_doc = _sample_manifest(concurrent_binance_sha, old_okx_sha, updated_at='2026-12-01T01:13:13+00:00')
            manifest_doc['datasets'][0]['coverage_ratio'] = 0.995
            write_release_manifest(storage, manifest_doc)

            with patch.object(publish, 'MANIFEST_LOCK', lock_file), \
                 patch('tools.okx_f4_clean.publish.n03_acl.grant_read', lambda *a, **kw: None):
                res = publish.merge_manifest_cas(
                    storage,
                    expected_okx_refs={'okx_ohlcv_1m_v1': old_okx_sha},
                    catalog_changes=[{'dataset_id': 'okx_ohlcv_1m_v1', 'next_reference': {'path': new_okx_rel, 'sha256': new_okx_sha}}],
                    scratch_root=scratch,
                    stamp='2026-12-01T05:20:00+00:00',
                )
            merged = read_release_manifest(storage)
            ds_map = {d['dataset_id']: d for d in merged['datasets']}
            self.assertEqual(ds_map['binance_daily_matrix']['audit_sha256'], concurrent_binance_sha)
            self.assertEqual(ds_map['okx_ohlcv_1m_v1']['release_index_reference']['sha256'], new_okx_sha)
            self.assertEqual(res['changed_datasets'], ['okx_ohlcv_1m_v1'])

    def test_anchor_canary_and_cycle_ledger_admission(self):
        from tools.okx_overnight import n04_budget as daily
        from tools.okx_overnight.f_finish_f4_ongoing import Admission, CycleLedger
        from tools.okx_overnight.f_finish_f4_pauses import Registry

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            ledger_path = t / 'ledger.sqlite'
            cert_path = t / 'certificate.json'
            now_ms = 1796100000000
            cycle_id = 'd' * 64
            manifest_sha = hashlib.sha256((state.STORAGE / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            with state.shared_ledger_session(ledger_path, now_ms=now_ms) as sh:
                with patch('collectors.okx.client.public_get', return_value=(b'{"code":"0","data":[{"ts":"1796100000000"}]}', {'http_status': 200})):
                    anch = state.anchor_clean_canary(sh, cycle_id=cycle_id, now_ms=now_ms)
                self.assertEqual(anch['status'], 'ANCHORED')
                cert = state.issue_certificate(
                    sh, storage=state.STORAGE, cert_path=cert_path,
                    canary_cycle_sha=cycle_id, manifest_sha256=manifest_sha, now_ms=now_ms + 1,
                )
                pauses = Registry(sh, activation=state.ACTIVATION, scope=state.SCOPE)
                adm = Admission(sh, pauses, frozen=cert, authenticate=lambda c, *, now_ms, phase: None, now_ms=now_ms + 2)
                limits = daily.costs(cpu_millis=60000, read_bytes=1024**2, output_bytes=1024**2, wall_millis=120000)
                work = adm.reserve_work(cycle=cycle_id, limits=limits, now_ms=now_ms + 2)
                cl = CycleLedger(adm, work, clock_ms=lambda: now_ms + 3)
                self.assertEqual(cl.work.token, work.token)
                sh.settle(work.token, actual=daily.costs(cpu_millis=100, read_bytes=1, output_bytes=1, wall_millis=10), growth_bytes=0, now_ms=now_ms + 12)

    def test_publish_cycle_idle_eth_archive_shape(self):
        with tempfile.TemporaryDirectory() as tmp:
            pub = publish.publish_cycle(dict(
                status='F4_CLEAN_CYCLE_COMPLETE',
                mode='eth-archive',
                cycle='e' * 64,
                cycle_dir=tmp,
                manifest_sha256='f' * 64,
                venue=[],
                core={'status': 'IDLE', 'changes': []},
                liquidity={'status': 'IDLE', 'new_rows': 0},
            ), run_probes=False)
            self.assertEqual(pub['status'], 'IDLE_NO_CHANGES_TO_PUBLISH')

    def test_borrow_core_request_clamped_under_300_hourly_rows(self):
        from tools.okx_f4_clean import worker
        profile = {
            'kind': 'borrow',
            'identity': 'USDT',
            'rate_role': 'public_borrow_apr',
            'native_rate_basis': 'hourly',
            'product_scope': 'vip_loan_history',
            'start_ms': 1788660000000,
            'last_event_ms': 1794416400000,
            'end_ms': 1794418200000,
        }
        req = worker._bounded_core_request(profile, now_ms=1796103500000, trade_hint=None)
        self.assertIsNotNone(req)
        self.assertLessEqual(req.end_ms - req.start_ms, 10 * worker.DAY)
        self.assertGreater(req.end_ms, profile['end_ms'])


if __name__ == '__main__':
    unittest.main()
