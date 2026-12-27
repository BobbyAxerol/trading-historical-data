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
        for mode in ('venue', 'eth-rest', 'eth-archive', 'catchup'):
            svc = systemd_install.render_service(mode)
            tmr = systemd_install.render_timer(mode)
            if mode == 'eth-archive':
                self.assertNotIn('/usr/local/bin/primus-build2 --wait --', svc)
                self.assertIn('TimeoutStartSec=21600', svc)
                self.assertIn('--mode eth-archive', svc)
                self.assertIn('12:00:00 UTC', tmr)
            elif mode == 'catchup':
                self.assertIn('/usr/local/bin/primus-build2 --wait --', svc)
                self.assertIn('TimeoutStartSec=7200', svc)
                self.assertIn('--mode venue --catchup-cycles 8', svc)
                self.assertIn('--mode eth-rest --catchup-cycles 8', svc)
            else:
                self.assertIn('/usr/local/bin/primus-build2 --wait --', svc)
                self.assertIn(f'--mode {mode}', svc)
            self.assertIn('Slice=primus-build2.slice', svc)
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

    def test_eth_archive_delegates_to_t_minus_1_backfill(self):
        from contextlib import contextmanager
        from datetime import datetime, timedelta, timezone
        from tools.okx_f4_clean import runner

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            (storage / '_primus_metadata').mkdir(parents=True)
            (storage / '_primus_metadata/release_manifest.json').write_bytes(b'{"schema_version":1}')
            cert = t / 'cert.json'
            cert.write_text('{}', encoding='utf-8')
            arch_state = t / 'archive_state.json'
            lock_path = t / 'run.lock'

            @contextmanager
            def fake_ledger(*a, **kw):
                class Dummy:
                    def report(self, **kw2):
                        return {'caps': {'requests': 3000}, 'charged': {'requests': 12, 'response_bytes': 2048}}
                yield Dummy()

            calls = []
            def fake_run_backfill(**kw):
                calls.append(kw)
                d = kw['start_date']
                return {
                    'status': 'PASS',
                    'items': [{'day': d}],
                    'stopped_reason': None,
                    'day_publications': [{'day': d, 'publication': {'core_days': [d], 'deriv_new_days': [d]}}],
                }

            expected_day = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'check_host_floors', lambda: {'storage_free_bytes': 1}), \
                 patch.object(runner, 'STORAGE', storage), \
                 patch.object(runner, 'CERT_PATH', cert), \
                 patch.object(runner, 'RUN_LOCK_PATH', lock_path), \
                 patch.object(runner, 'ARCHIVE_STATE_PATH', arch_state), \
                 patch.object(runner, 'shared_ledger_session', fake_ledger), \
                 patch.object(runner, 'write_heartbeat', lambda **kw: {'manifest_sha256': kw['manifest_sha256'], 'phase': kw['phase']}), \
                 patch('tools.okx_f5_backfill.runner.run_backfill', side_effect=fake_run_backfill):
                out = runner.run_mode('eth-archive')

            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0], {'start_date': expected_day, 'end_date': expected_day, 'publish_each_day': True, 'run_probes': True})
            self.assertEqual(out['publication']['changed_datasets'], ['okx_orderbook_v1', 'okx_eth_coin_derivatives_v1'])
            self.assertEqual(json.loads(arch_state.read_text(encoding='utf-8'))['last_day'], expected_day)

    def test_catchup_stops_on_idle_or_low_quota(self):
        from contextlib import contextmanager
        from tools.okx_f4_clean import runner

        @contextmanager
        def ok_ledger(*a, **kw):
            class Dummy:
                def report(self, **kw2):
                    return {'caps': {'requests': 3000}, 'charged': {'requests': 100, 'response_bytes': 0}}
            yield Dummy()

        @contextmanager
        def low_ledger(*a, **kw):
            class Dummy:
                def report(self, **kw2):
                    return {'caps': {'requests': 3000}, 'charged': {'requests': 2950, 'response_bytes': 0}}
            yield Dummy()

        seq_venue = [
            {'status': 'PASS', 'cycle': 'c1', 'publication': {'status': 'F4_CLEAN_PUBLISHED_AND_READER_VERIFIED', 'cas': {'changed_datasets': ['okx_ohlcv_1m_v1']}}, 'heartbeat': {'manifest_sha256': 'a'}},
            {'status': 'PASS', 'cycle': 'c2', 'publication': {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}, 'heartbeat': {'manifest_sha256': 'a'}},
        ]
        calls_v = []
        def fake_venue(*a, **kw):
            calls_v.append(kw)
            return seq_venue[len(calls_v) - 1]

        with patch.object(runner, 'check_host_floors', lambda: {'storage_free_bytes': 1}), \
             patch.object(runner, 'shared_ledger_session', ok_ledger), \
             patch.object(runner, 'run_mode', side_effect=fake_venue):
            res_idle = runner.run_catchup('venue', max_cycles=5, min_headroom_requests=200)
        self.assertEqual(res_idle['cycles_run'], 2)
        self.assertEqual(res_idle['catchup_stop_reason'], 'CAUGHT_UP_IDLE')
        self.assertEqual(res_idle['all_changed'], ['okx_ohlcv_1m_v1'])
        self.assertTrue(all(c['catchup'] is True for c in calls_v))

        seq_eth = [
            {'status': 'PASS', 'cycle': 'e1', 'publication': {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}, 'heartbeat': {'manifest_sha256': 'a'}},
            {'status': 'PASS', 'cycle': 'e2', 'publication': {'status': 'F4_CLEAN_PUBLISHED_AND_READER_VERIFIED', 'cas': {'changed_datasets': ['okx_core_history_v1']}}, 'heartbeat': {'manifest_sha256': 'b'}},
            {'status': 'PASS', 'cycle': 'e3', 'publication': {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}, 'heartbeat': {'manifest_sha256': 'b'}},
            {'status': 'PASS', 'cycle': 'e4', 'publication': {'status': 'IDLE_NO_CHANGES_TO_PUBLISH', 'changed_datasets': []}, 'heartbeat': {'manifest_sha256': 'b'}},
        ]
        calls_e = []
        def fake_eth(*a, **kw):
            calls_e.append(kw)
            return seq_eth[len(calls_e) - 1]

        with patch.object(runner, 'check_host_floors', lambda: {'storage_free_bytes': 1}), \
             patch.object(runner, 'shared_ledger_session', ok_ledger), \
             patch.object(runner, 'run_mode', side_effect=fake_eth):
            res_eth = runner.run_catchup('eth-rest', max_cycles=6, min_headroom_requests=200)
        self.assertEqual(res_eth['cycles_run'], 4)
        self.assertEqual(res_eth['catchup_stop_reason'], 'CAUGHT_UP_IDLE')
        self.assertEqual(res_eth['all_changed'], ['okx_core_history_v1'])
        self.assertTrue(all(c['catchup'] is True for c in calls_e))

        with patch.object(runner, 'check_host_floors', lambda: {'storage_free_bytes': 1}), \
             patch.object(runner, 'shared_ledger_session', low_ledger), \
             patch.object(runner, 'run_mode', return_value={'status': 'PASS', 'cycle': 'c1', 'publication': {'changed_datasets': ['okx_eth_coin_derivatives_v1']}, 'heartbeat': {'manifest_sha256': 'b'}}):
            res_low = runner.run_catchup('eth-rest', max_cycles=5, min_headroom_requests=200)
        self.assertEqual(res_low['cycles_run'], 1)
        self.assertEqual(res_low['catchup_stop_reason'], 'QUOTA_HEADROOM_LOW:50')

    def test_clean_native_windows_rfq_seven_days(self):
        from tools.okx_f4_clean import worker
        stamp = 1700000000000
        now_ms = stamp + 20 * worker.DAY
        with patch.object(worker.PublicHistory, 'liquidity_tail', return_value={'last_observed_event_ms': stamp, 'physical': True}), \
             patch.object(worker, 'native_windows', return_value=((), [])):
            pages, proofs = worker._clean_native_windows(object(), now_ms=now_ms, selected_kinds={'rfq_packages'})
        self.assertEqual(len(pages), 1)
        self.assertEqual(pages[0].kind, 'rfq_packages')
        self.assertEqual(pages[0].start_ms, stamp - 5 * worker.MINUTE)
        self.assertEqual(pages[0].end_ms, stamp + 7 * worker.DAY)
        self.assertEqual(proofs[0]['status'], 'ACTIVE')

    def test_catchup_rotation_state_merge_preserves_prior_accepted(self):
        from tools.okx_overnight import f4rm_rotation
        now1 = 1700000000000
        now2 = now1 + 30_000  # 30s later (< 15m cooldown)
        tasks = [
            f4rm_rotation.task('core', 'ETH-USD'),
            f4rm_rotation.task('core', 'ETH-USDT'),
        ]
        rot = f4rm_rotation.empty()
        prop1 = f4rm_rotation.select(tasks, mode='eth-rest', accepted=rot, now_ms=now1)
        rot = f4rm_rotation.advance(rot, prop1)
        # Normal select within 30s would mark both not_due; catchup ignores accepted timestamps while rotating cursor
        base_rot = dict(rot, accepted={})
        prop2 = f4rm_rotation.select(tasks, mode='eth-rest', accepted=base_rot, now_ms=now2)
        self.assertEqual(len(prop2['selected']), 2)
        upd = f4rm_rotation.advance(base_rot, prop2)
        merged = f4rm_rotation.state(dict(rot, after=upd['after'], accepted={**rot['accepted'], **upd['accepted']}))
        self.assertTrue(all(v[1] == now2 for v in merged['accepted'].values()))

    def test_eth_archive_handles_not_published_yet_cleanly(self):
        from contextlib import contextmanager
        from collectors.okx.catalog import QualificationError
        from tools.okx_f4_clean import runner

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            (storage / '_primus_metadata').mkdir(parents=True)
            (storage / '_primus_metadata/release_manifest.json').write_bytes(b'{"schema_version":1}')
            cert = t / 'cert.json'
            cert.write_text('{}', encoding='utf-8')
            arch_state = t / 'archive_state.json'
            lock_path = t / 'run.lock'

            @contextmanager
            def fake_ledger(*a, **kw):
                class Dummy:
                    def report(self, **kw2):
                        return {'caps': {'requests': 3000}, 'charged': {'requests': 12, 'response_bytes': 0}}
                yield Dummy()

            with patch.object(runner, 'ensure_state_root', lambda: None), \
                 patch.object(runner, 'check_host_floors', lambda: {'storage_free_bytes': 1}), \
                 patch.object(runner, 'STORAGE', storage), \
                 patch.object(runner, 'CERT_PATH', cert), \
                 patch.object(runner, 'RUN_LOCK_PATH', lock_path), \
                 patch.object(runner, 'ARCHIVE_STATE_PATH', arch_state), \
                 patch.object(runner, 'shared_ledger_session', fake_ledger), \
                 patch.object(runner, 'write_heartbeat', lambda **kw: {'manifest_sha256': kw['manifest_sha256'], 'phase': kw['phase']}), \
                 patch('tools.okx_f5_backfill.runner.run_backfill', side_effect=QualificationError('F5_CATALOG_FILE_COUNT:BETH-ETH:2026-12-01:0')):
                out = runner.run_mode('eth-archive')

            self.assertEqual(out['status'], 'PASS')
            self.assertEqual(out['archive']['status'], 'ARCHIVE_NOT_PUBLISHED_YET')
            self.assertEqual(out['publication']['changed_datasets'], [])
            self.assertFalse(arch_state.exists())

    def test_run_core_isolates_single_series_audit_gap(self):
        from contextlib import contextmanager
        from collectors.okx.catalog import QualificationError
        from tools.okx_f4_clean import worker

        profiles = [
            {'kind': 'index', 'identity': 'ETH-USD'},
            {'kind': 'funding', 'identity': 'ETH-USDT-SWAP'},
        ]

        @contextmanager
        def fake_cm(*a, **kw):
            class Obj:
                def __init__(self):
                    self.journal = self
                    self.wire = self
            yield Obj()

        class FakeBundle:
            def __init__(self, pub):
                self.items = []
            def append(self, res):
                self.items.append(res)
            def finish(self, *a, **kw):
                return {'status': 'BUNDLED', 'count': len(self.items)}

        def fake_req(p, **kw):
            class Req:
                kind = p['kind']
                identity = p['identity']
                start_ms = 1000
                end_ms = 2000
            return Req()

        def fake_prepare(bridge, public, profile, *a, **kw):
            if profile['identity'] == 'ETH-USD':
                raise QualificationError('F4_CORE_AUDIT_EXACT_CLOSED_MINUTE_GRID_NOT_MIN_MAX')
            return {'predecessor_profile': profile, 'new_rows': 12}

        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(worker, '_bounded_core_request', side_effect=fake_req), \
             patch.object(worker, 'PublicHistory', fake_cm), \
             patch.object(worker, 'HistoryJournal', fake_cm), \
             patch.object(worker, 'CoreBridge', lambda *a, **kw: fake_cm().__enter__()), \
             patch.object(worker, 'VenueWire', lambda *a, **kw: object()), \
             patch.object(worker.core_candidate, 'CoreBundle', FakeBundle), \
             patch.object(worker.n04_cycle, 'stage', lambda *a, **kw: None), \
             patch.object(worker.core_candidate, 'prepare', side_effect=fake_prepare):
            class DummyShared:
                class DB:
                    def execute(self, *a):
                        return self
                    def fetchone(self):
                        return [0]
                db = DB()
            res = worker._run_core(
                storage=Path(tmp), cycle_dir=Path(tmp), cycle_id='c' * 64, manifest_sha='m' * 64,
                profiles=profiles, hints={}, ledger=None, shared=DummyShared(), pauses=None,
                deadline_ms=9999999999999, now_ms=2000, guard=lambda: None, charge=lambda *a: None,
                emit=lambda *a: None, pace=lambda: None, wire_root=Path(tmp),
            )

        self.assertEqual(res['bundle'], {'status': 'BUNDLED', 'count': 1})
        self.assertEqual(len(res['skipped']), 1)
        self.assertEqual(res['skipped'][0]['instrument'], 'index:ETH-USD')
        self.assertIn('F4_CORE_AUDIT_EXACT_CLOSED_MINUTE_GRID_NOT_MIN_MAX', res['skipped'][0]['error'])
        self.assertEqual([c['new_rows'] for c in res['changes']], [0, 12])

    def test_bounded_core_request_drops_stale_trade_hint(self):
        from types import SimpleNamespace
        from collectors.okx.catalog import QualificationError
        from tools.okx_f4_clean import worker

        profile = {'kind': 'trades', 'identity': 'ETH-USDT'}
        calls = []
        sentinel = SimpleNamespace(kind='trades')

        def fake_core_request(p, *, now_ms, trade_hint=None):
            calls.append(trade_hint)
            if trade_hint is not None:
                raise QualificationError('F4_TRADE_SIZE_HINT_BOUND_TO_EXACT_PUBLIC_PROFILE_NOT_AUTHORITY')
            return sentinel

        with patch.object(worker, 'core_request', side_effect=fake_core_request):
            req = worker._bounded_core_request(profile, now_ms=2000, trade_hint={'stale': 1})
        self.assertEqual(calls, [{'stale': 1}, None])
        self.assertIs(req, sentinel)

    def test_core_compat_13_profiles_tasks_tails_and_extra_funding_update(self):
        from decimal import Decimal
        import datetime as dt
        import pyarrow as pa
        import pyarrow.parquet as pq
        from collectors.okx.history_storage import numeric_row, schema as history_schema
        from loaders.okx_history import CONTRACT as CORE_CONTRACT, OkxFundingRates
        from tools.okx_f4_clean import core_compat
        from tools.okx_overnight import f4rm_rotation
        from tools.okx_overnight.f_finish_f4_history_public import CORE_SCOPE, PublicHistory

        t0 = 1796688000000  # 2026-12-08 00:00:00Z
        settle_ms = 8 * 3600 * 1000
        t1 = t0 + settle_ms  # 08:00:00Z

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            prefix = 'crypto/okx/core_history/version=v1/snapshot=init1'
            snap = storage / prefix
            (snap / 'parts').mkdir(parents=True)

            def _write_part(rel_name: str, rows: list[dict]) -> dict:
                p = snap / 'parts' / rel_name
                tbl = pa.Table.from_pylist([numeric_row(r) for r in rows], schema=history_schema())
                pq.write_table(tbl, p, compression='zstd', compression_level=6, row_group_size=4096, write_statistics=True)
                raw = p.read_bytes()
                return dict(
                    path=f'{prefix}/parts/{rel_name}',
                    sha256=hashlib.sha256(raw).hexdigest(),
                    bytes=len(raw),
                    rows=len(rows),
                    min_ms=rows[0]['event_ts_ms'],
                    max_ms=rows[-1]['event_ts_ms'],
                    min_trade_id=0,
                    max_trade_id=0,
                )

            def _make_stub_row(kind: str, ident: str, ts: int) -> dict:
                base = dict(
                    venue='OKX', entity='OKX_GLOBAL_PUBLIC',
                    instrument=None if kind == 'borrow' else ident,
                    currency=ident if kind == 'borrow' else None,
                    event_ts_ms=ts, observed_at_ms=ts + 1000, known_from_ms=ts,
                    known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
                    source_endpoint='/api/v5/test', source_sha256='a' * 64,
                    capacity_observed=False, raw_json='{}',
                    event_key=hashlib.sha256(json.dumps([kind, ident, ts]).encode()).hexdigest(),
                )
                if kind == 'funding':
                    return core_compat.normalize_settlement_funding_row(
                        {'instId': ident, 'fundingTime': str(ts), 'realizedRate': '0.0001'},
                        instrument=ident, observed_ms=ts + 1000, source_sha256='a' * 64,
                        source_endpoint='/api/v5/public/funding-rate-history', source_rate_field='realizedRate',
                        event_ts_ms=ts, native_rate_raw='0.0001', predicted_rate_raw='0.0001',
                    )
                if kind == 'index':
                    base.update(bar='1m', price_role='INDEX', open='100', high='100', low='100', close='100', known_from_ms=ts + 60000)
                elif kind == 'borrow':
                    base.update(rate_role='public_borrow', native_rate='0.01', native_rate_basis='ANNUAL', product_scope='public_savings_borrow_reference')
                elif kind == 'trades':
                    base.update(trade_id='100', price='100', quantity='1', aggressor_side='buy', native_quantity_unit='CONTRACTS', mechanism='SOURCE_0')
                return base

            series = []
            for idx, (kind, ident) in enumerate(sorted(CORE_SCOPE | core_compat.EXTRA_CORE5_FUNDING)):
                part_ref = _write_part(f'part-{idx:02d}.parquet', [_make_stub_row(kind, ident, t0)])
                prof = dict(
                    kind=kind, identity=ident,
                    start_ms=t0, end_ms=t0 + 60000, first_event_ms=t0, last_event_ms=t0,
                    rows=1, parts=[part_ref],
                    acquisition_status='REQUEST_BOUNDARY_REACHED',
                    coverage_basis='OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF',
                    source_history_complete=False,
                )
                if kind == 'index':
                    prof.update(bar='1m', price_role='INDEX')
                elif kind == 'funding':
                    prof.update(series_kind='settlement')
                elif kind == 'borrow':
                    prof.update(rate_role='public_borrow', native_rate_basis='ANNUAL', product_scope='public_savings_borrow_reference')
                series.append(prof)

            # Add 2nd historical interval for index:ETH-USD to match real 13-profile bundle shape
            p_old = dict(series[0])
            for p in series:
                if (p['kind'], p['identity']) == ('index', 'ETH-USD'):
                    p_old = json.loads(json.dumps(p))
                    t_old = t0 - 86400_000
                    p_old.update(start_ms=t_old, end_ms=t_old + 60000, first_event_ms=t_old, last_event_ms=t_old,
                                 parts=[_write_part('part-old-idx.parquet', [_make_stub_row('index', 'ETH-USD', t_old)])])
                    break
            series.append(p_old)
            assert len(series) == 13

            bundle_doc = dict(
                status='PASS',
                contract=CORE_CONTRACT,
                series=series,
                reference_policy={'availability': 'MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION', 'bar': '1m', 'instrument': 'ETH-USD', 'publication_lag_ms': 0},
            )
            bundle_raw = json.dumps(bundle_doc, sort_keys=True, separators=(',', ':')).encode()
            (snap / 'bundle.json').write_bytes(bundle_raw)
            bsha = hashlib.sha256(bundle_raw).hexdigest()

            manifest = _sample_manifest('a' * 64, 'b' * 64, updated_at='2026-12-08T00:00:00+00:00')
            manifest['storage']['supported_loader_contract_versions'].append(CORE_CONTRACT)
            manifest['datasets'].append({
                'dataset_id': 'okx_core_history_v1',
                'canonical_schema_version': 'v1',
                'partition_layout_version': 'v1',
                'supported_loader_contract_versions': [CORE_CONTRACT],
                'source_report_reference': f'{prefix}/bundle.json',
                'release_index_reference': {'path': f'{prefix}/bundle.json', 'sha256': bsha},
            })
            write_release_manifest(storage, manifest)
            msha = hashlib.sha256((storage / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()

            now_ms = t1 + core_compat.FUNDING_SETTLE_LAG_MS + 1000
            with PublicHistory(storage, manifest_sha256=msha, guard=lambda: None, charge=lambda *a: None) as pub:
                profs, _, _ = core_compat.load_compat_core_profiles(pub)
                self.assertEqual(len(profs), 13)
                tasks, lookup = core_compat.compat_core_tasks(profs, now_ms=now_ms)
                # 8 CORE_SCOPE + 4 EXTRA_CORE5_FUNDING + 3 liquidity = 15 tasks
                self.assertEqual(len(tasks), 15)
                rot = f4rm_rotation.select(tasks, mode='eth-rest', accepted=f4rm_rotation.empty(), now_ms=now_ms)
                self.assertGreater(len(rot['selected']), 0)
                tails = core_compat.compat_core_tails(pub, selected_roles={('funding', 'BTC-USDT-SWAP')}, now_ms=now_ms)
                self.assertEqual(len(tails), 1)
                self.assertTrue(tails[0]['may_extend_latest_interval'])

                btc_prof = tails[0]['profile']
                fake_api = {
                    'code': '0',
                    'data': [
                        {'instId': 'BTC-USDT-SWAP', 'fundingTime': str(t1), 'realizedRate': '0.00025', 'fundingRate': '0.0002'},
                        {'instId': 'BTC-USDT-SWAP', 'fundingTime': str(t0), 'realizedRate': '0.0001', 'fundingRate': '0.0001'},
                    ],
                }
                class DummyShared:
                    def clock(self, ms): pass
                cand_out = t / 'cycle'
                cand_out.mkdir()
                compat_bundle = core_compat.CompatCoreBundle(pub)
                res = core_compat.prepare_extra_funding(
                    pub, btc_prof, cand_out / 'core-delta-0',
                    prefix='crypto/okx/core_history/version=v1/snapshot=f4-' + 'a' * 64 + '/tail-0',
                    now_ms=now_ms, pace=lambda: None, shared=DummyShared(), cycle_id='a' * 64,
                    guard=lambda: None,
                    getter=lambda url, to, mb: (json.dumps(fake_api).encode(), {'http_status': 200}),
                )
                self.assertEqual(res['new_rows'], 1)
                compat_bundle.append(res)
                fin = compat_bundle.finish(
                    cand_out / 'core-bundle',
                    prefix='crypto/okx/core_history/version=v1/snapshot=f4-' + 'a' * 64,
                    guard=lambda: None, charge=lambda *a: None,
                )
                self.assertEqual(fin['patched_intervals'], 1)

                # Verify new bundle keeps all 13 series and updates BTC-USDT-SWAP cleanly
                new_bundle = json.loads((cand_out / 'core-bundle/bundle.json').read_bytes())
                self.assertEqual(len(new_bundle['series']), 13)
                btc_new = next(s for s in new_bundle['series'] if s['kind'] == 'funding' and s['identity'] == 'BTC-USDT-SWAP')
                self.assertEqual(btc_new['rows'], 2)
                self.assertEqual(btc_new['last_event_ms'], t1)

            # Outside PublicHistory context: place delta + bundle and read back via unchanged OkxFundingRates SDK!
            pub_snap = storage / ('crypto/okx/core_history/version=v1/snapshot=f4-' + 'a' * 64)
            (pub_snap / 'tail-0').mkdir(parents=True)
            os.link(cand_out / 'core-delta-0/part-000000.parquet', pub_snap / 'tail-0/part-000000.parquet')
            os.link(cand_out / 'core-bundle/bundle.json', pub_snap / 'bundle.json')
            os.link(cand_out / 'core-bundle/incremental-source.json', pub_snap / 'incremental-source.json')
            manifest['datasets'][-1]['release_index_reference'] = {
                'path': fin['descriptor']['path'],
                'sha256': fin['descriptor']['sha256'],
            }
            write_release_manifest(storage, manifest)

            df = OkxFundingRates(storage_root=storage).load(
                instruments=['BTC-USDT-SWAP'],
                series_kind='settlement',
                start_date=dt.datetime.fromtimestamp(t0 / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((t1 + 60000) / 1000, tz=dt.timezone.utc).isoformat(),
                end_exclusive=True,
                check_val=True,
            )
            self.assertEqual(len(df), 2)
            self.assertEqual(list(df['native_rate']), [Decimal('0.000100000000000000000000'), Decimal('0.000250000000000000000000')])

    def test_venue_compat_tasks_rotation_and_extend_spot_and_p3_swap(self):
        import datetime as dt
        import hashlib
        import json
        import os
        import shutil
        from collectors.okx.numeric_archive import sha
        from collectors.okx.venue_bars import MINUTE, Instrument, normalize_candle
        from collectors.okx.venue_canonical_writer import write_canonical_rows
        from loaders.okx_venue import CONTRACT as VENUE_CONTRACT, DAILY_ID, METRICS_ID, OHLCV_ID, CryptoOKX1m, CryptoOKXSpot1m
        from storage_manifest import read_release_manifest, write_release_manifest
        from tools.okx_f4_clean import venue_compat
        from tools.okx_overnight import f4rm_rotation, f_finish_f4_release as release
        from tools.okx_overnight.f_finish_f4_index import TailIndex
        from tools.okx_overnight.f_finish_f4_public import CycleReaders
        from tools.okx_overnight.night_n2_release_data import bar_projection, create_index

        t0 = 1700000040000
        day0 = (t0 // 86_400_000) * 86_400_000 - 2 * 86_400_000
        now_ms = t0 + 10 * MINUTE
        recs = [
            {'dataset_id': OHLCV_ID, 'kind': 'minute', 'instrument': s, 'last_ms': t0, 'expiry_ms': None}
            for s in (*sorted(venue_compat.ORIG_CORE5_SWAP), *venue_compat.SPOT_CORE5, *venue_compat.SWAP_P3)
        ] + [
            {'dataset_id': METRICS_ID, 'kind': 'open_interest', 'instrument': f'{b}-USDT-SWAP', 'last_ms': t0, 'expiry_ms': None}
            for b in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE')
        ] + [
            {'dataset_id': DAILY_ID, 'kind': 'daily', 'instrument': f'SYM{i}-USDT-SWAP', 'last_ms': day0, 'expiry_ms': None}
            for i in range(531)
        ]
        self.assertEqual(len(recs), 550)
        tasks, lookup = venue_compat.compat_venue_tasks(recs, now_ms=now_ms)
        self.assertEqual(len(tasks), 550)
        rot = f4rm_rotation.empty()
        prop = f4rm_rotation.select(tasks, mode='venue', accepted=rot, now_ms=now_ms)
        self.assertEqual(len(prop['selected']), 26)
        adv = f4rm_rotation.advance(rot, prop)
        self.assertEqual(len(adv['accepted']), 26)
        self.assertTrue({'BTC-USDT', 'ETH-USDT'} <= venue_compat.EXTRA_MINUTE_OUTSIDE_ORIG)

        bad_recs = list(recs) + [{'dataset_id': OHLCV_ID, 'kind': 'minute', 'instrument': 'FOO-USDT', 'last_ms': t0, 'expiry_ms': None}]
        with self.assertRaisesRegex(Exception, 'F4_VENUE_COMPAT_UNEXPECTED_OHLCV'):
            venue_compat.compat_venue_tasks(bad_recs, now_ms=now_ms)

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            storage = t / 'storage'
            cand_root = t / 'candidate'
            cand_root.mkdir()
            snap_id = 'init-venue-compat'
            prefix = f'crypto/okx/ohlcv/dataset={OHLCV_ID}/snapshot={snap_id}'
            snap_dir = storage / prefix
            snap_dir.mkdir(parents=True)

            db = create_index(snap_dir / 'index.sqlite')
            specs = [
                (1, Instrument('SOL-USDT', 'SPOT', 'SOL', 'USDT', None, None), 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY'),
                (2, Instrument('XRP-USDT-SWAP', 'SWAP', 'XRP', 'USDT', None, None), 'BACKFILLED_FROM_EXCHANGE_LISTING_PLUS_EXACT_TAIL'),
            ]
            for sid, inst, disp in specs:
                rows = []
                for i in range(5):
                    ts = t0 + i * MINUTE
                    px = f'{10 + sid}.{i}5'
                    candle = [str(ts), px, px, px, px, '3', '30', '315', '1']
                    rows.append(bar_projection(normalize_candle(candle, inst, interval='1m', observed_ms=ts + MINUTE + 1000, source_sha256='a' * 64)))
                (snap_dir / inst.inst_id).mkdir()
                rec = write_canonical_rows(snap_dir, Path(inst.inst_id) / 'part-00000000.parquet', rows, guard=lambda: None, charge=lambda *a: None)
                db.execute(
                    'INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (sid, inst.inst_type, inst.inst_id, 'bars', '1m', 5, rows[0]['time'], rows[-1]['time'],
                     inst.base, inst.quote, None, 0, disp),
                )
                db.execute(
                    'INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                    (sid, f'{prefix}/{inst.inst_id}/part-00000000.parquet', rec['sha256'], rec['bytes'], rec['rows'], rec['first_ms'], rec['last_ms']),
                )
                db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)', (sid, rows[0]['time'], rows[-1]['time'] + MINUTE, 5, 5, 0))
            db.commit()
            db.close()

            idx_path = snap_dir / 'index.sqlite'
            rel_doc = {
                'amount_scale': 24,
                'consumer_released': True,
                'contract': VENUE_CONTRACT,
                'dataset_id': OHLCV_ID,
                'index': {'path': f'{prefix}/index.sqlite', 'sha256': sha(idx_path), 'bytes': idx_path.stat().st_size},
                'qualification_reference': {'path': f'{prefix}/qual.json', 'sha256': 'b' * 64},
                'quality': {'cadence': 'NATIVE_1m_NO_FILL', 'rows': 10},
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
                'build': {'collector_image': 'x', 'python_base_image': 'x', 'python': '3.12', 'duckdb': '1.0', 'pyarrow': '15.0'},
                'storage': {'supported_loader_contract_versions': [VENUE_CONTRACT], 'schema_migration_policy': 'additive', 'incompatible_reader_policy': 'fail'},
                'datasets': [{
                    'dataset_id': OHLCV_ID,
                    'canonical_schema_version': '1',
                    'partition_layout_version': '1',
                    'supported_loader_contract_versions': [VENUE_CONTRACT],
                    'source_report_reference': f'{prefix}/release.json',
                    'release_index_reference': {'path': f'{prefix}/release.json', 'sha256': rel_sha},
                }],
            }
            write_release_manifest(storage, manifest)
            m_sha = hashlib.sha256((storage / '_primus_metadata/release_manifest.json').read_bytes()).hexdigest()

            cycle_id = 'f' * 64
            new_prefix = f'crypto/okx/ohlcv/dataset={OHLCV_ID}/snapshot=f4-{cycle_id}'

            def fake_getter(url, timeout, max_bytes):
                inst_id = 'SOL-USDT' if 'instId=SOL-USDT&' in url else 'XRP-USDT-SWAP'
                sid = 1 if inst_id == 'SOL-USDT' else 2
                rows = []
                for i in range(7):
                    ts = t0 + i * MINUTE
                    px = f'{10 + sid}.{i}5' if i < 5 else f'{20 + sid}.{i}5'
                    rows.append([str(ts), px, px, px, px, '3', '30', '315', '1'])
                return json.dumps({'code': '0', 'data': list(reversed(rows))}).encode(), {'http_status': 200}

            class DummyShared:
                def clock(self, ms): pass

            idx = TailIndex(
                storage, cand_root,
                dataset_id=OHLCV_ID, snapshot_sha256=rel_sha, index=rel_doc['index'],
                prefix=new_prefix, guard=lambda: None, charge=lambda *a: None,
            )
            with CycleReaders(storage, manifest_sha256=m_sha, guard=lambda: None, charge=lambda *a: None) as readers:
                r1 = venue_compat.extend_extra_minute(
                    idx, storage=storage, manifest_sha=m_sha, readers=readers,
                    instrument_id='SOL-USDT', now_ms=t0 + 9 * MINUTE,
                    pace=lambda: None, shared=DummyShared(), cycle_id=cycle_id,
                    guard=lambda: None, getter=fake_getter,
                )
                r2 = venue_compat.extend_extra_minute(
                    idx, storage=storage, manifest_sha=m_sha, readers=readers,
                    instrument_id='XRP-USDT-SWAP', now_ms=t0 + 9 * MINUTE,
                    pace=lambda: None, shared=DummyShared(), cycle_id=cycle_id,
                    guard=lambda: None, getter=fake_getter,
                )
            self.assertEqual(r1['new_rows'], 2)
            self.assertEqual(r2['new_rows'], 2)
            receipt = idx.finish()
            proof_raw = json.dumps({'groups': [r1, r2], 'index': receipt}, sort_keys=True).encode()
            release.public_json(proof_raw)

            new_rel = dict(rel_doc, index=receipt['index'], predecessor_sha256=rel_sha)
            new_rel_raw = json.dumps(new_rel, sort_keys=True).encode()
            release.public_json(new_rel_raw)
            (cand_root / new_prefix / 'release.json').write_bytes(new_rel_raw)
            shutil.copytree(cand_root / new_prefix, storage / new_prefix)

            cur_m = read_release_manifest(storage)
            cur_m['datasets'][0]['release_index_reference'] = {
                'path': f'{new_prefix}/release.json',
                'sha256': hashlib.sha256(new_rel_raw).hexdigest(),
            }
            write_release_manifest(storage, cur_m)

            spot_df = CryptoOKXSpot1m(storage_root=storage).load(
                'SOL-USDT',
                start_date=dt.datetime.fromtimestamp(t0 / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((t0 + 7 * MINUTE) / 1000, tz=dt.timezone.utc).isoformat(),
            )
            swap_df = CryptoOKX1m(storage_root=storage).load(
                'XRP-USDT-SWAP',
                start_date=dt.datetime.fromtimestamp(t0 / 1000, tz=dt.timezone.utc).isoformat(),
                end_date=dt.datetime.fromtimestamp((t0 + 7 * MINUTE) / 1000, tz=dt.timezone.utc).isoformat(),
            )
            self.assertEqual(len(spot_df), 7)
            self.assertEqual(len(swap_df), 7)
            self.assertEqual(CryptoOKXSpot1m(storage_root=storage).coverage('SOL-USDT')['intervals'][0]['missing'], 0)
            self.assertEqual(CryptoOKX1m(storage_root=storage).coverage('XRP-USDT-SWAP')['intervals'][0]['missing'], 0)


if __name__ == '__main__':
    unittest.main()
