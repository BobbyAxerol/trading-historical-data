"""Tiny stdlib-only HOST adapter fixtures: no real ledger, network or worker."""
import math
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch, Mock
from tools import f4_resource_wait_20261126 as w


class ResourceWaitTests(unittest.TestCase):
    def test_old_wait_is_never_reset(self):
        self.assertEqual(w.remaining([]), 1808)
        self.assertEqual(w.remaining([900, 908]), 0)
        with self.assertRaises(ValueError): w.remaining([900, 909])

    def test_invalid_wait_costs(self):
        for values in ([-1], [True], [1.5], (1,), [math.nan]):
            with self.assertRaises(ValueError): w.remaining(values)

    def test_same_prep_end_and_full_bound(self):
        w.clock(w.PREP_END-w.WALL-1)
        for now in (w.PREP_END-w.WALL, w.PREP_END, math.nan, math.inf, 'now'):
            with self.assertRaises(ValueError): w.clock(now)

    def test_three_samples_not_one(self):
        values = []
        for now in (100, 115, 130):
            values = w.samples(values, now, 8*w.GIB)
        self.assertTrue(w.fresh(values, 130))
        self.assertFalse(w.fresh(values[:2], 130))

    def test_spacing_and_low_memory_reset(self):
        values = w.samples([], 100, 8*w.GIB)
        self.assertEqual(w.samples(values, 114, 9*w.GIB), values)
        self.assertEqual(w.samples(values, 115, 8*w.GIB-1), [])

    def test_stale_or_future_receipt(self):
        values = [dict(epoch=x, bytes=8*w.GIB) for x in (100, 115, 130)]
        self.assertFalse(w.fresh(values, 191))
        self.assertFalse(w.fresh(values, 129))
        values[1]['epoch'] = 114
        self.assertFalse(w.fresh(values, 130))

    def test_clock_rewind_and_nonfinite(self):
        values = [dict(epoch=100, bytes=8*w.GIB)]
        for now in (100, 99, math.nan, math.inf):
            with self.assertRaises(ValueError): w.samples(values, now, 8*w.GIB)

    def test_append_only_wait_charge_no_refund(self):
        with tempfile.TemporaryDirectory() as path:
            waiter = w.Wait(Path(path))
            waiter.debit(.001, 'admission')
            waiter.debit(15, 'busy')
            self.assertEqual(waiter.charges(), [1, 15])
            self.assertEqual(w.remaining(waiter.charges()), 1792)

    def test_sleep_debits_before_sleep(self):
        with tempfile.TemporaryDirectory() as path, patch.object(w.time, 'sleep') as sleep:
            waiter = w.Wait(Path(path))
            with patch.object(w.time, 'time', return_value=w.PREP_END-w.WALL-1):
                waiter.sleep(15, 'memory')
            sleep.assert_called_once_with(15)
            self.assertEqual(waiter.charges(), [15])

    def test_no_network_or_financial_grant(self):
        self.assertEqual((w.WAIT_CAP, w.OLD_WAIT, w.WALL, w.RAM_WALL), (3600, 1792, 10800, 900))
        self.assertEqual(w.PREP_END, 1795708800)
        self.assertEqual(w.ZIP, '9a241c4adcbab3d03f5549ffc4089b120261d1df5b6f9b2b3c27763d65a35c3f')

    def test_busy_ordinary_launcher_starts_no_action(self):
        with tempfile.TemporaryDirectory() as path:
            folder = Path(path); waiter = w.Wait(folder)
            process = Mock(); process.poll.return_value = 75; process.wait.return_value = 75
            with patch.object(w, 'authenticated', return_value=(None, folder, folder)), \
                    patch.object(w.subprocess, 'Popen', return_value=process):
                self.assertFalse(w.run_action('finite', waiter, []))
            self.assertFalse((folder/'admitted-finite.json').exists())
            self.assertFalse((folder/'completed-finite.json').exists())
            self.assertEqual(len(waiter.charges()), 1)

    def test_preflight_failure_is_not_a_busy_retry(self):
        with tempfile.TemporaryDirectory() as path:
            folder = Path(path); waiter = w.Wait(folder)
            process = Mock(); process.poll.return_value = 1; process.wait.return_value = 1
            with patch.object(w, 'authenticated', return_value=(None, folder, folder)), \
                    patch.object(w.subprocess, 'Popen', return_value=process):
                with self.assertRaisesRegex(ValueError, 'PRE_ADMISSION_FAILURE_NO_RETRY'):
                    w.run_action('finite', waiter, [])

    def test_actual_failure_is_not_retried(self):
        with tempfile.TemporaryDirectory() as path:
            folder = Path(path); waiter = w.Wait(folder)
            (folder/'admitted-finite.json').write_text('{}')
            with patch.object(w, 'authenticated', return_value=(None, folder, folder)), \
                    patch.object(w.subprocess, 'Popen') as start:
                with self.assertRaisesRegex(ValueError, 'NO_RETRY_ADMITTED_ACTION'):
                    w.run_action('finite', waiter, [])
                start.assert_not_called()

    def test_no_launch_if_wait_upper_does_not_fit(self):
        with tempfile.TemporaryDirectory() as path:
            folder = Path(path); waiter = w.Wait(folder); waiter.debit(1780, 'old')
            with patch.object(w, 'authenticated', return_value=(None, folder, folder)), \
                    patch.object(w.subprocess, 'Popen') as start:
                with self.assertRaisesRegex(ValueError, 'LAUNCHER_ADMISSION_UPPER_FITS'):
                    w.run_action('finite', waiter, [])
                start.assert_not_called()

    def test_shared_mirror_never_needs_financial_ancestor_tables(self):
        from tools.okx_overnight.f4calendar_window import _record
        from tools.okx_overnight.f_finish_budget import encoded
        body = dict(schema='verified-primary-fixture')
        pin = w.sha(encoded(body)); pending = Mock(return_value=(body, pin))
        a = SimpleNamespace(TABLE='fixture_fastpath', pending=pending,
                            parent=SimpleNamespace(_record=_record))
        with sqlite3.connect(':memory:') as shared:
            shared.execute('CREATE TABLE fixture_fastpath(body TEXT,sha256 TEXT)')
            shared.execute('INSERT INTO fixture_fastpath VALUES(?,?)', (encoded(body).decode(), pin))
            with patch.object(w, 'AUTHORITY', pin):
                self.assertEqual(w.paired_authority(a, 'primary', shared, now_ms=1), (body, pin))
            pending.assert_called_once_with('primary', now_ms=1)
            self.assertEqual(shared.execute('SELECT COUNT(*) FROM sqlite_master WHERE type="table"').fetchone()[0], 1)

    def test_mirrored_hash_mutation_stops_before_any_activation(self):
        from tools.okx_overnight.f4calendar_window import _record
        from tools.okx_overnight.f_finish_budget import encoded, Refused
        body = dict(schema='verified-primary-fixture'); pin = w.sha(encoded(body))
        a = SimpleNamespace(TABLE='fixture_fastpath', pending=Mock(return_value=(body, pin)),
                            parent=SimpleNamespace(_record=_record))
        with sqlite3.connect(':memory:') as shared:
            shared.execute('CREATE TABLE fixture_fastpath(body TEXT,sha256 TEXT)')
            shared.execute('INSERT INTO fixture_fastpath VALUES(?,?)', ('{}', pin))
            with patch.object(w, 'AUTHORITY', pin), self.assertRaises(Refused):
                w.paired_authority(a, 'primary', shared, now_ms=1)

    def test_frozen_shared_budget_reproducer_stays_fail_closed(self):
        # A reproducer, NOT a repaired production acceptance. The approved
        # wait-only card forbids editing the already-frozen worker source.
        import os
        from tools.okx_overnight import f4fastpath as a, f4r_context as c
        from tools.okx_overnight.f4r_authority import immutable_record
        from tests.test_okx_f4fastpath import body
        from tests.test_okx_f4dated_authority import fixture_body, read_receipt
        with sqlite3.connect(':memory:') as db, patch.dict(os.environ, {c.KEY: c.FASTPATH_NAME}):
            immutable_record(db, a.parent.read_pin.TABLE, read_receipt())
            immutable_record(db, a.parent.TABLE, fixture_body())
            immutable_record(db, a.TABLE, body())
            with self.assertRaisesRegex(sqlite3.OperationalError, 'f4_cache_prefreeze_path_correction_20261125'):
                a.shared_caps(db, now_ms=a.SOURCE_PREP_FIRST*1000, base={}, complete=False)


if __name__ == '__main__': unittest.main()
