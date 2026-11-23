"""Generated original finite ledgers; no runtime/installed authority is invented."""
from contextlib import ExitStack
import json
import os
import sqlite3
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4hold_join as j, f4r_context as c
from tools.okx_overnight import f4reschedule_authority as a, f_finish_budget as f
from tools.okx_overnight import f4commission_network as network
from tests.test_okx_f4hold_join import fixture_db


class OngoingLifetimeTests(unittest.TestCase):
    def fixture(self, *, pending=False):
        stack = ExitStack()
        self.addCleanup(stack.close)
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        fixture_db(db)
        if not pending:
            db.execute("UPDATE reservations SET state='PASS',actual=?", (json.dumps(a.OBS_NETWORK),))
        db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,binding,policy,last_ms,last_get_ms,temp_peak,stop_reason)')
        db.execute('INSERT INTO meta VALUES(1,?,?,?,?,?,?)',
            (a.BINDING, f.policy_sha(), a.FIRST*1000, None, 0, None))
        db.commit()
        db.execute('BEGIN')
        stack.enter_context(patch.dict(os.environ, {c.KEY: c.HOLD_JOIN_NAME}))
        stack.enter_context(patch.object(a, 'authority', return_value=({}, 'b'*64)))
        stack.enter_context(patch.object(network, 'a', a))
        # Only the authenticated effective deadline is supplied by this fixture.
        # The production _meta (binding/policy/clock/stop/deadline) is NOT mocked.
        stack.enter_context(patch.object(f, 'effective_deadline', return_value=a.DEADLINE))
        return db

    def check(self, db, now_ms):
        return j.finite_prework(db, source_sha='d'*64, now_ms=now_ms)

    def test_clean_settled_provenance_before_at_and_after_finite_expiry(self):
        db = self.fixture()
        before = list(db.iterdump())
        for offset in (-1, 0, 1, 86400000):
            with self.subTest(offset=offset):
                self.assertIsNone(self.check(db, a.DEADLINE*1000+offset))
        self.assertEqual(list(db.iterdump()), before)
        self.assertTrue(db.in_transaction)

    def test_pending_hold_keeps_active_deadline_at_and_after_expiry(self):
        db = self.fixture(pending=True)
        self.assertEqual(self.check(db, a.DEADLINE*1000-1)['token'], a.OBS_TOKEN)
        for offset in (0, 1, 86400000):
            with self.subTest(offset=offset), self.assertRaisesRegex(Exception, 'F_FIXED_DEADLINE'):
                self.check(db, a.DEADLINE*1000+offset)

    def test_settled_binding_policy_stop_and_backdated_clock_still_refuse(self):
        db = self.fixture()
        for column, value, fault in (
                ('binding', '0'*64, 'IMMUTABLE_BINDING'),
                ('policy', '0'*64, 'IMMUTABLE_BINDING'),
                ('stop_reason', 'RETAINED_STOP', 'STOPPED_RETAINED'),
                ('last_ms', a.DEADLINE*1000+2, 'NO_BACKDATED_CLOCK')):
            old = db.execute('SELECT '+column+' FROM meta').fetchone()[0]
            db.execute('UPDATE meta SET '+column+'=?', (value,))
            with self.subTest(column=column), self.assertRaisesRegex(Exception, fault):
                self.check(db, a.DEADLINE*1000+1)
            db.execute('UPDATE meta SET '+column+'=?', (old,))

    def test_expired_empty_set_still_authenticates_original_qualification(self):
        db = self.fixture()
        with patch.object(a, 'authority', side_effect=ValueError('BAD_ORIGINAL_QUALIFICATION')):
            with self.assertRaisesRegex(Exception, 'BAD_ORIGINAL_QUALIFICATION'):
                self.check(db, a.DEADLINE*1000+1)

    def test_expired_unresolved_prep_worker_probe_unknown_cost_and_state_refuse(self):
        db = self.fixture()
        for kind, state, actual in (
                ('PREP', 'PENDING', None), ('WORKER', 'PENDING', None),
                ('PROBE', 'PENDING', None), ('PREP', 'FAILED', None),
                ('PROBE', 'UNKNOWN', '{}')):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',
                ('e'*64, 'F4', kind, state, 'd'*64, '{}', actual, 0, 0))
            with self.subTest(kind=kind, state=state), self.assertRaises(Exception):
                self.check(db, a.DEADLINE*1000+1)
            db.execute('DELETE FROM reservations WHERE token=?', ('e'*64,))

    def root_fixture(self, *, pending):
        from tests.test_okx_f4_daily_audit import DailyAuditTests
        fixture = DailyAuditTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        fixture.now = a.DEADLINE*1000+1
        control, state, cfg, chain, run = fixture.fixture()
        with sqlite3.connect(state/'budget.sqlite') as db:
            db.execute('DROP TABLE reservations')
            fixture_db(db)
            if not pending:
                db.execute("UPDATE reservations SET state='PASS',actual=?", (json.dumps(a.OBS_NETWORK),))
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,binding,policy,last_ms,last_get_ms,temp_peak,stop_reason)')
            db.execute('INSERT INTO meta VALUES(1,?,?,?,?,?,?)',
                (a.BINDING, f.policy_sha(), a.FIRST*1000, None, 0, None))
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ, {c.KEY: c.HOLD_JOIN_NAME}))
        stack.enter_context(patch.object(a, 'authority', return_value=({}, 'b'*64)))
        stack.enter_context(patch.object(network, 'a', a))
        stack.enter_context(patch.object(f, 'effective_deadline', return_value=a.DEADLINE))
        return control, state, cfg, chain, run

    def test_generated_root_paid_handoff_after_expiry_keeps_original_ledger_unchanged(self):
        control, state, cfg, chain, run = self.root_fixture(pending=False)
        with sqlite3.connect(state/'budget.sqlite') as db:
            before = list(db.iterdump())
        after = run()
        self.assertNotEqual(after['current_manifest_sha256'], chain['current_manifest_sha256'])
        with sqlite3.connect(state/'budget.sqlite') as db:
            self.assertEqual(list(db.iterdump()), before)
        with sqlite3.connect(state/'f4-shared/ledger.sqlite') as db:
            state, actual = db.execute('SELECT state,actual FROM reservations').fetchone()
            self.assertEqual(state, 'SETTLED')
            self.assertEqual(json.loads(actual)['cpu_millis'], 10000)
        self.assertFalse((control/'metadata-transition.pending').exists())
        with self.assertRaises(Exception):
            run()  # Same day/frontier cannot be replayed or used as free work.

    def test_generated_root_expired_hold_refuses_before_paid_work_and_cas(self):
        control, state, cfg, chain, run = self.root_fixture(pending=True)
        frontier = (control/'frontier.json').read_bytes()
        with self.assertRaisesRegex(Exception, 'F_FIXED_DEADLINE'):
            run()
        self.assertEqual((control/'frontier.json').read_bytes(), frontier)
        self.assertFalse((control/'metadata-transition.pending').exists())
        with sqlite3.connect(state/'f4-shared/ledger.sqlite') as db:
            self.assertEqual(db.execute('SELECT count(*) FROM reservations').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
