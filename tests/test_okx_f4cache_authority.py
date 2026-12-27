"""Generated SQLite regressions, never live authority or network rights."""
import hashlib
import json
import math
import os
import unittest
from unittest.mock import patch
from tests import test_okx_f4utc_authority as fixtures
from tools.okx_overnight import f4cache_authority as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record


class CacheAuthorityTests(unittest.TestCase):
    def setUp(self):
        a._DEADLINE_WITNESSES.clear()
        self.addCleanup(a._DEADLINE_WITNESSES.clear)
        env = patch.dict(os.environ, {c.KEY: c.CACHE_NAME})
        env.start(); self.addCleanup(env.stop)

    def fixture(self, *, installed=True, held=True):
        db = fixtures.UTCDeadlineCacheTests.fixture(self)
        pin = db.execute('SELECT sha256 FROM '+a.parent.TABLE).fetchone()[0]
        prior = patch.object(a, 'OLD_AUTHORITY', pin)
        prior.start(); self.addCleanup(prior.stop)
        if installed:
            immutable_record(db, a.TABLE, dict(a.expected(), parent_sha256=pin,
                source_commit='b'*40, source_sha256='c'*64, retained_sha256='d'*64))
        if held:
            db.execute("INSERT INTO reservations VALUES(?,?,?,?,?,NULL,'PENDING',NULL,?,NULL,0,0)",
                (a.EXTRA_TOKEN, 'F4', 'PREP', 'c'*64, f.encoded(a.EXTRA).decode(), f.ACTIVATED*1000))
        return db

    def test_keeps_unused_renewal_and_adds_only_offline_costs(self):
        self.assertEqual((a.TOKEN, a.PREP), (a.parent.TOKEN, a.parent.PREP))
        self.assertNotEqual(a.EXTRA_TOKEN, a.TOKEN)
        self.assertEqual((a.EXTRA['requests'], a.EXTRA['response_bytes']), (0, 0))
        self.assertEqual(a.NEW['cpu_millis'], 46600000)
        self.assertEqual(a.PRICING_PREP['cpu_millis'], 35100000)
        self.assertEqual(a.PRICING_PREP['requests'], 80)
        self.assertEqual(a.FINITE_COMPONENT, a.parent.FINITE_COMPONENT)
        self.assertEqual(a.DAY_CAPS, a.parent.DAY_CAPS)
        self.assertEqual(a.DATED_CAPS, a.parent.DATED_CAPS)
        self.assertEqual(a.DEADLINE, a.parent.DEADLINE)
        self.assertEqual(a.PREP_END, a.parent.PREP_END)

    def test_context_is_distinct_without_impersonating_parent(self):
        self.assertTrue(a.selected()); self.assertFalse(a.parent.selected())
        self.assertIs(c.authority_module(c.CACHE_NAME), a)
        self.assertEqual(c.context()['native_pair'], ('native-122-2g', 'native-123-1g'))
        self.assertEqual(c.context()['token'], a.parent.TOKEN)
        with patch.dict(os.environ, {c.KEY: c.UTC_NAME}):
            self.assertFalse(a.selected()); self.assertTrue(a.parent.selected())

    def test_install_reserve_and_immutable_ancestor_rows(self):
        db = self.fixture(installed=False, held=False)
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        result = a.install(db, source_commit='b'*40, source_sha256='c'*64,
                           retained_sha256='d'*64, now_ms=1795608000000)
        self.assertEqual(before, db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())
        f.reserve(db, binding=a.BINDING, token=a.EXTRA_TOKEN, stage='F4', kind='PREP',
                  source_sha='c'*64, budget=a.EXTRA, now_ms=1795608000000)
        self.assertEqual(len(a.hold_rows(db)), 7)
        self.assertEqual(a.runtime_binding(db, result), a.BINDING)
        self.assertEqual(db.execute('SELECT gets,response FROM reservations WHERE token=?',
                                   (a.TOKEN,)).fetchone(), (0, 0))
        with self.assertRaises(f.Refused):
            a.install(db, source_commit='b'*40, source_sha256='c'*64,
                      retained_sha256='d'*64, now_ms=1795608000000)

    def test_seven_settlements_keep_full_costs_and_three_consumed_renewals(self):
        db = self.fixture()
        with self.assertRaises(f.Refused): a.prep_holds(db)
        db.execute('UPDATE reservations SET gets=20,response=100000 WHERE token=?', (a.TOKEN,))
        holds = a.prep_holds(db)
        self.assertEqual(len(holds), 7)
        self.assertEqual(sum(v['requests'] for _, v in holds), 80)
        self.assertEqual(sum(v['cpu_millis'] for _, v in holds), 35100000)
        self.assertEqual(dict(holds)[a.EXTRA_TOKEN], a.EXTRA)

    def test_old_or_new_counter_changes_and_unknown_pending_fail(self):
        for token, column, value in ((a.parent.parent.TOKEN, 'gets', 19),
                (a.EXTRA_TOKEN, 'gets', 1), (a.EXTRA_TOKEN, 'response', 1),
                (a.EXTRA_TOKEN, 'reserved', '{}')):
            db = self.fixture()
            db.execute('UPDATE reservations SET '+column+'=? WHERE token=?', (value, token))
            with self.subTest(column=column, token=token), self.assertRaises(f.Refused): a.hold_rows(db)
        db = self.fixture()
        db.execute("INSERT INTO reservations VALUES(?,?,?,?,?,NULL,'PENDING',NULL,?,NULL,0,0)",
            ('e'*64, 'F4', 'PROBE', 'c'*64, f.encoded(f.costs()).decode(), f.ACTIVATED*1000))
        with self.assertRaises(f.Refused): a.hold_rows(db)

    def test_one_cache_connection_reads_all_eight_pins_and_ttl_revalidates(self):
        db = self.fixture()
        with patch.object(a.time, 'monotonic', return_value=100) as clock, \
                patch.object(a, 'authority', wraps=a.authority) as deep:
            for _ in range(1000): self.assertEqual(a.authenticated_deadline(db), a.DEADLINE)
            self.assertEqual(deep.call_count, 1)
            clock.return_value = 115
            a.authenticated_deadline(db)
            self.assertEqual(deep.call_count, 2)
            self.assertEqual(len(a._deadline_records(db)), 8)
            clock.return_value = 114.999
            with self.assertRaises(f.Refused): a.authenticated_deadline(db)

    def test_every_valid_rehashed_witness_change_is_rejected_inside_ttl(self):
        for index in range(8):
            db = self.fixture()
            a.authenticated_deadline(db)
            table = a._deadline_records(db)[index][0]
            fixtures.UTCDeadlineCacheTests.mutable_record(self, db, table, rehash=True)
            with self.subTest(table=table), self.assertRaises(f.Refused): a.authenticated_deadline(db)

    def test_nonfinite_clock_context_drift_and_live_stop_are_not_cached(self):
        db = self.fixture()
        a.authenticated_deadline(db)
        for stamp in (True, math.inf, math.nan):
            with patch.object(a.time, 'monotonic', return_value=stamp), self.assertRaises(f.Refused):
                a.authenticated_deadline(db)
        with patch.dict(os.environ, {c.KEY: c.UTC_NAME}), self.assertRaises(f.Refused):
            a.authenticated_deadline(db)
        db.execute("UPDATE meta SET stop_reason='KEEP_STOP' WHERE id=1")
        with self.assertRaisesRegex(f.Refused, 'STOPPED_RETAINED'):
            f._meta(db, a.BINDING, 1795608000000)

    def test_full_prep_clock_not_renewed_by_new_approval(self):
        self.assertEqual(a.plan()['full_wall_upper_seconds'], 19130)
        a.clock(1795608000, initial=True)
        for stamp in (1795632070, a.PREP_END, True):
            with self.assertRaises(f.Refused): a.clock(stamp, initial=True)
        self.assertEqual(a.FIRST, a.parent.FIRST)
        self.assertEqual(a.PREPARATION_FIRST, a.parent.PREPARATION_FIRST)


if __name__ == '__main__': unittest.main()
