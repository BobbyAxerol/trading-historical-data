"""Generated SQLite only. No original reservation, daemon, network or native IO."""
import hashlib
import sqlite3
import unittest
from unittest.mock import patch
from tests import test_okx_f4_production18_native_count as old
from tools.okx_overnight import f4_production18_recovery as r


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.base=old.NativeCountTests();self.base.setUp();self.addCleanup(self.base.doCleanups)
        self.db=self.base.db;self.base.install();self.raw=b'generated-correction'
        self.night=b'generated-night';self.binding=self.base.binding
        self.addCleanup(patch.stopall)
        patch.object(r,'PROPOSAL_SHA256',hashlib.sha256(self.raw).hexdigest()).start()
        patch.object(r.night,'DOC_SHA256',hashlib.sha256(self.night).hexdigest()).start()
        self.now=r.night.FIRST_CORRECTIVE*1000

    def install(self,**changes):
        return r.install(self.db,**dict(dict(binding=self.binding,source_sha256='d'*64,
            proposal_raw=self.raw,night_raw=self.night,previous_results_sha256=['e'*64]*4,
            now_ms=self.now),**changes))

    def test_old_prep_full_blocked_and_distinct800_charged_once(self):
        before=r.finite.status(self.db,binding=self.binding,now_ms=self.now)
        records=self.db.execute('SELECT * FROM '+old.c.TABLE).fetchall()
        result=self.install()
        after=r.finite.status(self.db,binding=self.binding,now_ms=self.now)
        for key in r.PREP:self.assertEqual(after['charged'][key],before['charged'][key]+r.PREP[key])
        self.assertEqual(self.db.execute('SELECT * FROM '+old.c.TABLE).fetchall(),records)
        self.assertEqual(after['new_worker_starts'],before['new_worker_starts'])
        self.assertEqual(r.pending(self.db,now_ms=self.now),result['authority'])
        # This generated historical ledger has its own original observation
        # clock. Wall time after its expired night is NOT fixture authority.
        with patch.object(old.c.time,'time',return_value=self.now/1000):
            self.assertEqual(old.c.effective_max(self.db),6)

    def test_deadline_and_missing_receipt_refuse_before_any_settlement(self):
        for changes in (dict(now_ms=r.night.DEADLINE*1000),dict(night_raw=b'wrong'),
                dict(previous_results_sha256=[]),dict(proposal_raw=b'wrong')):
            with self.subTest(changes=changes),self.assertRaises(r.finite.Refused):self.install(**changes)
        self.assertEqual(self.db.execute('SELECT state FROM reservations WHERE token=?',
            (r.packet.TOKEN,)).fetchone()[0],'PENDING')
        self.assertFalse(r.present(self.db))

    def test_no_second_activation_refund_or_record_edit(self):
        self.install()
        with self.assertRaises(r.finite.Refused):self.install()
        for sql in ('UPDATE '+r.TABLE+' SET body=body','DELETE FROM '+r.TABLE):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_pending800_and_fixed_cutoff_required_after_install(self):
        self.install()
        with self.assertRaises(r.finite.Refused):r.pending(self.db,now_ms=r.night.DEADLINE*1000)
        r.finite.settle(self.db,binding=self.binding,token=r.TOKEN,actual=r.PREP,
            outcome='BLOCKED',fault='TEST_RETAINED',now_ms=self.now)
        with self.assertRaises(r.finite.Refused):r.pending(self.db,now_ms=self.now)

    def test_old_limits_and_three_market_starts_never_changed(self):
        self.install()
        self.assertEqual(r.finite.effective_stages(self.db)['F4'],r.original.STAGE_CAP)
        self.assertEqual(r.finite.policy()['max_new_worker_starts'],3)
        self.assertEqual(r.PREP['requests'],r.PREP['response_bytes'])
        self.assertEqual(r.PREP['requests'],0)


if __name__=='__main__':unittest.main()
