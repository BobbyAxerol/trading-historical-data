"""Generated SQLite authority only: no host ledger, daemon, native or network."""
import hashlib
import sqlite3
import unittest
from unittest.mock import patch
from tests import test_okx_f4_production18_recovery as previous
from tools.okx_overnight import f4_production19_pair as p


class PairTests(unittest.TestCase):
    def setUp(self):
        self.base=previous.RecoveryTests();self.base.setUp();self.addCleanup(self.base.doCleanups)
        self.base.install();self.db=self.base.db;self.now=self.base.now;self.binding=self.base.binding
        p.finite.settle(self.db,binding=self.binding,token=p.old.TOKEN,actual=p.old.PREP,
            outcome='BLOCKED',fault='FIXTURE',now_ms=self.now)
        self.raw=b'generated-pair700'
        self.base.base.stack.enter_context(patch.object(p,'PROPOSAL_SHA256',hashlib.sha256(self.raw).hexdigest()))

    def install(self,**changes):
        return p.install(self.db,**dict(dict(binding=self.binding,source_sha256='7'*64,
            proposal_raw=self.raw,failed5_result_sha256=p.FAILED5,now_ms=self.now),**changes))

    def test_distinct700_keeps_full1500_and800_and_both_old_records(self):
        before=p.finite.status(self.db,binding=self.binding,now_ms=self.now)
        rows=self.db.execute('SELECT * FROM '+p.old.TABLE).fetchall()
        self.install();after=p.finite.status(self.db,binding=self.binding,now_ms=self.now)
        for key in p.PREP:self.assertEqual(after['charged'][key],before['charged'][key]+p.PREP[key])
        self.assertEqual(rows,self.db.execute('SELECT * FROM '+p.old.TABLE).fetchall())
        self.assertEqual(after['new_worker_starts'],before['new_worker_starts'])
        with patch.object(previous.old.c.time,'time',return_value=self.now/1000):
            self.assertEqual(previous.old.c.effective_max(self.db),7)

    def test_card_failed5_clock_and_binding_are_exact_before_reservation(self):
        for change in (dict(proposal_raw=b'wrong'),dict(failed5_result_sha256='0'*64),
                dict(now_ms=p.night.DEADLINE*1000),dict(binding='0'*64)):
            with self.subTest(change=change),self.assertRaises(p.finite.Refused):self.install(**change)
        self.assertFalse(p.present(self.db))
        self.assertEqual(p.finite.status(self.db,binding=self.binding,now_ms=self.now)['pending'],0)

    def test_no_second_activation_or_record_mutation(self):
        self.install()
        with self.assertRaises(p.finite.Refused):self.install()
        for sql in ('UPDATE '+p.TABLE+' SET body=body','DELETE FROM '+p.TABLE):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_pending_required_not_an_eighth_start_after_failure(self):
        self.install()
        self.assertEqual(p.pending(self.db,now_ms=self.now)['profiles'],[[6,2],[7,1]])
        p.finite.settle(self.db,binding=self.binding,token=p.TOKEN,actual=p.PREP,
            outcome='BLOCKED',fault='TEST',now_ms=self.now)
        with self.assertRaises(p.finite.Refused):p.pending(self.db,now_ms=self.now)
        with self.assertRaises(p.finite.Refused):previous.old.c.effective_max(self.db)

    def test_unsettled800_cannot_be_adopted(self):
        self.db.execute("UPDATE reservations SET state='PENDING' WHERE token=?",(p.old.TOKEN,))
        with self.assertRaises(p.finite.Refused):self.install()

    def test_no_new_get_market_caps_or_clocks(self):
        self.install();value=p.authority(self.db)
        self.assertEqual(value['deadline_epoch'],p.night.DEADLINE)
        self.assertEqual(p.PREP['cpu_millis'],700000)
        self.assertEqual(p.PREP['requests'],0)
        self.assertEqual(p.PREP['response_bytes'],0)
        self.assertEqual(p.finite.effective_stages(self.db)['F4'],p.old.original.STAGE_CAP)
        self.assertEqual(p.finite.policy()['max_new_worker_starts'],3)


if __name__=='__main__':unittest.main()
