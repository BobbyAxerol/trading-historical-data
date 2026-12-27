"""Generated ledgers only: FINISH retains predecessors and cannot grant IO."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch

from tests.test_okx_f4rm_authority import Amendment as RMFixture
from tools.okx_overnight import f4finish_authority as f,f4rm_authority as rm,f_finish_budget as finite


class Authority(unittest.TestCase):
    def setUp(self):
        self.fixture=RMFixture();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db;self.now=self.fixture.fixture.now+10
        self.fixture.install()
        finite.reserve(self.db,binding=f.BINDING,token=rm.TOKEN,stage='F4',kind='PREP',
            source_sha='e'*64,budget=rm.PREP,now_ms=self.now)
        finite.settle(self.db,binding=f.BINDING,token=rm.TOKEN,actual=rm.PREP,outcome='BLOCKED',
            fault='BOUNDED_MODE_PUBLICATION_NOT_QUALIFIED',now_ms=self.now+1)
        self.raw=b'generated FINISH card'
        p=patch.object(f,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());p.start();self.addCleanup(p.stop)

    def install(self):
        return f.install(self.db,proposal_raw=self.raw,source_sha256='c'*64,now_ms=self.now+2)

    def test_approval_is_append_only_no_new_market_or_cost_reset(self):
        before=finite.status(self.db,binding=f.BINDING,now_ms=self.now+2)
        value=self.install()['authority']
        self.assertEqual(before,finite.status(self.db,binding=f.BINDING,now_ms=self.now+2))
        self.assertEqual(value['new_caps']['cpu_millis'],8000000)
        self.assertEqual(value['inclusive_caps']['read_bytes'],160*finite.GIB)
        self.assertEqual(value['allowed_native_pairs'],[[14,15],[16,17]])
        self.assertEqual(value['profiles']['transaction_wall_seconds'],5400)
        self.assertEqual(f.DEADLINE,1795143600);self.assertEqual(f.WORKER_TOKEN,rm.WORKER_TOKEN)

    def test_exact_predecessor_debit_and_card_required(self):
        with self.assertRaises(finite.Refused):f.install(self.db,proposal_raw=b'wrong',source_sha256='c'*64,now_ms=self.now)
        self.db.execute('UPDATE reservations SET fault=? WHERE token=?',('wrong',rm.TOKEN))
        with self.assertRaises(finite.Refused):self.install()

    def test_pending_fixed_end_and_immutable_authority(self):
        self.install()
        with self.assertRaises(finite.Refused):f.pending(self.db,now_ms=self.now+3)
        finite.reserve(self.db,binding=f.BINDING,token=f.TOKEN,stage='F4',kind='PREP',
            source_sha='c'*64,budget=f.PREP,now_ms=self.now+3)
        self.assertEqual(f.pending(self.db,now_ms=self.now+4)[0]['prep_reservation'],f.PREP)
        for sql in ('DELETE FROM '+f.TABLE,'UPDATE '+f.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        with self.assertRaises(finite.Refused):f.pending(self.db,now_ms=f.DEADLINE*1000)
        with self.assertRaises(finite.Refused):self.install()


if __name__=='__main__':unittest.main()
