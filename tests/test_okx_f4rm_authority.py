"""Generated accounting only; no original runtime access or worker starts."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4r_recovery as fixtures
from tools.okx_overnight import f4rm_authority as rm,f4r_authority as r,f_finish_budget as finite


class Amendment(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.Recovery();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db;self.fixture.close();self.fixture.acknowledge()
        finite.reserve(self.db,binding=r.BINDING,token=r.TOKEN,stage='F4',kind='PREP',
            source_sha='a'*64,budget=r.PREP,now_ms=self.fixture.now+2)
        finite.settle(self.db,binding=r.BINDING,token=r.TOKEN,actual=r.PREP,outcome='BLOCKED',
            fault='ONGOING_MODE_COST_NOT_QUALIFIED',now_ms=self.fixture.now+3)
        self.raw=b'generated RM card'
        task=patch.object(rm,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());task.start();self.addCleanup(task.stop)

    def install(self):
        return rm.install(self.db,proposal_raw=self.raw,source_sha256='e'*64,now_ms=self.fixture.now+4)

    def test_append_only_original_costs_caps_and_starts_unchanged(self):
        before=finite.status(self.db,binding=r.BINDING,now_ms=self.fixture.now+4)
        self.install();after=finite.status(self.db,binding=r.BINDING,now_ms=self.fixture.now+4)
        self.assertEqual(before,after)
        finite.reserve(self.db,binding=r.BINDING,token=rm.TOKEN,stage='F4',kind='PREP',
            source_sha='e'*64,budget=rm.PREP,now_ms=self.fixture.now+5)
        value,pin=rm.pending(self.db,now_ms=self.fixture.now+6)
        self.assertEqual(value['max_offline_starts'],13);self.assertEqual(rm.WORKER_TOKEN,r.WORKER_TOKEN)
        self.assertEqual(finite.status(self.db,binding=r.BINDING,now_ms=self.fixture.now+6)['new_worker_starts']['F4'],1)

    def test_wrong_card_duplicate_and_closed_parent_tampering_refused(self):
        with self.assertRaises(finite.Refused):rm.install(self.db,proposal_raw=b'wrong',source_sha256='e'*64,now_ms=self.fixture.now+4)
        self.install()
        with self.assertRaises(finite.Refused):self.install()
        self.db.execute('UPDATE reservations SET fault=? WHERE token=?',('changed',r.TOKEN))
        with self.assertRaises(finite.Refused):rm.authority(self.db)

    def test_fixed_deadline_and_no_preparation_as_market_permission(self):
        self.assertEqual(rm.FIRST,r.FIRST);self.assertEqual(rm.DEADLINE,r.DEADLINE)
        with self.assertRaises(finite.Refused):rm.install(self.db,proposal_raw=self.raw,
            source_sha256='e'*64,now_ms=rm.DEADLINE*1000)
        self.install()
        with self.assertRaises(finite.Refused):rm.pending(self.db,now_ms=self.fixture.now+5)

    def test_authority_cannot_be_deleted_or_rewritten(self):
        self.install()
        for sql in ('DELETE FROM '+rm.TABLE,'UPDATE '+rm.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        self.assertEqual(rm.authority(self.db)[0]['inclusive_caps'],rm.CAPS)


if __name__=='__main__':unittest.main()
