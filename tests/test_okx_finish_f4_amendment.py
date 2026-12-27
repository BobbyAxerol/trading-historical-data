import hashlib
import sqlite3
import unittest
from unittest.mock import patch

from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight import f_finish_f4_amendment as m


class Amendment(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:', isolation_level=None)
        self.addCleanup(self.db.close);self.binding='a'*64
        f.create(self.db,binding=self.binding,now_ms=m.FIRST*1000)
        self.raw=b'test approved document'
        self.pin=hashlib.sha256(self.raw).hexdigest()

    def install(self):
        with patch.object(m,'PROPOSAL_SHA256',self.pin):
            return m.install(self.db,binding=self.binding,source_sha256='b'*64,
                proposal_raw=self.raw,now_ms=m.FIRST*1000+1)

    def test_original_policy_bytes_unchanged(self):
        before=f.policy_sha();self.install()
        self.assertEqual(f.policy_sha(),before)
        self.assertEqual(f.STAGES['F4'][0],15000000)
        self.assertEqual(self.db.execute('SELECT policy FROM meta').fetchone()[0],before)

    def test_exact_card_only(self):
        with self.assertRaises(f.Refused):
            m.install(self.db,binding=self.binding,source_sha256='b'*64,
                proposal_raw=b'wrong',now_ms=m.FIRST*1000)

    def test_original_caps_without_amendment(self):
        self.assertEqual(f.effective_stages(self.db),f.STAGES)
        with self.assertRaises(f.Refused):
            f.reserve(self.db,binding=self.binding,token='c'*64,stage='F4',kind='PREP',
                source_sha='d'*64,budget=f.costs(cpu_millis=16000000),now_ms=m.FIRST*1000+1)

    def test_amended_reserve_settle_status_same_original_database(self):
        self.install()
        with patch.object(m,'PROPOSAL_SHA256',self.pin):
            f.reserve(self.db,binding=self.binding,token='c'*64,stage='F4',kind='PREP',
                source_sha='d'*64,budget=f.costs(cpu_millis=16000000),now_ms=m.FIRST*1000+2)
            f.settle(self.db,binding=self.binding,token='c'*64,actual=f.costs(cpu_millis=16000000),
                outcome='PASS',now_ms=m.FIRST*1000+3)
            status=f.status(self.db,binding=self.binding,now_ms=m.FIRST*1000+4)
            self.assertIsNone(status['stop_reason'])
            self.assertEqual(status['per_stage']['F4']['cpu_millis'],16000000)
            self.assertEqual(status['effective_stage_caps']['F4'],m.STAGE_CAP)
            self.assertEqual(status['new_worker_starts']['F4'],0)

    def test_record_immutable(self):
        self.install()
        for sql in ('UPDATE '+m.TABLE+' SET body=body', 'DELETE FROM '+m.TABLE):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_cannot_renew_fixed_clock(self):
        with patch.object(m,'PROPOSAL_SHA256',self.pin),self.assertRaises(f.Refused):
            m.install(self.db,binding=self.binding,source_sha256='b'*64,
                proposal_raw=self.raw,now_ms=m.DEADLINE*1000)

    def test_no_second_install(self):
        self.install()
        with patch.object(m,'PROPOSAL_SHA256',self.pin),self.assertRaises(f.Refused):self.install()
