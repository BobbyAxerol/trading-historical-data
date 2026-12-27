"""Generated original-ledger M4 authority tests, never runtime admission."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4complete_m4_authority as a,f_finish_budget as finite


class BridgeRecovery(unittest.TestCase):
    def setUp(self):
        from tests.test_okx_f4complete_m3 import ManagerCorrection
        self.fixture=ManagerCorrection();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.install();self.db=self.fixture.db;self.now=self.fixture.now+30
        _,parent_pin=a.parent.authority(self.db)
        for token,budget in a.parent.prep_holds():
            finite.settle(self.db,binding=a.BINDING,token=token,actual=budget,
                outcome='PASS',now_ms=self.now)
        finite.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now+1)
        self.raw=b'generated exact M4 card'
        for name,value in (('PROPOSAL',hashlib.sha256(self.raw).hexdigest()),('PARENT_SHA',parent_pin)):
            task=patch.object(a,name,value);task.start();self.addCleanup(task.stop)

    def close(self):
        finite.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,
            now_ms=self.now+2)

    def install(self):
        return a.install(self.db,proposal_raw=self.raw,source_sha256='b'*64,
            preget_proof_sha256='c'*64,now_ms=self.now+3)

    def test_pending_predecessor_blocks_new_authority(self):
        with self.assertRaises(finite.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_full_closeout_and_caps_append_without_refund_or_policy_rewrite(self):
        self.close();before=finite.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        result=self.install();after=finite.status(self.db,binding=a.BINDING,now_ms=self.now+4)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        self.assertEqual(a.authority(self.db)[1],result['sha256'])
        self.assertEqual(json.loads(self.db.execute('SELECT actual FROM reservations WHERE token=?',
            (a.OLD_FINITE,)).fetchone()[0]),dict(a.OLD_BUDGET,requests=0,response_bytes=0))

    def test_only_exact_stage3_successor_one_start_no_market_retry(self):
        self.close();self.install()
        for token in ('e'*64,a.WORKER_TOKEN):
            if token!=a.WORKER_TOKEN:
                with self.assertRaises(finite.Refused):finite.reserve(self.db,binding=a.BINDING,token=token,
                    stage='F4',kind='WORKER',source_sha='f'*64,budget=finite.costs(cpu_millis=1),now_ms=self.now+4)
            else:finite.reserve(self.db,binding=a.BINDING,token=token,stage='F4',kind='WORKER',
                source_sha='f'*64,budget=finite.costs(cpu_millis=1),now_ms=self.now+4)
        finite.settle(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=finite.costs(cpu_millis=1),
            outcome='BLOCKED',fault='TEST_FAILURE',now_ms=self.now+5)
        with self.assertRaises(finite.Refused):finite.reserve(self.db,binding=a.BINDING,token='d'*64,
            stage='F4',kind='WORKER',source_sha='f'*64,budget=finite.costs(),now_ms=self.now+6)

    def test_wrong_failure_cost_or_network_cannot_be_reclassified(self):
        self.close()
        for sql in ("UPDATE reservations SET gets=1 WHERE token=?",
                "UPDATE reservations SET fault='OTHER' WHERE token=?"):
            self.db.execute(sql,(a.OLD_FINITE,))
            with self.assertRaises(finite.Refused):self.install()
            self.db.execute('UPDATE reservations SET gets=0,fault=? WHERE token=?',(a.FAULT,a.OLD_FINITE))

    def test_fixed_end_one_authority_and_no_second_install(self):
        self.close();self.install()
        with self.assertRaises(finite.Refused):self.install()
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        self.assertEqual(a.PREP_END,1795104000);self.assertEqual(a.DEADLINE,1795316400)
        self.assertTrue(all(a.RETAINED[k]+a.NEW[k]<=a.CAPS[k] for k in a.NEW))


if __name__=='__main__':unittest.main()
