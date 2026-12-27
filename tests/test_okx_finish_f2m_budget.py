"""Generated accounting ancestry only; no live ledger, payload or native IO."""
import json
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2m_budget as b,f_finish_f2r_budget as prior
from tests.test_okx_finish_f2r_budget import AdditiveBudgetTests

class MonitorRecoveryBudgetTests(unittest.TestCase):
    def setUp(self):
        AdditiveBudgetTests.setUp(self)
        prior.settle(self.new,self.old,token=prior.PREP_TOKEN,actual=prior.PREP,outcome='PASS',now_ms=self.now)
        self.now+=1;budget=prior.costs(cpu_millis=58500000,read_bytes=760*b.GIB,output_bytes=52*b.GIB)
        prior.reserve(self.new,self.old,token='3'*64,kind='WORKER',source_sha='4'*64,budget=budget,now_ms=self.now)
        prior.settle(self.new,self.old,token='3'*64,actual=budget,outcome='FAILED',fault='UNCLASSIFIED_STOP',now_ms=self.now)
        original=dict(meta=self.old.execute('SELECT binding,policy,last_ms,stop_reason FROM meta').fetchall(),
            rows=self.old.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())
        first=dict(meta=self.new.execute('SELECT * FROM meta').fetchall(),
            rows=self.new.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())
        self.snapshot={'original-accounting.json':b.encoded(original).decode(),
            'first-recovery-accounting.json':b.encoded(first).decode()}
        pins={k:b.sha(v.encode()) for k,v in self.snapshot.items()}
        value=dict(added_caps=b.CAPS,amended_whole_caps=b.WHOLE,first_prep_epoch=b.FIRST,
            deadline_epoch=b.DEADLINE,predecessor_snapshot_sha256=pins,max_new_data_worker_starts=1,
            old_settlements_immutable=True)
        auth=b.encoded(value)
        overrides=patch.multiple(b,SNAPSHOTS=pins,AUTHORITY_SHA=b.sha(auth));overrides.start();self.addCleanup(overrides.stop)
        self.third=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(self.third.close)
        self.dbs=(self.old,self.new);self.now=int(b.FIRST*1000)+1
        b.create(self.third,self.dbs,authority_raw=auth,snapshot_raw=b.encoded(self.snapshot),
            bootstrap_raw=b.encoded(b.bootstrap()),now_ms=self.now)
    def prep(self):
        b.settle(self.third,self.dbs,token=b.PREP_TOKEN,actual=b.PREP,outcome='PASS',now_ms=self.now)
    def reserve(self,token='5'*64,budget=None):
        b.reserve(self.third,self.dbs,token=token,kind='WORKER',source_sha='6'*64,
            budget=budget or b.costs(cpu_millis=1000),now_ms=self.now)
    def test_prep_adopted_and_both_old_debits_preserved(self):
        value=b.status(self.third,self.dbs,now_ms=self.now)
        self.assertEqual(value['prior_charged']['cpu_millis'],120000000)
        self.assertEqual(value['charged'],b.PREP);self.assertEqual(value['new_worker_starts'],0)
        self.assertEqual(b.WHOLE['cpu_millis'],300000000)
    def test_pending_prep_blocks_worker(self):
        with self.assertRaisesRegex(Exception,'SETTLED'):self.reserve()
    def test_no_second_new_worker_even_allowlisted_fault(self):
        self.prep();self.reserve()
        b.settle(self.third,self.dbs,token='5'*64,actual=b.costs(cpu_millis=1000),outcome='FAILED',fault='CONTROLLER',now_ms=self.now)
        with self.assertRaisesRegex(Exception,'NO_RETRY'):self.reserve(token='7'*64)
    def test_first_recovery_refund_or_reclassification_detected(self):
        self.prep();self.new.execute("UPDATE reservations SET fault='CONTROLLER' WHERE kind='WORKER'")
        with self.assertRaisesRegex(Exception,'IMMUTABLE'):self.reserve()
    def test_original_refund_or_reclassification_detected(self):
        self.prep();self.old.execute("UPDATE reservations SET fault='CONTROLLER'")
        with self.assertRaisesRegex(Exception,'PREFIX_EXACT'):self.reserve()
    def test_fixed_old_deadline_not_new_thirty_six_hours(self):
        self.prep();self.now=b.DEADLINE*1000
        with self.assertRaisesRegex(Exception,'DEADLINE'):self.reserve()
    def test_no_borrow_or_get(self):
        self.prep()
        for budget in (b.costs(cpu_millis=60000000),b.costs(requests=1)):
            with self.assertRaises(Exception):self.reserve(budget=budget)
    def test_future_measured_settlement_does_not_refund_old_rows(self):
        self.prep();self.reserve(budget=b.costs(cpu_millis=10000))
        b.settle(self.third,self.dbs,token='5'*64,actual=b.costs(cpu_millis=2000),outcome='FAILED',fault='CONTROLLER',now_ms=self.now)
        self.assertEqual(b.totals(self.third)['cpu_millis'],1502000)
        self.assertEqual(b.predecessor_totals(self.dbs,self.snapshot)['cpu_millis'],120000000)
    def test_unknown_ancestry_settlement_still_records_and_hard_stops(self):
        self.prep();self.reserve();self.new.execute("UPDATE reservations SET fault='CONTROLLER' WHERE kind='WORKER'")
        b.settle(self.third,self.dbs,token='5'*64,actual=b.costs(cpu_millis=1000),outcome='FAILED',fault='HASH',now_ms=self.now)
        self.assertEqual(self.third.execute('SELECT stop_reason FROM meta').fetchone()[0],'PRIOR_ACCOUNTING_DRIFT')

if __name__=='__main__':unittest.main()
