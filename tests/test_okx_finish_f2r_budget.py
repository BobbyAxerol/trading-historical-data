"""Tiny generated SQLite accounting only; never runtime/payload/native access."""
import copy
import json
import sqlite3
import unittest

from tools.okx_overnight import f_finish_budget as old,f_finish_f2r_budget as b


class AdditiveBudgetTests(unittest.TestCase):
    def setUp(self):
        self.old=sqlite3.connect(':memory:',isolation_level=None)
        self.new=sqlite3.connect(':memory:',isolation_level=None)
        self.addCleanup(self.old.close);self.addCleanup(self.new.close)
        now=old.ACTIVATED*1000
        old.create(self.old,binding=b.BINDING,now_ms=now)
        old.reserve(self.old,binding=b.BINDING,token='1'*64,stage='F2',kind='WORKER',source_sha='2'*64,
            budget=old.costs(cpu_millis=60000000),now_ms=now)
        old.settle(self.old,binding=b.BINDING,token='1'*64,actual=old.costs(cpu_millis=60000000),
            outcome='FAILED',fault='UNCLASSIFIED_STOP',now_ms=now+1)
        self.snapshot=dict(meta=list(self.old.execute('SELECT binding,policy,last_ms,stop_reason FROM meta').fetchone()),
            rows=[list(r) for r in self.old.execute('SELECT * FROM reservations ORDER BY rowid')])
        self.raw=b.encoded(self.snapshot);self.auth=b.encoded(b.authority(b.sha(self.raw)))
        b.create(self.new,self.old,authority_raw=self.auth,snapshot_raw=self.raw,
            bootstrap_raw=b.encoded(b.bootstrap()),now_ms=b.FIRST*1000+1)
        self.now=b.FIRST*1000+2

    def finish_prep(self):
        b.settle(self.new,self.old,token=b.PREP_TOKEN,actual=b.PREP,outcome='PASS',now_ms=self.now)
        self.now+=1

    def reserve(self,token='3'*64,kind='WORKER',budget=None):
        return b.reserve(self.new,self.old,token=token,kind=kind,source_sha='4'*64,
            budget=budget or b.costs(cpu_millis=50000000,read_bytes=700*b.GIB,output_bytes=48*b.GIB),now_ms=self.now)

    def test_bootstrap_clock_and_token_adopted_never_restarted(self):
        row=self.new.execute('SELECT token,reserved,started_ms FROM reservations').fetchone()
        self.assertEqual(row,(b.PREP_TOKEN,b.encoded(b.PREP).decode(),b.FIRST*1000))
        self.assertEqual(b.status(self.new,self.old,now_ms=self.now)['new_worker_starts'],0)

    def test_existing_pending_blocks_new_worker(self):
        with self.assertRaisesRegex(old.Refused,'MUST_SETTLE'):self.reserve()

    def test_original_failed_unclassified_is_not_changed_or_refunded(self):
        self.finish_prep();self.reserve()
        self.assertEqual(b.old_prefix(self.old,self.snapshot)['cpu_millis'],60000000)
        self.assertEqual(self.old.execute('SELECT fault FROM reservations').fetchone(),('UNCLASSIFIED_STOP',))
        self.assertEqual(b.status(self.new,self.old,now_ms=self.now)['amended_charged']['cpu_millis'],111500000)

    def test_old_refund_reclassification_or_deleted_row_rejected(self):
        self.finish_prep()
        self.old.execute("UPDATE reservations SET fault='CONTROLLER'")
        with self.assertRaisesRegex(old.Refused,'PREFIX_EXACT'):self.reserve()

    def test_future_original_costs_included_without_rewriting_snapshot(self):
        old.reserve(self.old,binding=b.BINDING,token='5'*64,stage='F4',kind='PREP',source_sha='6'*64,
            budget=old.costs(cpu_millis=600000),now_ms=self.now)
        value=b.status(self.new,self.old,now_ms=self.now)
        self.assertEqual(value['original_charged']['cpu_millis'],60600000)

    def test_original_policy_drift_blocks_even_matching_rows(self):
        self.finish_prep();self.old.execute("UPDATE meta SET policy=?",('9'*64,))
        with self.assertRaisesRegex(old.Refused,'UNCHANGED_AUTHORITY'):self.reserve()

    def test_new_caps_do_not_borrow_original_unspent_headroom(self):
        self.finish_prep()
        with self.assertRaisesRegex(old.Refused,'AGGREGATE_CAPS'):
            self.reserve(budget=b.costs(cpu_millis=60000000))

    def test_new_get_response_never_admitted(self):
        self.finish_prep()
        for budget in (b.costs(requests=1),b.costs(response_bytes=1)):
            with self.assertRaisesRegex(old.Refused,'OFFLINE'):self.reserve(budget=budget)

    def test_backdated_and_deadline_admission_fail(self):
        self.finish_prep()
        for now,reason in ((b.FIRST*1000,'BACKDATED'),(b.DEADLINE*1000,'FIXED_36H')):
            self.now=now
            with self.assertRaisesRegex(old.Refused,reason):self.reserve()

    def test_late_overrun_costs_retained_not_lost(self):
        self.finish_prep();self.reserve()
        b.settle(self.new,self.old,token='3'*64,actual=b.costs(cpu_millis=50000001),outcome='FAILED',
            fault='UNCLASSIFIED_STOP',now_ms=b.DEADLINE*1000+1)
        self.assertEqual(b.totals(self.new)['cpu_millis'],51500001)
        self.assertEqual(b.status(self.new,self.old,now_ms=b.DEADLINE*1000+2)['stop_reason'],'DEADLINE')

    def test_ancestry_failure_during_settlement_keeps_debit_and_stops(self):
        self.finish_prep();self.reserve();self.old.execute("UPDATE reservations SET fault='REPORT'")
        b.settle(self.new,self.old,token='3'*64,actual=b.costs(cpu_millis=50000000),
            outcome='FAILED',fault='HASH',now_ms=self.now)
        self.assertEqual(b.totals(self.new)['cpu_millis'],51500000)
        self.assertEqual(self.new.execute('SELECT stop_reason FROM meta').fetchone()[0],'ORIGINAL_ACCOUNTING_CHANGED')

    def test_only_one_settled_technical_correction_and_no_early_refund(self):
        self.finish_prep();small=b.costs(cpu_millis=1000)
        self.reserve(budget=small)
        b.settle(self.new,self.old,token='3'*64,actual=small,outcome='FAILED',fault='CONTROLLER',now_ms=self.now)
        self.now+=1;self.reserve(token='5'*64,budget=small)
        b.settle(self.new,self.old,token='5'*64,actual=small,outcome='FAILED',fault='CONTROLLER',now_ms=self.now)
        self.now+=1
        with self.assertRaisesRegex(old.Refused,'TECHNICAL_CORRECTION'):self.reserve(token='6'*64,budget=small)

    def test_unclassified_new_failure_does_not_grant_correction(self):
        self.finish_prep();small=b.costs(cpu_millis=1000);self.reserve(budget=small)
        b.settle(self.new,self.old,token='3'*64,actual=small,outcome='FAILED',fault='UNCLASSIFIED_STOP',now_ms=self.now)
        with self.assertRaisesRegex(old.Refused,'TECHNICAL_CORRECTION'):self.reserve(token='5'*64,budget=small)

    def test_double_settle_and_bool_cost_rejected(self):
        self.finish_prep()
        with self.assertRaisesRegex(old.Refused,'ONCE'):
            b.settle(self.new,self.old,token=b.PREP_TOKEN,actual=b.PREP,outcome='PASS',now_ms=self.now)
        with self.assertRaisesRegex(old.Refused,'INTEGER'):self.reserve(budget=dict(cpu_millis=True))

    def test_new_authority_cannot_inflate_any_cap(self):
        db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(db.close)
        changed=json.loads(self.auth);changed['added_caps']['cpu_millis']+=1
        with self.assertRaisesRegex(old.Refused,'EXACT_APPROVED'):
            b.create(db,self.old,authority_raw=b.encoded(changed),snapshot_raw=self.raw,
                bootstrap_raw=b.encoded(b.bootstrap()),now_ms=self.now)


if __name__=='__main__':unittest.main()
