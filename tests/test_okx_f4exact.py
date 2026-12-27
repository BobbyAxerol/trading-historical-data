"""Generated SQLite/card/routing fixtures only; no original IO or containers."""
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4exact as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64)

class ExactSuccessor(unittest.TestCase):
    def test_explicit_routing_new_pair_same_original_stage_worker_and_hard_end(self):
        with patch.dict(os.environ,{c.KEY:c.EXACT_NAME}):
            self.assertIs(c.authority_module(c.EXACT_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-136-2g','native-137-1g'))
            self.assertEqual(c.context()['stage'],c.CONTROL/'f4-stage-10')
            self.assertTrue(a.parent.selected());self.assertEqual(a.expected()['worker_old_cpu_seconds'],240)
            self.assertEqual(a.DEADLINE,a.parent.DEADLINE)

    def test_exact_new_and_derived_caps_keep_all_old_costs_and_zero_new_gets(self):
        self.assertEqual(a.PREP,f.costs(cpu_millis=3000000,read_bytes=50*f.GIB,output_bytes=4*f.GIB))
        for name in ('FINITE_CAPS','WHOLE_CAPS','PRICING_PREP'):
            self.assertEqual(getattr(a,name),{k:getattr(a.parent,name)[k]+a.PREP[k] for k in a.PREP})
        self.assertEqual(a.STAGE_CAP,(204300000,3614214979584,144418275328))
        self.assertNotIn(a.TOKEN,(a.parent.TOKEN,a.CPU_TOKEN,a.WORKER_TOKEN))
        value=a.whole_plan();self.assertEqual(value['cpu_millis'],2830000)
        self.assertEqual(value['read_bytes'],485*f.GIB//10)
        self.assertEqual(value['output_bytes'],3760*1024**2);self.assertEqual(value['wall_seconds'],5520)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT,996)

    def test_card_rejects_type_coercion_new_market_extra_start_and_reset(self):
        a.validate(body())
        for key,value in (('new_gets',False),('new_market_starts',1),('max_offline_starts',5),
            ('native_numbers',[138,139]),('old_costs_reset',True),('retained_wait_seconds',0),
            ('ram_window_seconds',901),('old_rows_sha256','f'*64)):
            wrong=dict(body(),**{key:value})
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)

    def test_fixed_old_clock_and_shared_new900_window_no_reset(self):
        a.clock(a.WAIT_END-1,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.WAIT_END,initial=True)
        first=a.WAIT_END-1000;a.ram_clock(first,first+900,first+899)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+901,first)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+900,first+900)

    def test_authority_is_immutable_exact_parent_only(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.EXACT_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authority(db)[0],body())
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)
            with patch.object(a.parent,'authority',return_value=({},'f'*64)),self.assertRaises(f.Refused):a.authority(db)

    def test_sparse_shared_checks_parent_without_financial_tables(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.EXACT_NAME}):
            pin=immutable_record(db,a.parent.TABLE,{'retained':'unchanged'})
            with patch.object(a,'OLD_AUTHORITY',pin):
                immutable_record(db,a.TABLE,body())
                with patch.object(a.parent,'shared_caps',return_value={'checked':True}) as prior:
                    self.assertEqual(a.shared_caps(db,now_ms=1,base={},complete=False),{'checked':True})
                    prior.assert_called_once()
            with self.assertRaises(f.Refused):a.shared_caps(db,now_ms=1,base={},complete=False)

    def test_two_row_snapshot_retains_sixteen_parent_fence_every_call(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.EXACT_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)),\
            patch.object(a.parent.parent,'authenticated_deadline',return_value=a.DEADLINE) as ancestor:
            immutable_record(db,a.parent.TABLE,{'retained':'parent'})
            immutable_record(db,a.TABLE,body())
            for _ in range(2):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(ancestor.call_count,2)
            with patch.object(a.parent.parent,'authenticated_deadline',return_value=a.DEADLINE+1),self.assertRaises(f.Refused):a.authenticated_deadline(db)

    def test_settlement_keeps_full_failed_old_and_full_new_preparation(self):
        with patch.object(a,'pending'),patch.object(f,'settle') as settle:
            a.settle_preparation(None,now_ms=1)
        calls=[call.kwargs for call in settle.call_args_list]
        self.assertEqual(len(calls),4)
        self.assertEqual(calls[2]['token'],a.parent.TOKEN)
        self.assertEqual(calls[2]['actual'],a.parent.PREP);self.assertEqual(calls[2]['outcome'],'FAILED')
        self.assertEqual(calls[3]['actual'],a.PREP);self.assertEqual(calls[3]['outcome'],'PASS')
        self.assertNotIn(a.WORKER_TOKEN,[call['token'] for call in calls])

    def test_pricing_exact_policy_registration_does_not_remove_ancestors(self):
        from tools.okx_overnight.f4full_pricing import recovery_policies
        policies=recovery_policies();self.assertIn(a,policies);self.assertIn(a.parent,policies)

    def test_full_original_rows_and_pending_holds_are_not_only_counted(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,state,reserved)')
            holds={'a','b'}
            db.executemany('INSERT INTO reservations VALUES(?,?,?)',[(v,'PENDING','unchanged') for v in sorted(holds)])
            pin=hashlib.sha256(f.encoded(a.old_rows(db))).hexdigest()
            with patch.object(a.parent,'ROWS',pin),patch.object(a,'original_holds',return_value=holds):
                a.old_pending(db);db.execute("UPDATE reservations SET reserved='drift' WHERE token='a'")
                with self.assertRaises(f.Refused):a.old_pending(db)

    def test_real_selected_freezer_and_controller_dispatch(self):
        if os.environ.get(c.KEY)!=c.EXACT_NAME:
            self.assertIn(c.EXACT_NAME,c.CPU_CONTEXTS);return
        from tools import f4_cpu_chain_20261126 as chain
        from tools.okx_overnight import f4rewindow_control as control,f4_production18_native as native
        self.assertIs(chain.a,a);self.assertIs(control.a,a)
        self.assertEqual(control.command('freeze_a')[-2:],('136','2'))
        self.assertEqual(control.command('native_b')[-2:],('137','1'))
        self.assertEqual(native.folder_for(136,2),c.context()['root']/'native-136-2g')
        self.assertEqual(native.DOC,a.EXECUTION_DOC)
        self.assertIn('tests.test_okx_f4binding_continuation',native.NEW)
        self.assertIn('tests.test_okx_f4exact',native.NEW)

if __name__=='__main__':unittest.main()
