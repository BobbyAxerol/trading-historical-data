"""Generated clock/sparse fixtures; no originals, containers or provider IO."""
import hashlib
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from tools.okx_overnight import f4cpuclock as a,f4cpu as cpu,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record
from tests.test_okx_f4mirror import sparse
from tests.test_okx_f4cpu import body as cpu_body

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,
    retained_sha256='c'*64,reservation_rows_sha256='d'*64)

class Clock(unittest.TestCase):
    def test_exact_clock_context_new_root_same_original_tokens_and_starts(self):
        with patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_NAME}):
            self.assertIs(c.authority_module(c.CPU_CLOCK_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-132-2g','native-133-1g'))
            self.assertNotEqual(c.context()['root'],c.CONTROL/cpu.ROOT_NAME)
            self.assertEqual(c.context()['stage'],c.CONTROL/'f4-stage-10')
            self.assertEqual((a.TOKEN,a.CPU_TOKEN,a.WORKER_TOKEN),(cpu.TOKEN,cpu.CPU_TOKEN,cpu.WORKER_TOKEN))
        self.assertFalse(a.permits_extra_hold(None))
        for key in ('PREP','SUPPLEMENT','FINITE_CAPS','WHOLE_CAPS','STAGE_CAP','DAY_CAPS','DATED_CAPS','PRICING_PREP'):
            self.assertEqual(getattr(a,key),getattr(cpu,key))

    def test_new_fixed_clock_does_not_mutate_or_bypass_original_clock(self):
        a.clock(cpu.PREP_END+1,initial=True)
        with self.assertRaises(f.Refused):cpu.clock(cpu.PREP_END+1)
        self.assertEqual(a.WAIT_END,1795723200);self.assertEqual(a.PREP_END,1795734000)
        for value in (True,float('nan'),float('inf'),a.WAIT_END):
            with self.subTest(value=value),self.assertRaises(f.Refused):a.clock(value,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END)

    def test_no_clock_quota_wait_start_or_cost_mutation(self):
        a.validate(body())
        for key,value in (('wait_end_epoch',a.WAIT_END+1),('retained_wait_seconds',0),
            ('new_financial_reservations',False),('new_financial_reservations',1),
            ('max_native_starts',5),('old_costs_reset',True),('combined_cpu_millis',12000001)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)

    def test_one_ram_window_is_not_restarted_for_second_profile(self):
        first=a.WAIT_END-1000;a.ram_clock(first,first+900,first+899)
        for end,now in ((first+901,first),(first+900,first+900),(first+900,first-1),(first+900,True)):
            with self.assertRaises(f.Refused):a.ram_clock(first,end,now)

    def test_generated_clock_record_authenticates_parent_and_rejects_wrong_pin(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_NAME}),\
                patch.object(cpu,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authority(db)[0],body())
            with patch.object(cpu,'authority',return_value=({},'e'*64)):
                with self.assertRaises(f.Refused):a.authority(db)
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)

    def test_sparse_report_authenticates_clock_without_financial_only_tables(self):
        from tools.okx_overnight import n04_budget as daily,f4now_day as day
        with sparse() as db,patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_NAME}),patch.object(day,'a',a):
            mirror_pin=db.execute('SELECT sha256 FROM '+cpu.parent.TABLE).fetchone()[0]
            with patch.object(cpu,'OLD_AUTHORITY',mirror_pin):
                cpu_pin=immutable_record(db,cpu.TABLE,cpu_body())
                with patch.object(a,'OLD_AUTHORITY',cpu_pin):
                    immutable_record(db,a.TABLE,body())
                    state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=a.terms.START_MS)
                    self.assertEqual(state['pending_reservations'],0)
                    self.assertEqual(state['caps'],a.terms.EXCEPTION)
                    db.execute('DROP TABLE '+cpu.TABLE)
                    with self.assertRaises(Exception):daily.status(db,binding='a'*64,policy='b'*64,now_ms=a.terms.START_MS)

    def test_retained_clock_accounting_has_no_extra_grant(self):
        self.assertEqual(a.RETAINED_TOTAL_WAIT,8034)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_TOTAL_WAIT,6366)
        self.assertEqual(a.expected()['new_market_starts'],0)
        self.assertEqual(a.expected()['retained_test_count'],1692)
        self.assertEqual(a.whole_plan(),cpu.whole_plan())
        from tools.okx_overnight.f4full_pricing import recovery_policies
        self.assertIn(a,recovery_policies())

    def test_retained_missing_or_mutated_files_refuse_before_activation(self):
        from tools.okx_overnight import f4cpuclock_control as ctl
        with TemporaryDirectory() as folder,patch.object(ctl,'RETAINED_FOLDER',Path(folder)):
            with self.assertRaises(f.Refused):ctl.retained()
            for key in ctl.PINS:Path(folder,key).write_bytes(b'mutated')
            with self.assertRaises(f.Refused):ctl.retained()

    def test_full_upper_settlement_retains_exact_failed_and_old_preps(self):
        with patch.object(a,'pending'),patch.object(f,'settle') as settled:
            a.settle_preparation(None,now_ms=123)
            calls=[v.kwargs for v in settled.call_args_list]
            self.assertEqual([v['token'] for v in calls],[cpu.parent.parent.parent.TOKEN,cpu.parent.parent.TOKEN,cpu.TOKEN])
            self.assertEqual([v['actual']['cpu_millis'] for v in calls],[3600000,5000000,5000000])
            self.assertEqual(calls[0]['outcome'],'FAILED')
            self.assertEqual(calls[0]['fault'],'F4_PRIOR_MATCHING_CPU_PHASE_STOP')

if __name__=='__main__':unittest.main()
