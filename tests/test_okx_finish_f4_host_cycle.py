"""Generated envelope tests are NOT actual Docker/source/ledger evidence."""
from copy import deepcopy
from pathlib import Path
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_host_cycle as h


class HostCycleEnvelopeTests(unittest.TestCase):
    def values(self):
        reg=dict(mode='canary',cycle_sha256='c'*64,source_zip_sha256='s'*64)
        result=dict(status='F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE',
            mode='canary',cycle='c'*64,container_id='d'*64,registration_sha256='r'*64,
            source_zip_sha256='s'*64,consumer_released=False,accepted_frontier_advanced=False,commissioned=False)
        terminal=dict(status='F4_SUBSTAGE_ACTUAL_CLEAN_TERMINAL_NOT_COMMISSIONING',
            mode='canary',container_id='d'*64,registration_sha256='r'*64,result=deepcopy(result),
            commissioned=False,permanent_updater=False,cpu_seconds_upper_bound=30,
            cpu_basis='LAST_ACTUAL_ONE_CPU_SAMPLE_PLUS_ELAPSED_NOT_FAKE_FINAL_COUNTER',
            daily_work_settlement_required=True,whole_f4_settlement_required=True)
        return reg,result,terminal

    def check(self,result,terminal,reg):
        return h.envelope(result,terminal,reg,registration_pin='r'*64,cid='d'*64)

    def test_content_helpers_do_not_grant_release_and_keep_both_leases_pending(self):
        reg,result,terminal=self.values();self.assertIsNone(self.check(result,terminal,reg))
        for key in ('daily_work_settlement_required','whole_f4_settlement_required'):
            bad=dict(terminal,**{key:False})
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(result,bad,reg)

    def test_source_cycle_identity_mode_and_false_flags_cannot_be_substituted(self):
        for key,value in (('source_zip_sha256','x'*64),('cycle','x'*64),('mode','scheduled'),
                ('container_id','x'*64),('consumer_released',True),('commissioned',True),
                ('accepted_frontier_advanced',True),('registration_sha256','x'*64)):
            reg,result,terminal=self.values();result[key]=value;terminal['result']=deepcopy(result)
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(result,terminal,reg)

    def test_old_green_receipt_or_running_default_exit_cannot_replace_exact_terminal(self):
        for key,value in (('status','RUNNING'),('container_id','other'),('mode','scheduled'),
                ('registration_sha256','other'),('commissioned',True),('permanent_updater',True),
                ('result',{})):
            reg,result,terminal=self.values();terminal[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(result,terminal,reg)

    def test_cost_upper_bound_must_be_positive_finite_and_original_basis(self):
        for cpu in (True,0,-1,float('inf'),float('nan'),None):
            reg,result,terminal=self.values();terminal['cpu_seconds_upper_bound']=cpu
            with self.subTest(cpu=cpu),self.assertRaises(QualificationError):self.check(result,terminal,reg)
        reg,result,terminal=self.values();terminal['cpu_basis']='FAKE_FINAL_COUNTER'
        with self.assertRaises(QualificationError):self.check(result,terminal,reg)

    def test_generated_memory_db_cannot_be_original_ledger(self):
        db=sqlite3.connect(':memory:')
        try:
            with self.assertRaisesRegex(QualificationError,'ORIGINAL_PHYSICAL_DB'):
                h.database(db,Path('/mnt/primus_market_data_01/primus/historical-market-data/state/ledger.sqlite'))
        finally:db.close()


if __name__=='__main__':unittest.main()
