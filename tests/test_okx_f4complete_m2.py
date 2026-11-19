"""Generated M2 authority and exact arithmetic; no runtime IO/market waiver."""
import hashlib
import os
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4complete_m as previous
from tools.okx_overnight import f4complete_m2_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as finite,f4complete_measurement_budget as b


class ArithmeticCorrection(unittest.TestCase):
    def setUp(self):
        self.fixture=previous.MeasurementCorrection();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.install();self.db=self.fixture.db;self.now=self.fixture.now+20
        self.raw=b'generated M2 approval'
        task=patch.object(a,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());task.start();self.addCleanup(task.stop)

    def install(self):
        return a.install(self.db,proposal_raw=self.raw,source_sha256='d'*64,now_ms=self.now)

    def test_append_only_same_hold_same_clocks_and_no_policy_or_debit_change(self):
        before=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        old=self.db.execute('SELECT body,sha256 FROM '+a.parent.TABLE).fetchall()
        value=self.install()['authority']
        self.assertEqual(before,finite.status(self.db,binding=a.BINDING,now_ms=self.now))
        self.assertEqual(old,self.db.execute('SELECT body,sha256 FROM '+a.parent.TABLE).fetchall())
        self.assertEqual(value['actual_native_starts_max'],7)
        self.assertEqual(value['max_offline_starts'],25)
        self.assertEqual(value['measurement_starts_max'],2)
        self.assertEqual(value['prep_end_epoch'],1795084200)
        self.assertEqual(value['deadline_epoch'],1795230000)
        self.assertEqual(value['measurement_cpu_seconds'],150)
        self.assertEqual(value['measurement_read_bytes'],8*1024**3)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_expired_or_wrong_approval_cannot_activate(self):
        for raw,now in ((b'wrong',self.now),(self.raw,a.PREP_END*1000)):
            with self.subTest(now=now),self.assertRaises(finite.Refused):
                a.install(self.db,proposal_raw=raw,source_sha256='d'*64,now_ms=now)

    def test_original_bad_maximum_is_not_relabelled_fit(self):
        old=2*1024**3+2824874864+2884155070
        original=128*1024**2+1024**3+old+4*1024**3+12*1024**3
        self.assertEqual(original,26244342318)
        self.assertGreater(original,a.PREP['read_bytes'])
        self.assertEqual(a.expected('a'*64)['prior_preflight_stop']['model_read_bytes'],original)

    def model(self):
        return dict(cpu_millis=850562,read_bytes=2*1024**3+2824874864+2884155070+2824956812)

    def test_exact_all_old_and_full_new_bounds_fit_without_refund(self):
        result=b.m2_bounds(self.model(),retained_bytes=10129408,before_native=True)
        self.assertEqual(result['cpu_bound_millis'],1970562)
        self.assertEqual(result['read_bound_bytes'],24774331834)
        self.assertEqual(result['output']['aggregate_bound_bytes'],261787648)
        self.assertFalse(result['financial_prep_discounted']);self.assertFalse(result['source_control_reserves_renewed'])

    def test_any_cost_or_output_growth_can_refuse_before_start(self):
        for costs,size in ((dict(self.model(),cpu_millis=880001),10129408),
                (dict(self.model(),read_bytes=self.model()['read_bytes']+1024**3),10129408),
                (self.model(),17*1024**2)):
            with self.subTest(costs=costs,size=size),self.assertRaises(finite.Refused):
                b.m2_bounds(costs,retained_bytes=size,before_native=True)

    def test_measurement_smaller_but_no_cap_change_to_original_m(self):
        from tools.okx_overnight.f4finish_measure import measurement_limits
        self.assertEqual(measurement_limits(c.COMPLETE_M2_NAME),(150,8*1024**3,192*1024**2))
        self.assertEqual(measurement_limits(c.COMPLETE_M_NAME),(400,12*1024**3,192*1024**2))
        self.assertEqual(measurement_limits(c.COMPLETE_CORRECTED_NAME),(400,15*1024**3,64*1024**2))

    def test_explicit_pair_no_old_context_or_memory_borrow(self):
        from tools.okx_overnight import f4_production18_native as native
        from tools.okx_overnight import f4_production18_protocol as protocol
        with patch.dict(os.environ,{c.KEY:c.COMPLETE_M2_NAME}):
            context=c.context();self.assertEqual(context['native_pair'],('native-24-2g','native-25-1g'))
            self.assertIs(c.authority_module(context['name']),a)
            command=protocol.system_metadata_bootstrap('/tmp/generated.zip','a'*64,context_name=context['name'])
            compile(command,'<pure-bootstrap>','exec')
            with patch.object(native,'CONTEXT',context):
                for number,memory in ((24,2),(25,1)):
                    self.assertEqual(native.folder_for(number,memory).name,'native-%d-%dg'%(number,memory))
                    with self.assertRaises(AssertionError):native.folder_for(number,3-memory)
                with self.assertRaises(AssertionError):native.folder_for(26,2)


if __name__=='__main__':unittest.main()
