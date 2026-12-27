"""Generated ledger/cap/diagnostic fixtures; never actual host qualification."""
import hashlib
import os
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4complete_authority as previous
from tools.okx_overnight import f4complete_m_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f4complete_measurement_budget as budget


class MeasurementCorrection(unittest.TestCase):
    def setUp(self):
        self.fixture=previous.CompleteAuthority();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.install();self.db=self.fixture.db;self.now=self.fixture.now+10
        finite.reserve(self.db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha='a'*64,budget=a.PREP,now_ms=self.now)
        self.raw=b'generated measurement amendment'
        task=patch.object(a,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());task.start();self.addCleanup(task.stop)

    def install(self):
        return a.install(self.db,proposal_raw=self.raw,source_sha256='b'*64,now_ms=self.now+1)

    def test_additive_no_financial_reset_or_original_authority_change(self):
        before=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        original=self.db.execute('SELECT body,sha256 FROM '+a.parent.TABLE).fetchall()
        value=self.install()['authority']
        self.assertEqual(before,finite.status(self.db,binding=a.BINDING,now_ms=self.now))
        self.assertEqual(original,self.db.execute('SELECT body,sha256 FROM '+a.parent.TABLE).fetchall())
        self.assertEqual(value['actual_native_starts_max'],5)
        self.assertEqual(value['max_offline_starts'],23)
        self.assertEqual(value['measurement_starts_max'],2)
        self.assertEqual(value['prep_reservation'],a.parent.PREP)

    def test_fixed_clock_extended_not_restarted_and_immutable(self):
        self.install()
        self.assertEqual(a.pending(self.db,now_ms=(a.parent.PREP_END+1)*1000)[0]['first_epoch'],a.FIRST)
        with self.assertRaises(finite.Refused):a.pending(self.db,now_ms=(a.PREP_END-60)*1000)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        with self.assertRaises(sqlite3.OperationalError):self.install()

    def test_wrong_card_and_missing_pending_refused(self):
        with self.assertRaises(finite.Refused):a.install(self.db,proposal_raw=b'wrong',source_sha256='b'*64,now_ms=self.now)
        finite.settle(self.db,binding=a.BINDING,token=a.TOKEN,actual=a.PREP,outcome='BLOCKED',fault='fixture',now_ms=self.now)
        with self.assertRaises(finite.Refused):self.install()

    def test_full_real_index_plus_journal_is_priced_before_intent(self):
        value=budget.output_plan(index_bytes=135770112,retained_bytes=6307840+16*1024**2)
        self.assertLessEqual(value['measurement_planned_output_bytes'],192*1024**2)
        self.assertLessEqual(value['aggregate_bound_bytes'],a.PREP['output_bytes'])
        for index,retained in ((193*1024**2,0),(135770112,33*1024**2),(-1,0)):
            with self.subTest(index=index,retained=retained),self.assertRaises(finite.Refused):
                budget.output_plan(index_bytes=index,retained_bytes=retained)

    def test_failure_diagnostic_has_location_but_never_body_or_locals(self):
        try:raise ValueError('PRIVATE_PROVIDER_BODY_SHOULD_NEVER_APPEAR')
        except ValueError as exc:value=budget.safe_failure(exc,'daily-complete-finalizer')
        self.assertEqual(value['phase'],'daily-complete-finalizer')
        self.assertEqual(value['locations'][-1]['file'],'test_okx_f4complete_m.py')
        self.assertNotIn('PRIVATE_PROVIDER',str(value));self.assertNotIn('reason',value)

    def test_explicit_final_pair_same_original_stage_and_fixed_end(self):
        from tools.okx_overnight import f4_production18_native as native
        with patch.dict(os.environ,{c.KEY:c.COMPLETE_M_NAME}):
            value=c.context();self.assertIs(c.authority_module(value['name']),a)
            self.assertEqual(value['native_pair'],('native-22-2g','native-23-1g'))
            self.assertEqual(value['prep_end'],1795084200)
            self.assertEqual(value['deadline'],a.parent.DEADLINE)
            self.assertEqual(value['stage'],c.CONTROL/'f4-stage-2')
            with patch.object(native,'CONTEXT',value):
                for number,memory in ((22,2),(23,1)):
                    self.assertEqual(native.folder_for(number,memory).name,'native-%d-%dg'%(number,memory))
                    with self.assertRaises(AssertionError):native.folder_for(number,3-memory)
                with self.assertRaises(AssertionError):native.folder_for(24,2)


if __name__=='__main__':unittest.main()
