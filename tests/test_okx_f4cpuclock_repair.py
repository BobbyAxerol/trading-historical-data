"""Generated RAM/clock/correction fixtures; no original DB/native/provider IO."""
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4cpuclock_repair as a,f4cpuclock as parent,f4r_context as c
from tools.okx_overnight import f4_ram_samples as ram,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,
    retained_sha256='c'*64,reservation_rows_sha256='d'*64)

class RollingSamples(unittest.TestCase):
    def test_actual_race_shape_old_samples_expire_but_rolling_stays_fresh(self):
        old=[dict(epoch=t,bytes=9) for t in (0,15,30)]
        self.assertFalse(ram.ready(old,now=405,floor_bytes=8))
        samples=old
        for t in range(45,406,15):samples=ram.sample(samples,epoch=t,available_bytes=9,floor_bytes=8)
        self.assertTrue(ram.ready(samples,now=405,floor_bytes=8))
        self.assertEqual([v['epoch'] for v in samples],[375,390,405])

    def test_memory_dip_clears_all_old_proof_not_just_one_sample(self):
        samples=[dict(epoch=t,bytes=9) for t in (0,15,30)]
        self.assertEqual(ram.sample(samples,epoch=40,available_bytes=7,floor_bytes=8),[])
        samples=[]
        for t in (45,60):samples=ram.sample(samples,epoch=t,available_bytes=9,floor_bytes=8)
        self.assertFalse(ram.ready(samples,now=60,floor_bytes=8))
        samples=ram.sample(samples,epoch=75,available_bytes=9,floor_bytes=8)
        self.assertTrue(ram.ready(samples,now=75,floor_bytes=8))

    def test_long_gap_is_not_a_fresh_three_sample_witness(self):
        samples=[dict(epoch=t,bytes=9) for t in (0,15,30)]
        got=ram.sample(samples,epoch=200,available_bytes=9,floor_bytes=8)
        self.assertEqual(got,[dict(epoch=200,bytes=9)])
        self.assertFalse(ram.ready(got,now=200,floor_bytes=8))

    def test_sub15second_duplicate_and_backward_clock_refuse(self):
        samples=[dict(epoch=20,bytes=9)]
        self.assertEqual(ram.sample(samples,epoch=25,available_bytes=9,floor_bytes=8),samples)
        with self.assertRaises(f.Refused):ram.sample(samples,epoch=19,available_bytes=9,floor_bytes=8)
        for value in (True,float('nan'),float('inf')):
            with self.assertRaises(f.Refused):ram.sample([],epoch=value,available_bytes=9,floor_bytes=8)

    def test_ready_preserves_spacing_floor_freshness_and_no_future(self):
        for samples,now in (([dict(epoch=t,bytes=9) for t in (0,14,30)],30),
            ([dict(epoch=t,bytes=7) for t in (0,15,30)],30),
            ([dict(epoch=t,bytes=9) for t in (0,15,30)],61),
            ([dict(epoch=t,bytes=9) for t in (0,15,30)],29)):
            self.assertFalse(ram.ready(samples,now=now,floor_bytes=8))

class OneTechnicalCorrection(unittest.TestCase):
    def test_exact_conditional_pair_and_unchanged_clock_tokens_caps(self):
        with patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_REPAIR_NAME}):
            self.assertIs(c.authority_module(c.CPU_CLOCK_REPAIR_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-134-2g','native-135-1g'))
            self.assertNotEqual(c.context()['root'],c.CONTROL/parent.ROOT_NAME)
            self.assertEqual(c.context()['stage'],c.CONTROL/'f4-stage-10')
        for key in ('PREP','SUPPLEMENT','WAIT_END','PREP_END','DEADLINE','WORKER_TOKEN','FINITE_CAPS','WHOLE_CAPS','DAY_CAPS'):
            self.assertEqual(getattr(a,key),getattr(parent,key))
        self.assertFalse(a.permits_extra_hold(None))

    def test_no_second_correction_wait_refund_or_financial_grant(self):
        a.validate(body())
        for key,value in (('correction_ordinal',2),('new_reservations',1),('new_market_starts',1),
            ('retained_wait_seconds',0),('old_costs_reset',True),('native_numbers',[136,137])):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_TOTAL_WAIT,4526)
        first=a.WAIT_END-1000
        a.ram_clock(first,first+900,first+899)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+900,first+900)

    def test_failed_plus_all_remaining_work_includes_source_control_and_full_bound(self):
        result=a.correction_fit()
        self.assertTrue(result['cancelled_native_full_bound_retained'])
        self.assertEqual(result['source_control_all_included']['cpu_millis'],1000000)
        self.assertEqual(result['new_grants'],0)
        self.assertFalse(result['old_costs_reset'])
        self.assertTrue(all(result['inclusive_upper'][k]<=a.PREP[k] for k in result['inclusive_upper']))

    def test_exact_parent_and_immutable_append_only_authority(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_REPAIR_NAME}),\
                patch.object(parent,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authority(db)[0],body())
            with patch.object(parent,'authority',return_value=({},'e'*64)):
                with self.assertRaises(f.Refused):a.authority(db)
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)

    def test_all_reservation_rows_are_authenticated_not_only_pending_count(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token TEXT, reserved TEXT)')
            db.execute("INSERT INTO reservations VALUES('original','unchanged')")
            value=body();value['reservation_rows_sha256']=hashlib.sha256(f.encoded(
                db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())).hexdigest()
            with patch.object(a,'authority',return_value=(value,'a'*64)),patch.object(parent,'pending'):
                a.pending(db,now_ms=123)
                db.execute("UPDATE reservations SET reserved='changed'")
                with self.assertRaises(f.Refused):a.pending(db,now_ms=123)

    def test_sparse_mirror_never_requires_financial_tables(self):
        with sqlite3.connect(':memory:') as db:
            pin=immutable_record(db,parent.TABLE,dict(original='clock'))
            with patch.object(a,'OLD_AUTHORITY',pin):
                immutable_record(db,a.TABLE,body())
                with patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_REPAIR_NAME}),\
                        patch.object(parent,'shared_caps',return_value={'original':True}):
                    self.assertEqual(a.shared_caps(db,now_ms=123,base={},complete=False),{'original':True})

class NativeAuthorityBinding(unittest.TestCase):
    def exercise(self, *, reject_binding=False):
        from tools.okx_overnight import f4_production18 as production
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token TEXT,state TEXT,stage TEXT,kind TEXT,reserved TEXT)')
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?)',
                (a.TOKEN,'PENDING','F4','PREP',json.dumps(a.PREP)))
            original_rows=db.execute('SELECT * FROM reservations').fetchall()
            value=body();self.assertNotIn('binding',value)
            value['reservation_rows_sha256']=hashlib.sha256(f.encoded(original_rows)).hexdigest()
            immutable_record(db,a.TABLE,value)
            db.commit() # Fixture setup is not part of the read-only call.
            def connect(target, **kwargs):
                self.assertTrue(target.endswith('?mode=ro'));self.assertEqual(kwargs,{'uri':True})
                return db
            with patch.dict(os.environ,{c.KEY:c.CPU_CLOCK_REPAIR_NAME}),\
                    patch.object(production,'CONTEXT',{'name':c.CPU_CLOCK_REPAIR_NAME}),\
                    patch.object(production,'TOKEN',a.TOKEN),\
                    patch.object(parent,'authority',return_value=({},a.OLD_AUTHORITY)),\
                    patch.object(parent,'pending'),\
                    patch.object(production.sqlite3,'connect',side_effect=connect),\
                    patch.object(production.time,'time',return_value=a.FIRST+1),\
                    patch.object(production,'document',return_value={'binding':a.BINDING}),\
                    patch.object(production.finite,'status',return_value={'pending':6}) as status:
                if reject_binding:
                    with patch.object(a,'runtime_binding',side_effect=f.Refused('fixture rejected witness')):
                        with self.assertRaisesRegex(f.Refused,'fixture rejected witness'):production.authority()
                    status.assert_not_called()
                else:
                    receipt,state=production.authority()
                    self.assertEqual(state,{'pending':6});self.assertEqual(receipt['token'],a.TOKEN)
                    self.assertEqual(receipt['f4r_authority_sha256'],a.authority(db)[1])
                    status.assert_called_once_with(db,binding=a.BINDING,now_ms=int((a.FIRST+1)*1000))
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),original_rows)

    def test_actual_freeze_authority_uses_authenticated_binding_for_sparse_correction(self):
        self.exercise()

    def test_rejected_binding_cannot_reach_budget_status(self):
        self.exercise(reject_binding=True)

if __name__=='__main__':unittest.main()
