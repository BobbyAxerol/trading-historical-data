"""Generated bounded fixtures; never opens original runtime or starts jobs."""
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4binding_continuation as a
from tools.okx_overnight import f4cpuclock_repair as parent,f4cpuclock as old_clock
from tools.okx_overnight import f4cpu as cpu,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64)

class Continuation(unittest.TestCase):
    def test_exact_context_same_unused_native_pair_original_worker_and_stage(self):
        with patch.dict(os.environ,{c.KEY:c.BINDING_CONTINUATION_NAME}):
            self.assertIs(c.authority_module(c.BINDING_CONTINUATION_NAME),a)
            self.assertTrue(parent.selected())
            self.assertEqual(c.context()['native_pair'],('native-134-2g','native-135-1g'))
            self.assertEqual(c.context()['stage'],c.CONTROL/'f4-stage-10')
            self.assertEqual(c.context()['manifest'],a.MANIFEST)
            self.assertNotEqual(c.context()['root'],c.CONTROL/parent.ROOT_NAME)
        for key in ('TOKEN','CPU_TOKEN','WORKER_TOKEN','PREP','SUPPLEMENT','WAIT_CAP',
                    'DEADLINE','FINITE_CAPS','WHOLE_CAPS','STAGE_CAP','PRICING_PREP'):
            self.assertEqual(getattr(a,key),getattr(parent,key))

    def test_fixed_new_clock_does_not_mutate_or_reopen_old_clock(self):
        a.clock(old_clock.PREP_END+1,initial=True)
        with self.assertRaises(f.Refused):old_clock.clock(old_clock.PREP_END+1)
        self.assertEqual(a.WAIT_END,1795784400);self.assertEqual(a.PREP_END,1795795200)
        for value in (True,float('nan'),float('inf'),a.WAIT_END):
            with self.subTest(value=value),self.assertRaises(f.Refused):a.clock(value,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END)

    def test_all_old_costs_starts_wait_and_financial_pin_are_exact(self):
        a.validate(body());self.assertFalse(a.permits_extra_hold(None))
        for key,value in (('new_reservations',1),('new_reservations',False),
            ('native_numbers',[136,137]),('retained_wait_seconds',0),('old_costs_reset',True),
            ('utc_end_ms',a.DAY_END_MS+86400000),('read_manifest_sha256','f'*64),
            ('combined_cpu_millis',12000001),('financial_manifest_sha256',a.MANIFEST)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT,1074)

    def test_shared900s_window_cannot_be_reset_for_second_profile(self):
        first=a.WAIT_END-1000;a.ram_clock(first,first+900,first+899)
        for end,now in ((first+901,first),(first+900,first+900),(first+900,True)):
            with self.assertRaises(f.Refused):a.ram_clock(first,end,now)

    def test_new_dates_revert_at_utc_end_and_after_commissioning(self):
        for now,exception in ((a.DAY_START_MS-1,False),(a.DAY_START_MS,True),
            (a.DAY_END_MS-1,True),(a.DAY_END_MS,False)):
            got=a.select_day(now_ms=now,base=cpu.terms.ORDINARY,complete=False)
            self.assertEqual(got,cpu.terms.EXCEPTION if exception else cpu.terms.ORDINARY)
        self.assertEqual(a.select_day(now_ms=a.DAY_START_MS,base=cpu.terms.ORDINARY,complete=True),
            cpu.terms.ORDINARY)
        self.assertEqual(cpu.terms.END_MS,a.DAY_START_MS)
        self.assertEqual({k:v for k,v in a.DATED_CAPS.items() if k not in (20784,20785)},cpu.DATED_CAPS)

    def test_day_selector_rejects_type_coercion_and_changed_base(self):
        for now in (True,1.2,-1):
            with self.assertRaises(f.Refused):a.select_day(now_ms=now,base=cpu.terms.ORDINARY,complete=False)
        for base,done in ((dict(cpu.terms.ORDINARY,requests=4000),False),(cpu.terms.ORDINARY,1)):
            with self.assertRaises(f.Refused):a.select_day(now_ms=a.DAY_START_MS,base=base,complete=done)

    def test_immutable_witness_authenticates_original_failed_parent(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.BINDING_CONTINUATION_NAME}),\
                patch.object(parent,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authority(db)[0],body())
            with patch.object(parent,'authority',return_value=({},'e'*64)):
                with self.assertRaises(f.Refused):a.authority(db)
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)

    def test_sparse_shared_db_needs_both_witnesses_but_no_financial_tables(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.BINDING_CONTINUATION_NAME}):
            pin=immutable_record(db,parent.TABLE,dict(retained='original'))
            with patch.object(a,'OLD_AUTHORITY',pin):
                immutable_record(db,a.TABLE,body())
                with patch.object(parent,'shared_caps',return_value=cpu.terms.ORDINARY) as ancestor:
                    self.assertEqual(a.shared_caps(db,now_ms=a.DAY_START_MS,
                        base=cpu.terms.ORDINARY,complete=False),cpu.terms.EXCEPTION)
                    ancestor.assert_called_once()
            with self.assertRaises(f.Refused):a.shared_caps(db,now_ms=a.DAY_START_MS,
                base=cpu.terms.ORDINARY,complete=False)

    def test_full_reservation_digest_not_just_pending_count(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token TEXT,reserved TEXT)')
            db.execute("INSERT INTO reservations VALUES('retained','unchanged')")
            rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            pin=hashlib.sha256(f.encoded(rows)).hexdigest()
            with patch.object(a,'ROWS',pin),patch.object(a,'authority',return_value=(body(),'a'*64)),\
                    patch.object(f,'_meta'),patch.object(cpu,'holds'):
                a.pending(db,now_ms=(a.WAIT_END-1)*1000)
                db.execute("UPDATE reservations SET reserved='changed'")
                with self.assertRaises(f.Refused):a.pending(db,now_ms=(a.WAIT_END-1)*1000)

    def test_failed_freeze_full_charge_and_all_control_reserve_retained(self):
        fit=a.correction_fit();self.assertTrue(fit['failed_binding_freeze_full_bound_retained'])
        self.assertEqual(fit['inclusive_upper'],dict(cpu_millis=3825000,
            read_bytes=58921582592,output_bytes=1585446912))
        self.assertEqual(fit['source_control_all_included']['cpu_millis'],1000000)
        self.assertTrue(all(fit['inclusive_upper'][k]<=a.PREP[k] for k in fit['inclusive_upper']))

    def test_read_pin_requires_exact_initial_hashes_and_independent_audit(self):
        report=dict(diff=dict(old_sha256=a.PREVIOUS_MANIFEST,new_sha256=a.MANIFEST),source_audit_sha256=a.AUDIT)
        with patch('tools.okx_overnight.f4_daily_audit.compare',return_value=report):
            self.assertEqual(a.reconciliation(b'old',b'new',b'audit',now_ms=1),report)
            for key in ('old_sha256','new_sha256'):
                wrong=dict(report,diff=dict(report['diff'],**{key:'0'*64}))
                with patch('tools.okx_overnight.f4_daily_audit.compare',return_value=wrong),self.assertRaises(f.Refused):
                    a.reconciliation(b'old',b'new',b'audit',now_ms=1)

    def test_runtime_binding_authenticates_sparse_receipt(self):
        value=dict(authority=body(),sha256='a'*64)
        with patch.object(a,'authority',return_value=(value['authority'],value['sha256'])):
            self.assertEqual(a.runtime_binding(None,value),cpu.BINDING)
            with self.assertRaises(f.Refused):a.runtime_binding(None,dict(value,sha256='b'*64))

    def test_deadline_keeps_parent_inventory_and_query_bound_without_repin(self):
        from tools.okx_overnight import f4_witness_snapshot as snapshot
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.BINDING_CONTINUATION_NAME}),\
                patch.object(parent,'authority',return_value=({},a.OLD_AUTHORITY)),\
                patch.object(parent,'authenticated_deadline',return_value=a.DEADLINE) as prior:
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(a.authenticated_deadline(db),a.DEADLINE);self.assertEqual(prior.call_count,2)
            with patch.object(parent,'authenticated_deadline',return_value=a.DEADLINE+1):
                with self.assertRaises(f.Refused):a.authenticated_deadline(db)
            with self.assertRaises(f.Refused):snapshot.query(tuple('w'+str(i) for i in range(17)))

    def test_pricing_registers_exact_policy_and_no_extra_financial_allocation(self):
        from tools.okx_overnight.f4full_pricing import recovery_policies
        self.assertIn(a,recovery_policies());self.assertEqual(a.whole_plan(),cpu.whole_plan())

    def test_actual_freeze_consumer_accepts_only_authenticated_sparse_binding(self):
        from tools.okx_overnight import f4_production18 as production
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,state,stage,kind,reserved)')
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?)',
                (a.TOKEN,'PENDING','F4','PREP',json.dumps(a.PREP)))
            value=body()
            with patch.dict(os.environ,{c.KEY:c.BINDING_CONTINUATION_NAME}),\
                    patch.object(production,'CONTEXT',{'name':c.BINDING_CONTINUATION_NAME}),\
                    patch.object(production,'TOKEN',a.TOKEN),\
                    patch.object(a,'authority',return_value=(value,'a'*64)),\
                    patch.object(a,'pending'),\
                    patch.object(production.sqlite3,'connect',return_value=db),\
                    patch.object(production,'document',return_value={'binding':a.BINDING}),\
                    patch.object(production.time,'time',return_value=a.WAIT_END-1),\
                    patch.object(f,'status',return_value={'pending':6}) as status:
                receipt,_=production.authority()
                self.assertEqual(receipt['f4r_authority_sha256'],'a'*64)
                self.assertEqual(status.call_args.kwargs['binding'],a.BINDING)

    def test_coordinator_action_and_freezer_keep_same_134_135_pair(self):
        from tools import f4_cpu_chain_20261126 as chain
        from tools.okx_overnight import f4rewindow_control as control,f4_production18_native as native
        if os.environ.get(c.KEY)!=c.BINDING_CONTINUATION_NAME:
            # Inspect routing statically when this retained selector is run by
            # a historical context; actual new-context native also exercises it.
            self.assertIn(c.BINDING_CONTINUATION_NAME,c.CPU_REPAIR_CONTEXTS)
            return
        self.assertIs(chain.a,a);self.assertIs(control.a,a)
        self.assertEqual(control.command('freeze_a')[-2:],('134','2'))
        self.assertEqual(control.command('native_b')[-2:],('135','1'))
        self.assertEqual(native.folder_for(134,2),c.context()['root']/'native-134-2g')
        self.assertEqual(native.DOC,a.EXECUTION_DOC)
        self.assertIn('tests.test_okx_f4binding_continuation',native.NEW)

if __name__=='__main__':unittest.main()
