"""Generated authority/control regressions; never original IO or containers."""
import hashlib
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4metadata as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64)

class MetadataQualification(unittest.TestCase):
    def test_exact_additive_vectors_and_unchanged_transport(self):
        expected={'PRICING_PREP':(64300000,1245540515840,49928994816),
            'FINITE_CAPS':(287300000,5009005608960,226022653952),
            'WHOLE_CAPS':(445300000,9069897187328,372051542016),
            'NEW':(77754532,1451698946048,60666413056),'INCLUSIVE':(89754532,1675037245440,69256347648),
            'CAPS':(288244899,5019213083956,217959104512)}
        self.assertEqual(a.PREP,f.costs(cpu_millis=6000000,read_bytes=128*f.GIB,output_bytes=8*f.GIB))
        for name,values in expected.items():
            with self.subTest(name=name):
                value=getattr(a,name)
                self.assertEqual(tuple(value[k] for k in ('cpu_millis','read_bytes','output_bytes')),values)
                for key in ('requests','response_bytes'):self.assertEqual(value[key],getattr(a.parent,name)[key])
        self.assertEqual(a.STAGE_CAP,(213300000,3805341024256,157303177216))

    def test_explicit_primary_correction_routes_and_parent_selected(self):
        for name,pair,group in ((c.METADATA_NAME,(140,141),'primary'),(c.METADATA_CORRECTED_NAME,(142,143),'correction')):
            with patch.dict(os.environ,{c.KEY:name}):
                self.assertIs(c.authority_module(name),a)
                value=c.context();self.assertEqual(value['root'],c.CONTROL/a.ROOT_NAME/group)
                self.assertEqual(value['native_pair'],('native-%d-2g'%pair[0],'native-%d-1g'%pair[1]))
                self.assertTrue(a.parent.selected());self.assertTrue(a.parent.parent.selected())
                self.assertEqual(value['stage'],c.CONTROL/'f4-stage-10')

    def test_exact_authority_cannot_change_starts_cap_clock_pin_or_types(self):
        a.validate(body())
        for key,value in (('max_offline_starts',9),('matching_pairs',3),('new_market_starts',1),
            ('new_gets',False),('prep_cap',a.parent.PREP),('retained_test_count',1760),
            ('old_rows_sha256','f'*64),('ram_window_seconds',1801),('old_costs_reset',True)):
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(dict(body(),**{key:value}))

    def test_entire_double_remainder_and_original_worker_caps(self):
        plan=a.whole_plan()
        self.assertEqual(tuple(plan[k] for k in ('cpu_millis','read_bytes','output_bytes','wall_seconds')),
            (5660000,104152956928,7885291520,11040))
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT,3547)
        self.assertEqual(a.expected()['worker_old_cpu_seconds'],240)
        self.assertEqual(a.plan()['actions'],a.parent.plan()['actions'])
        for key in a.PREP:
            if key in plan:self.assertLessEqual(plan[key],a.PREP[key])

    def test_full_clock_includes_both_groups_not_only_one_action(self):
        a.clock(a.PREP_END-11041,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END-11040,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END)

    def test_exact_old117_row_digest_and_eight_pending(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,state,reserved)')
            db.executemany('INSERT INTO reservations VALUES(?,?,?)',[('a','PENDING','cost'),('b','PASS','cost')])
            pin=hashlib.sha256(f.encoded(a.old_rows(db))).hexdigest()
            with patch.object(a,'ROWS',pin),patch.object(a,'original_holds',return_value={'a'}):
                a.old_pending(db)
                db.execute("UPDATE reservations SET reserved='refund' WHERE token='b'")
                with self.assertRaises(f.Refused):a.old_pending(db)

    def test_append_only_witness_and_exact_parent_authentication(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.METADATA_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());a.authority(db)
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)
            with patch.object(a.parent,'authority',return_value=({},'f'*64)),self.assertRaises(f.Refused):a.authority(db)

    def test_live_parent_deadline_checked_on_every_call(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.METADATA_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)),\
            patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE) as parent:
            immutable_record(db,a.TABLE,body())
            for _ in range(2):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(parent.call_count,2)
            with patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE+1),self.assertRaises(f.Refused):a.authenticated_deadline(db)

    def test_sparse_shared_no_market_reservations(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.METADATA_NAME}):
            pin=immutable_record(db,a.parent.TABLE,{'parent':'retained'})
            with patch.object(a,'OLD_AUTHORITY',pin):
                immutable_record(db,a.TABLE,body())
                with patch.object(a.parent,'shared_caps',return_value={'same':True}):
                    self.assertEqual(a.shared_caps(db,now_ms=1,base={},complete=False),{'same':True})
            with self.assertRaises(f.Refused):a.shared_caps(db,now_ms=1,base={},complete=False)

    def test_every_failed_parent_full_cost_new_prep_charged_not_worker(self):
        with patch.object(a,'pending'),patch.object(f,'settle') as settle:a.settle_preparation(None,now_ms=1)
        values=[v.kwargs for v in settle.call_args_list]
        self.assertEqual(len(values),6)
        self.assertEqual((values[-2]['token'],values[-2]['actual'],values[-2]['outcome']),
            (a.parent.TOKEN,a.parent.PREP,'FAILED'))
        self.assertEqual((values[-1]['token'],values[-1]['actual'],values[-1]['outcome']),(a.TOKEN,a.PREP,'PASS'))
        self.assertNotIn(a.WORKER_TOKEN,[v['token'] for v in values])

    def test_resource_and_shared_ram_window_not_raised(self):
        good=dict(root_free=105*f.GIB,root_inodes=100000,volume_free=305*f.GIB,volume_inodes=100000,available=8*f.GIB)
        self.assertTrue(a.resources_ready(**good))
        for key in good:self.assertFalse(a.resources_ready(**dict(good,**{key:good[key]-1})))
        first=a.WAIT_END-1900;a.ram_clock(first,first+1800,first+1799)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+1801,first)

    def test_correction_cannot_invent_safety_class_or_uncommitted_source(self):
        good=dict(kind='FIXTURE',failed_sha256='a'*64,source_commit='b'*40)
        a.correction_reason(good)
        for value in (dict(good,kind='OOM'),dict(good,source_commit='HEAD'),dict(good,new_gets=1)):
            with self.assertRaises(f.Refused):a.correction_reason(value)

    def test_pricing_routes_both_successor_and_all_predecessors(self):
        from tools.okx_overnight.f4full_pricing import recovery_policies
        self.assertIn(a,recovery_policies());self.assertIn(a.parent,recovery_policies())

    def test_real_selected_native_controller_dispatch(self):
        if os.environ.get(c.KEY) not in c.METADATA_CONTEXTS:
            self.assertIn(c.METADATA_NAME,c.EXACT_CONTEXTS);return
        from tools import f4_cpu_chain_20261126 as chain
        from tools.okx_overnight import f4exact_control as ctl,f4rewindow_control as control,f4_production18_native as native
        first=140 if os.environ[c.KEY]==c.METADATA_NAME else 142
        self.assertIs(chain.a,a);self.assertIs(ctl.a,a);self.assertIs(control.a,a)
        self.assertEqual(control.command('freeze_a')[-2:],(str(first),'2'))
        self.assertEqual(control.command('native_b')[-2:],(str(first+1),'1'))
        self.assertEqual(native.folder_for(first,2),c.context()['root']/('native-%d-2g'%first))
        self.assertIn('tests.test_okx_f4disk',native.NEW);self.assertIn('tests.test_okx_f4metadata',native.NEW)
        self.assertEqual(native.DOC,a.EXECUTION_DOC)

    def test_inherited_launch_flags_checked_before_any_intent(self):
        from tools import f4_cpu_chain_20261126 as chain
        names=('PRIMUS_HMD_F4_CPU_APPROVED','PRIMUS_HMD_F4_CPU_READMISSION_APPROVED',
            'PRIMUS_HMD_F4_CPU_CLOCK_APPROVED','PRIMUS_HMD_F4_SQLITE_EXACT_APPROVED',
            'PRIMUS_HMD_F4_METADATA_PROOF_APPROVED','PRIMUS_HMD_FINISH_F_APPROVED',
            'PRIMUS_HMD_F4_PRODUCTION_20261118_APPROVED','PRIMUS_HMD_F4_REWINDOW_APPROVED')
        with patch.dict(os.environ,{c.KEY:c.METADATA_NAME,**{key:'approved' for key in names}}),\
            patch.object(chain,'a',a):
            chain.owner()
            for key in names:
                with patch.dict(os.environ,{key:''}),self.subTest(key=key),self.assertRaises(f.Refused):chain.owner()

    def test_prefreeze_source_supplement_keeps_original_diagnosis_and_card(self):
        diagnosis=dict(kind='IMPLEMENTATION',failed_sha256='a'*64,source_commit='b'*40)
        supplement=dict(schema='HMD_F4_METADATA_PREFREEZE_SOURCE_V1',diagnosis_sha256='c'*64,
            base_source_commit='b'*40,source_commit='d'*40,proposal_sha256=a.PROPOSAL)
        result=a.correction_source(diagnosis,supplement,diagnosis_sha256='c'*64,head='d'*40)
        self.assertEqual(diagnosis['source_commit'],'b'*40);self.assertEqual(result['source_commit'],'d'*40)
        for key,value in (('base_source_commit','f'*40),('proposal_sha256','f'*64),
            ('diagnosis_sha256','f'*64),('source_commit','f'*40)):
            with self.subTest(key=key),self.assertRaises(f.Refused):
                a.correction_source(diagnosis,dict(supplement,**{key:value}),diagnosis_sha256='c'*64,head='d'*40)

if __name__=='__main__':unittest.main()
