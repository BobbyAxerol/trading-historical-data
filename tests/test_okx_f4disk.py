"""Generated card/SQLite/resource fixtures. No original data or container IO."""
import hashlib
import os
import sqlite3
import time
import unittest
from contextlib import ExitStack
from unittest.mock import patch
from tools.okx_overnight import f4disk as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64)

class DiskReadmission(unittest.TestCase):
    def test_explicit_routing_retains_original_stage_and_deadline(self):
        with patch.dict(os.environ,{c.KEY:c.DISK_NAME}):
            self.assertIs(c.authority_module(c.DISK_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-138-2g','native-139-1g'))
            self.assertEqual(c.context()['stage'],c.CONTROL/'f4-stage-10')
            self.assertTrue(a.parent.selected());self.assertTrue(a.parent.parent.selected())
            self.assertEqual(a.DEADLINE,a.parent.DEADLINE)

    def test_exact_caps_keep_full_failed_parent_and_all_previous_costs(self):
        self.assertEqual(a.PREP,f.costs(cpu_millis=3000000,read_bytes=50*f.GIB,output_bytes=4*f.GIB))
        for name in ('FINITE_CAPS','WHOLE_CAPS','PRICING_PREP'):
            self.assertEqual(getattr(a,name),{k:getattr(a.parent,name)[k]+a.PREP[k] for k in a.PREP})
        self.assertEqual(a.STAGE_CAP,(207300000,3667902070784,148713242624))
        plan=a.whole_plan();self.assertEqual(plan['cpu_millis'],2830000)
        self.assertEqual(plan['read_bytes'],485*f.GIB//10)
        self.assertEqual(plan['output_bytes'],3760*1024**2)
        self.assertEqual(plan['wall_seconds'],5520)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT,3640)
        self.assertEqual(a.expected()['max_offline_starts'],4)
        self.assertEqual(a.expected()['retained_test_count'],1747)

    def test_rejects_reset_extra_get_start_or_type_coercion(self):
        a.validate(body())
        for key,value in (('new_gets',False),('new_market_starts',1),('max_offline_starts',5),
            ('native_numbers',[136,137]),('old_costs_reset',True),('retained_wait_seconds',0),
            ('ram_window_seconds',1801),('old_rows_sha256','f'*64)):
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(dict(body(),**{key:value}))

    def test_one_new_window_has_fixed_end_and_no_restart(self):
        first=a.WAIT_END-1900;a.ram_clock(first,first+1800,first+1799)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+1801,first)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+1800,first+1800)
        with self.assertRaises(f.Refused):a.ram_clock(first,first+1800,float('nan'))

    def test_resource_floors_exact_boundary_and_one_byte_inode_ram_shortfall(self):
        good=dict(root_free=105*f.GIB,root_inodes=100000,volume_free=305*f.GIB,
            volume_inodes=100000,available=8*f.GIB)
        self.assertTrue(a.resources_ready(**good))
        for key in good:
            with self.subTest(key=key):self.assertFalse(a.resources_ready(**dict(good,**{key:good[key]-1})))
        with self.assertRaises(f.Refused):a.resources_ready(**dict(good,root_inodes=True))

    def test_parent_is_immutable_and_exact_stop_lineage(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.DISK_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)):
            immutable_record(db,a.TABLE,body());self.assertEqual(a.authority(db)[0],body())
            with self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+a.TABLE)
            with patch.object(a.parent,'authority',return_value=({},'f'*64)),self.assertRaises(f.Refused):a.authority(db)

    def test_sparse_shared_requires_parent_without_reservation_tables(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.DISK_NAME}):
            pin=immutable_record(db,a.parent.TABLE,{'retained':'parent'})
            with patch.object(a,'OLD_AUTHORITY',pin):
                immutable_record(db,a.TABLE,body())
                with patch.object(a.parent,'shared_caps',return_value={'checked':True}) as previous:
                    self.assertEqual(a.shared_caps(db,now_ms=1,base={},complete=False),{'checked':True})
                    previous.assert_called_once()
            with self.assertRaises(f.Refused):a.shared_caps(db,now_ms=1,base={},complete=False)

    def test_all_old_rows_and_seven_pending_holds_are_authenticated(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,state,reserved)')
            holds={'a','b'}
            db.executemany('INSERT INTO reservations VALUES(?,?,?)',[(v,'PENDING','unchanged') for v in sorted(holds)])
            pin=hashlib.sha256(f.encoded(a.old_rows(db))).hexdigest()
            with patch.object(a,'ROWS',pin),patch.object(a,'original_holds',return_value=holds):
                a.old_pending(db);db.execute("UPDATE reservations SET reserved='drift' WHERE token='a'")
                with self.assertRaises(f.Refused):a.old_pending(db)

    def test_full_failed_parent_and_new_preparation_settlement_without_worker(self):
        with patch.object(a,'pending'),patch.object(f,'settle') as settle:a.settle_preparation(None,now_ms=1)
        calls=[v.kwargs for v in settle.call_args_list]
        self.assertEqual(len(calls),5)
        self.assertEqual(calls[-2]['token'],a.parent.TOKEN)
        self.assertEqual(calls[-2]['actual'],a.parent.PREP)
        self.assertEqual(calls[-2]['outcome'],'FAILED')
        self.assertEqual(calls[-2]['fault'],a.PARENT_FAILURE)
        self.assertEqual(calls[-1]['actual'],a.PREP)
        self.assertNotIn(a.WORKER_TOKEN,[v['token'] for v in calls])

    def test_deadline_rechecks_parent_every_call(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.DISK_NAME}),\
            patch.object(a.parent,'authority',return_value=({},a.OLD_AUTHORITY)),\
            patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE) as previous:
            immutable_record(db,a.TABLE,body())
            for _ in range(2):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(previous.call_count,2)
            with patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE+1),self.assertRaises(f.Refused):a.authenticated_deadline(db)

    def test_pricing_registration_retains_predecessor(self):
        from tools.okx_overnight.f4full_pricing import recovery_policies
        self.assertIn(a,recovery_policies());self.assertIn(a.parent,recovery_policies())

    def test_pre_go_refusal_75_can_wait_but_nonresource_failure_stops(self):
        from tools import f4_cpu_chain_20261126 as chain
        from tools.okx_overnight import f4commission_control as ctl
        for refusal,native_exit,expected_starts in ((75,0,2),(1,0,1),(75,2,2)):
            now=a.WAIT_END-120
            samples=[dict(epoch=now-v,bytes=9*f.GIB) for v in (30,15,0)]
            initial=dict(samples=samples,end_epoch=now+1800)
            records={};children=[]
            class Child:
                def __init__(self,argv,*,pass_fds,cwd):
                    self.code=refusal if not children else None
                    self.go=os.dup(pass_fds[1]) if self.code is None else None;children.append(self)
                    if self.code is None:os.write(pass_fds[0],b'R')
                def poll(self):return self.code
                def wait(self,timeout=None):
                    if self.code is None:
                        self.code=native_exit if os.read(self.go,1)==b'G' else 1
                        os.close(self.go)
                    return self.code
            def document(path):
                if path.name=='resource-admission-attempt.json':return dict(epoch=now,end_epoch=now+1800)
                return initial
            with ExitStack() as stack:
                stack.enter_context(patch.dict(os.environ,{c.KEY:c.DISK_NAME}))
                stack.enter_context(patch.object(chain,'a',a))
                for name,value in (('authenticated',None),('native_pin',None),('memory',None),
                    ('charges',[]),('resource_ready',True),('available_memory',9*f.GIB),('read',b'{}')):
                    stack.enter_context(patch.object(chain,name,return_value=value))
                stack.enter_context(patch.object(chain,'doc',side_effect=document))
                stack.enter_context(patch.object(chain.time,'time',return_value=now))
                stack.enter_context(patch.object(chain,'put',side_effect=lambda path,v:records.setdefault(path.name,v)))
                stack.enter_context(patch.object(chain.subprocess,'Popen',side_effect=Child))
                stack.enter_context(patch.object(chain.select,'select',side_effect=lambda readers,*args:(readers,[],[])))
                stack.enter_context(patch.object(a,'ram_clock'))
                stack.enter_context(patch.object(ctl.activation,'host'))
                stack.enter_context(patch.object(a,'health'))
                if refusal==75 and native_exit==0:chain.disk_native_queue('native_a')
                else:
                    with self.assertRaises(f.Refused):chain.disk_native_queue('native_a')
            self.assertEqual(len(children),expected_starts)
            self.assertFalse(records['native_a-preintent-1-result.json']['action_started'])
            self.assertIn('native_a-slot-wait-debit.json',records)
            if refusal==75:self.assertTrue(records['native_a-queue-result.json']['action_started'])

    def test_real_selected_dispatch_uses_new_pair_not_old137(self):
        if os.environ.get(c.KEY)!=c.DISK_NAME:
            self.assertIn(c.DISK_NAME,c.EXACT_CONTEXTS);return
        from tools import f4_cpu_chain_20261126 as chain
        from tools.okx_overnight import f4exact_control as ctl,f4rewindow_control as control,f4_production18_native as native
        self.assertIs(chain.a,a);self.assertIs(ctl.a,a);self.assertIs(control.a,a)
        self.assertEqual(control.command('freeze_a')[-2:],('138','2'))
        self.assertEqual(control.command('native_b')[-2:],('139','1'))
        self.assertEqual(native.folder_for(138,2),c.context()['root']/'native-138-2g')
        self.assertIn('tests.test_okx_f4disk',native.NEW)
        self.assertEqual(native.DOC,a.EXECUTION_DOC)

if __name__=='__main__':unittest.main()
