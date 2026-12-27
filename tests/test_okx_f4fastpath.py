"""Small generated-ledger fixtures, never live-data qualification."""
import hashlib
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4fastpath as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record
from tests.test_okx_f4dated_authority import fixture_body

def body():
    old=fixture_body()
    return dict(a.expected(),**{k:old[k] for k in ('parent_sha256','host_authority_sha256',
        'financial_row_sha256','read_reconciliation_sha256')},source_commit='a'*40,
        source_sha256='b'*64,retained_sha256='c'*64)

class Fastpath(unittest.TestCase):
    def test_exact_new_context_and_unchanged_financial_stage(self):
        with patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}):
            self.assertIs(c.authority_module(c.FASTPATH_NAME),a)
            ctx=c.context()
            self.assertEqual(ctx['native_pair'],('native-128-2g','native-129-1g'))
            self.assertEqual(ctx['stage_name'],'f4-stage-10')
            self.assertEqual(ctx['token'],a.TOKEN)
            self.assertEqual(ctx['worker_token'],a.parent.WORKER_TOKEN)
            self.assertEqual(ctx['deadline'],a.parent.DEADLINE)
            self.assertNotEqual(a.TOKEN,a.parent.TOKEN)

    def test_additive_only_offline_caps_keep_all_network_and_old_costs(self):
        for field in ('PRICING_PREP','NEW','INCLUSIVE','CAPS','FINITE_CAPS','WHOLE_CAPS'):
            for key,value in getattr(a.parent,field).items():
                self.assertEqual(getattr(a,field)[key],value+a.PREP.get(key,0))
        self.assertEqual(a.FINITE_CAPS['cpu_millis'],269300000)
        self.assertEqual(a.STAGE_CAP[0],195300000)
        self.assertEqual(a.WHOLE_CAPS['cpu_millis'],427300000)
        self.assertEqual(a.PREP['requests'],0)
        self.assertEqual(a.DATED_CAPS,a.parent.DATED_CAPS)
        self.assertEqual(a.PRICING_PREP['cpu_millis']-a.parent.PRICING_PREP['cpu_millis'],5000000)

    def test_exact_card_rejects_mutations_and_bool(self):
        a.validate(body())
        for key,value in (('native_numbers',[126,127]),('worker_old_cpu_seconds',241),
            ('total_pending_holds',3),('new_financial_workers',False),('old_costs_reset',True),
            ('prep_end_epoch',a.PREP_END+1),('deadline_epoch',a.DEADLINE+1)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)

    def test_full_posted_plan_within_full_new_prep(self):
        for key in ('cpu_millis','read_bytes','output_bytes'):
            self.assertLessEqual(a.whole_plan()[key],a.PREP[key])
        self.assertEqual(a.whole_plan()['wall_seconds'],9000)
        self.assertEqual(a.plan()['actions']['finite']['cpu_millis'],630000)
        self.assertEqual(a.plan()['actions']['ongoing']['cpu_millis'],930000)
        self.assertEqual(a.plan()['actions']['create']['cpu_millis'],20000)

    def test_fixed_source_clock_and_complete_admission_never_reset(self):
        a.clock(a.SOURCE_PREP_FIRST,initial=True)
        for now in (True,float('nan'),float('inf'),a.PREP_END):
            with self.subTest(now=now),self.assertRaises(f.Refused):a.clock(now)
        # Idle normal-slot wait is separately capped; never invent an earlier
        # launch-relative deadline than the card's fixed23:00VN PREP end.
        self.assertEqual(a.SOURCE_WALL_UPPER,1800)
        a.clock(a.SOURCE_PREP_FIRST+1800,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END-9000,initial=True)

    def test_immutable_authority_no_reservation_rewrite(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}),\
                patch.object(a,'predecessor',return_value=(fixture_body(),a.OLD_AUTHORITY)),\
                patch.object(a,'holds'):
            db.execute('CREATE TABLE reservations(token,state)')
            db.execute("INSERT INTO reservations VALUES('old','PENDING')")
            before=db.execute('SELECT * FROM reservations').fetchall()
            result=a.install(db,source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,
                now_ms=a.SOURCE_PREP_FIRST*1000)
            self.assertEqual(result['authority'],body())
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
            with self.assertRaises(f.Refused):a.install(db,source_commit='a'*40,source_sha256='b'*64,
                retained_sha256='c'*64,now_ms=a.SOURCE_PREP_FIRST*1000)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+a.TABLE)

    def test_absent_authority_is_not_self_activation(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}):
            self.assertEqual(a.effective_caps(db,{'old':1}),{'old':1})
            self.assertEqual(a.shared_caps(db,now_ms=a.FIRST*1000,base={'old':1},complete=False),{'old':1})
            self.assertFalse(a.permits_extra_hold(db,token='a'*64,stage='F4',kind='PREP',
                budget=a.PREP,source_sha='b'*64,now_ms=a.FIRST*1000))

    def test_explicit_bootstrap_checks_exact_predecessor_before_deadline(self):
        with patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}),patch.object(a,'exists',return_value=False),\
                patch.object(a.parent,'exists',return_value=True),patch.object(a,'predecessor') as old,\
                patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE):
            self.assertEqual(f.effective_deadline(None),a.DEADLINE);old.assert_called_once_with(None)
        with patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}),patch.object(a,'exists',return_value=True),\
                patch.object(a,'authenticated_deadline',side_effect=f.Refused('changed witness')),\
                patch.object(a,'predecessor') as old:
            with self.assertRaises(f.Refused):f.effective_deadline(None)
            old.assert_not_called()

    def test_financial_alias_requires_new_join_not_old_native_pass(self):
        with patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}),\
                patch.object(a,'financial_source',return_value=a.parent.terms.ORIGINAL_ZIP) as checked:
            self.assertEqual(a.parent.financial_source(None,token=a.WORKER_TOKEN,executable_sha256='e'*64),
                a.parent.terms.ORIGINAL_ZIP)
            checked.assert_called_once_with(None,token=a.WORKER_TOKEN,executable_sha256='e'*64)

    def test_only_exact_new_token_can_add_one_fourth_offline_hold(self):
        with patch.dict(os.environ,{c.KEY:c.FASTPATH_NAME}),patch.object(a,'exists',return_value=True),\
                patch.object(a,'authority',return_value=(body(),'a'*64)),patch.object(a,'holds') as holds:
            self.assertTrue(a.permits_extra_hold(None,token=a.TOKEN,stage='F4',kind='PREP',
                budget=a.PREP,source_sha='b'*64,now_ms=a.SOURCE_PREP_FIRST*1000))
            holds.assert_called_once_with(None,added=False)
            for key,value in (('token',a.WORKER_TOKEN),('kind','WORKER'),('source_sha','c'*64)):
                args=dict(token=a.TOKEN,stage='F4',kind='PREP',budget=a.PREP,source_sha='b'*64,
                    now_ms=a.SOURCE_PREP_FIRST*1000);args[key]=value
                if key=='source_sha':
                    with self.assertRaises(f.Refused):a.permits_extra_hold(None,**args)
                else:self.assertFalse(a.permits_extra_hold(None,**args))

    def test_settlement_preserves_full_failed_old_and_full_new_cost_without_refund(self):
        with patch.object(a,'pending') as checked,patch.object(f,'settle') as settle:
            a.settle_preparation(None,now_ms=123)
            checked.assert_called_once_with(None,now_ms=123)
            old,new=[v.kwargs for v in settle.call_args_list]
            self.assertEqual((old['token'],old['actual'],old['outcome']),
                (a.parent.TOKEN,a.parent.PREP,'FAILED'))
            self.assertEqual(old['fault'],'F4_PRIOR_MATCHING_CPU_PHASE_STOP')
            self.assertEqual((new['token'],new['actual'],new['outcome']),(a.TOKEN,a.PREP,'PASS'))
            self.assertEqual(old['actual']['cpu_millis']+new['actual']['cpu_millis'],8600000)

    def test_exact_four_holds_rejects_foreign_missing_and_mutated_old_rows(self):
        from contextlib import ExitStack
        from tools import f4_host_recovery_20261125 as host
        with sqlite3.connect(':memory:',isolation_level=None) as db,ExitStack() as stack:
            db.execute('CREATE TABLE reservations(token,stage,kind,source_sha,state,reserved,actual,gets,response,fault)')
            worker=('F4','WORKER',a.parent.terms.ORIGINAL_ZIP,'PENDING',f.encoded(host.WORKER_LIMIT).decode(),None,0,0,None)
            old=dict(fixture_body(),financial_row_sha256=hashlib.sha256(f.encoded(worker)).hexdigest())
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?)',(a.WORKER_TOKEN,*worker))
            for token,cap,source in ((a.parent.TOKEN,a.parent.PREP,'old-prep'),
                    (a.HOST_TOKEN,a.HOST_PREP,'host-prep'),(a.TOKEN,a.PREP,'b'*64)):
                db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?)',
                    (token,'F4','PREP',source,'PENDING',f.encoded(cap).decode(),None,0,0,None))
            stack.enter_context(patch.object(a,'predecessor',return_value=(old,a.OLD_AUTHORITY)))
            stack.enter_context(patch.object(a,'authority',return_value=(body(),'a'*64)))
            stack.enter_context(patch.object(host,'authority',return_value=({'source_sha256':'host-prep'},'a'*64)))
            stack.enter_context(patch.object(a.parent,'_record',return_value=({'source_sha256':'old-prep'},'a'*64)))
            a.holds(db,added=True)
            for column,value in (('gets',1),('response',1),('state','PASS'),('source_sha','other'),('reserved','{}')):
                before=db.execute('SELECT '+column+' FROM reservations WHERE token=?',(a.parent.TOKEN,)).fetchone()[0]
                db.execute('UPDATE reservations SET '+column+'=? WHERE token=?',(value,a.parent.TOKEN))
                with self.subTest(column=column),self.assertRaises(f.Refused):a.holds(db,added=True)
                db.execute('UPDATE reservations SET '+column+'=? WHERE token=?',(before,a.parent.TOKEN))
            with self.assertRaises(f.Refused):a.holds(db,added=False)
            db.execute("INSERT INTO reservations VALUES('foreign','F4','PREP','bad','PENDING','{}',NULL,0,0,NULL)")
            with self.assertRaises(f.Refused):a.holds(db,added=True)

if __name__=='__main__':unittest.main()
