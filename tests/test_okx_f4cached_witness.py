"""Generated immutable metadata only; no runtime authority or native PASS."""
from contextlib import ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4prep_closeout as a,f4cached_witness as q
from tools.okx_overnight import f4prep_closeout_action as action,f4prep_closeout_control as control
from tools.okx_overnight import f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record
from tests import test_okx_f4prep_closeout as closeout_tests


class CachedWitnessTests(unittest.TestCase):
    def body(self):
        return dict(deepcopy(q.expected()),closeout_sha256=self.parent_pin,source_commit='a'*40,
            source_sha256='b'*64,original_plan_sha256='c'*64,amended_plan_sha256='d'*64,
            retained_sha256='e'*64)

    def fixture(self,*,qualification=True):
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.CACHED_NAME}))
        db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(db.close)
        f.create(db,binding=a.BINDING,now_ms=f.ACTIVATED*1000)
        body=closeout_tests.CloseoutTests().body();self.parent_pin=immutable_record(db,a.TABLE,body)
        self.predecessor=stack.enter_context(patch.object(a,'predecessor',return_value=('a'*64,'b'*64)))
        a._DEADLINE_WITNESSES.clear();self.addCleanup(a._DEADLINE_WITNESSES.clear)
        if qualification:immutable_record(db,q.TABLE,self.body())
        return db

    def test_explicit_same_financial_authority_and_fresh_pair_paths(self):
        with patch.dict(os.environ,{c.KEY:c.CACHED_NAME}):
            value=c.context()
            self.assertIs(c.authority_module(c.CACHED_NAME),a)
            self.assertEqual(value['root'],c.CONTROL/a.ROOT_NAME)
            self.assertEqual(value['native_pair'],('native-100-2g','native-101-1g'))
            self.assertEqual(value['token'],a.TOKEN)
            self.assertEqual((value['first'],value['prep_end'],value['deadline']),
                (a.FIRST,a.PREP_END,a.DEADLINE))

    def test_all_old_uppers_retained_and_complete_plan_fits_same_prep(self):
        plan=q.plan();self.assertEqual(plan['original_actions'],control.ACTIONS)
        self.assertEqual(set(q.EXTRA),{'freeze100','native100','freeze101','native101','finite_cached'})
        for k,v in control.ACTIONS.items():self.assertEqual(plan['actions'][k],v)
        self.assertEqual(plan['full_upper_total'],dict(cpu_millis=4880000,
            read_bytes=81906368512,output_bytes=2308964352))
        self.assertTrue(all(v<=a.PREP[k] for k,v in plan['full_upper_total'].items()))

    def test_hot_path_authenticates_once_but_refreshes_at_fifteen_seconds(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',return_value=100) as clock:
            for _ in range(1500):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(self.predecessor.call_count,1)
            clock.return_value=114.999;a.authenticated_deadline(db)
            self.assertEqual(self.predecessor.call_count,1)
            clock.return_value=115;a.authenticated_deadline(db)
            self.assertEqual(self.predecessor.call_count,2)

    def test_backward_clock_compared_to_last_read_not_last_auth(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',side_effect=[100,110,109]):
            a.authenticated_deadline(db);a.authenticated_deadline(db)
            with self.assertRaisesRegex(Exception,'BACKWARD_CLOCK'):a.authenticated_deadline(db)

    def test_exact_db_identity_no_cross_connection_cache_and_bounded_four(self):
        first=self.fixture();others=[]
        for _ in range(4):
            db=sqlite3.connect(':memory:',isolation_level=None);first.backup(db)
            self.addCleanup(db.close);others.append(db)
        with patch.object(a.time,'monotonic',return_value=100):
            for db in [first,*others]:a.authenticated_deadline(db)
            self.assertEqual(len(a._DEADLINE_WITNESSES),4)
            self.assertNotIn(first,a._DEADLINE_WITNESSES)
            self.assertEqual(self.predecessor.call_count,5)
            a.authenticated_deadline(first)
            self.assertEqual(self.predecessor.call_count,6)

    def test_changed_valid_hash_bytes_refuse_immediately_without_auto_repin(self):
        db=self.fixture();a.authenticated_deadline(db)
        for operation in ('insert','update','delete'):db.execute('DROP TRIGGER '+q.TABLE+'_'+operation)
        body=self.body();body['source_commit']='f'*40;raw=f.encoded(body).decode()
        db.execute('UPDATE '+q.TABLE+' SET body=?,sha256=?',(raw,hashlib.sha256(raw.encode()).hexdigest()))
        with self.assertRaisesRegex(Exception,'NO_REPIN'):a.authenticated_deadline(db)

    def test_bad_hash_refuses_even_inside_ttl(self):
        db=self.fixture();a.authenticated_deadline(db)
        db.execute('DROP TRIGGER '+a.TABLE+'_update');db.execute('UPDATE '+a.TABLE+" SET body='{}'")
        with self.assertRaisesRegex(Exception,'RECORD_HASH'):a.authenticated_deadline(db)

    def test_full_ancestry_failure_at_ttl_is_not_cached_pass(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',return_value=100) as clock:
            a.authenticated_deadline(db);self.predecessor.side_effect=ValueError('ancestry changed')
            clock.return_value=115
            with self.assertRaisesRegex(Exception,'ancestry changed'):a.authenticated_deadline(db)

    def test_meta_stop_binding_policy_and_clock_are_checked_every_call(self):
        db=self.fixture();now=1795429000000;f._meta(db,a.BINDING,now)
        for statement,pattern in (("UPDATE meta SET stop_reason='retained'",'STOPPED'),
                ("UPDATE meta SET binding='"+'a'*64+"'",'BINDING'),
                ("UPDATE meta SET policy='"+'b'*64+"'",'BINDING'),
                ('UPDATE meta SET last_ms='+str(now+1),'BACKDATED')):
            db.execute('SAVEPOINT mutable')
            db.execute(statement)
            with self.assertRaisesRegex(Exception,pattern):f._meta(db,a.BINDING,now)
            db.execute('ROLLBACK TO mutable');db.execute('RELEASE mutable')
        self.assertEqual(self.predecessor.call_count,1)

    def test_qualification_never_inherits_old_context(self):
        db=self.fixture();a.authenticated_deadline(db)
        with patch.dict(os.environ,{c.KEY:c.CLOSEOUT_NAME}):
            with self.assertRaisesRegex(Exception,'RETIRED'):a.authenticated_deadline(db)
            with self.assertRaisesRegex(Exception,'EXPLICIT_CONTEXT'):q.authenticate(db,parent_sha256=self.parent_pin)

    def test_amendment_immutable_exact_clocks_caps_and_ancestor(self):
        db=self.fixture();q.authenticate(db,parent_sha256=self.parent_pin)
        for key,value in (('prep_caps',dict(a.PREP,requests=21)),('max_actual_starts',28),
                ('deadline_epoch',a.DEADLINE+1),('new_get_quota',1),('source_commit','x'*40)):
            body=self.body();body[key]=value
            with self.assertRaises(Exception):q.validate(body)
        with self.assertRaisesRegex(Exception,'SAME_FINANCIAL'):q.authenticate(db,parent_sha256='f'*64)
        for operation in ('DELETE FROM '+q.TABLE,'UPDATE '+q.TABLE+" SET body='{}'"):
            with self.assertRaises(sqlite3.IntegrityError):db.execute(operation)

    def test_install_changes_no_financial_row_and_cannot_repeat(self):
        db=self.fixture(qualification=False)
        def row(token,state,budget,actual):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (token,'F4','PREP','d'*64,f.encoded(budget).decode(),
                f.encoded(actual).decode() if actual is not None else None,state,
                'PREP_FIT_UNPROVEN_RETAINED' if state=='FAILED' else None,0,None,0,0))
        row(a.original.TOKEN,'FAILED',a.original.PREP,a.OLD_ACTUAL);row(a.TOKEN,'PENDING',a.PREP,None)
        before=db.execute('SELECT * FROM reservations').fetchall()
        with patch.object(q,'PROPOSAL',hashlib.sha256(b'card').hexdigest()):
            args=dict(proposal_raw=b'card',source_commit='a'*40,source_sha256='b'*64,
                retained_sha256='c'*64,original_plan_sha256='d'*64,amended_plan_sha256='e'*64,
                now_ms=1795429000000)
            q.install(db,**args);a.pending(db,now_ms=1795429000001)
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
            with self.assertRaisesRegex(Exception,'ONE_AMENDMENT'):q.install(db,**args)
            db.execute("UPDATE reservations SET gets=1 WHERE token=?",(a.TOKEN,))
            # pending's current authority is not the immutable deadline cache.
            # The original API exposes traffic separately; this amendment
            # installer MUST refuse any replay regardless of cached clock.
            with self.assertRaises(Exception):q.install(db,**args)

    def test_pending_reservation_not_cached_with_deadline(self):
        db=self.fixture()
        with patch.object(a,'closed_prep'):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (a.TOKEN,'F4','PREP','d'*64,f.encoded(a.PREP).decode(),None,'PENDING',None,0,None,0,0))
            a.pending(db,now_ms=1795429000000)
            db.execute("UPDATE reservations SET state='FAILED',actual=reserved WHERE token=?",(a.TOKEN,))
            with self.assertRaisesRegex(Exception,'METERED_PENDING'):a.pending(db,now_ms=1795429000001)

    def test_exact_failed_action_only_is_exempted_not_retryable(self):
        with tempfile.TemporaryDirectory() as directory,patch.dict(os.environ,{c.KEY:c.CACHED_NAME}):
            root=Path(directory);oldplan=dict(actions=control.ACTIONS,full_upper_total=control.plan_totals(),
                original_first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
                no_missing_counter_refund=True)
            (root/'action-plan.json').write_text(json.dumps(oldplan))
            (root/'action-finite-intent.json').write_text(json.dumps(dict(name='finite')))
            (root/'action-finite-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
            with patch.object(q,'amended_plan'),patch.object(q,'failed_proof'):
                action.post(root,'freeze100',now_ms=1795429000000)
                with self.assertRaisesRegex(Exception,'UNRESOLVED'):action.post(root,'native100',now_ms=1795429000001)
                (root/'action-freeze100-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
                with self.assertRaisesRegex(Exception,'FAILED_ACTION'):action.post(root,'native100',now_ms=1795429000002)
                with self.assertRaisesRegex(Exception,'ONLY_ADDITIVE'):action.post(root,'finite',now_ms=1795429000003)

    def test_fresh_import_routes_actual_new_native_and_matching_names(self):
        code='''from tools.okx_overnight import f4r_context as c
from tools.okx_overnight import f4_production18_native as n,f4full_measure as m,f4now_day as day
assert n.folder_for(100,2).name=='native-100-2g'
assert n.folder_for(101,1).name=='native-101-1g'
assert m.folder().name=='full-density-cached-witness'
assert '-cached-witness-' in m.container_name('finite')
assert day.TABLE=='f4_stage9_reschedule_shared_authority_20261123'
assert day.a.TOKEN==c.context()['token']
try:n.folder_for(98,2)
except AssertionError:pass
else:raise AssertionError('old alias')
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.CACHED_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)


if __name__=='__main__':unittest.main()
