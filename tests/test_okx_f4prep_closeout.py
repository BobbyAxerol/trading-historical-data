"""Generated ledgers/metadata only: no runtime grant or native PASS claim."""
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
from tools.okx_overnight import f4prep_closeout as a, f4prep_closeout_control as ctl
from tools.okx_overnight import f4prep_closeout_action as action
from tools.okx_overnight import f4reschedule_authority as old, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record


class CloseoutTests(unittest.TestCase):
    def body(self):
        return dict(deepcopy(a.expected()),reschedule_sha256='a'*64,hold_join_sha256='b'*64,
            source_commit='c'*40,source_sha256='d'*64,retained_sha256='e'*64)

    def fixture(self):
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.CLOSEOUT_NAME}))
        db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(db.close)
        f.create(db,binding=a.BINDING,now_ms=f.ACTIVATED*1000)
        def row(token,stage,kind,state,budget,actual,started=0,fault=None):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (token,stage,kind,'d'*64,f.encoded(budget).decode(),
                 f.encoded(actual).decode() if actual is not None else None,
                 state,fault,started,None,0,0))
        row('1'*64,'F2','PREP','PASS',{k:old.RETAINED[k]-old.RETAINED_STAGE[k] for k in a.NEW},
            {k:old.RETAINED[k]-old.RETAINED_STAGE[k] for k in a.NEW})
        for n,(state,fault) in enumerate(a.OLD_HISTORY):
            value=old.RETAINED_STAGE if n==0 else f.costs()
            row(hashlib.sha256(('old-worker-'+str(n)).encode()).hexdigest(),'F4','WORKER',state,
                value,value,started=n,fault=fault)
        row(old.TOKEN,'F4','PREP','PENDING',old.PREP,None)
        stack.enter_context(patch.object(a,'predecessor',return_value=('a'*64,'b'*64)))
        stack.enter_context(patch.object(f,'effective_caps',return_value=a.FINITE_CAPS))
        stack.enter_context(patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)))
        return db

    def install(self,db):
        with patch.object(a,'PROPOSAL',hashlib.sha256(b'card').hexdigest()):
            return a.install(db,proposal_raw=b'card',source_commit='c'*40,source_sha256='d'*64,
                retained_sha256='e'*64,now_ms=1795427000000)

    def append(self,db):
        return immutable_record(db,a.TABLE,self.body())

    def test_exact_context_separate_path_pair_and_same_clocks(self):
        with patch.dict(os.environ,{c.KEY:c.CLOSEOUT_NAME}):
            self.assertIs(c.authority_module(c.CLOSEOUT_NAME),a)
            value=c.context()
            self.assertEqual(value['native_pair'],('native-98-2g','native-99-1g'))
            self.assertEqual(value['root'],c.CONTROL/a.ROOT_NAME)
            self.assertEqual((value['first'],value['prep_end'],value['deadline']),
                (old.FIRST,old.PREP_END,old.DEADLINE))
        self.assertEqual(a.WORKER_TOKEN,old.WORKER_TOKEN)
        self.assertNotEqual(a.TOKEN,old.TOKEN)
        self.assertEqual(a.remaining(0),10440)
        self.assertEqual(a.remaining(0,native=0,finite_profile=False),5460)

    def test_only_disclosed_non_network_caps_added(self):
        for name in ('FINITE_CAPS','WHOLE_CAPS'):
            before=getattr(old,name);after=getattr(a,name)
            for key,delta in f.costs(cpu_millis=5000000,read_bytes=96*f.GIB,output_bytes=4*f.GIB).items():
                self.assertEqual(after[key]-before[key],delta)
        self.assertEqual(a.STAGE_CAP,tuple(x+y for x,y in zip(old.STAGE_CAP,(5000000,96*f.GIB,4*f.GIB))))
        self.assertEqual(a.NEW,old.NEW)
        self.assertEqual((a.DAY_CAPS,a.DATED_CAPS),(old.DAY_CAPS,old.DATED_CAPS))

    def test_exact_witness_rejects_clock_quota_source_drift(self):
        a.validate(self.body())
        for key,value in (('deadline_epoch',a.DEADLINE+1),('new_get_quota',1),
                ('prep_token',old.TOKEN),('source_commit','x'*40),('max_actual_starts',25),
                ('new_day_quota',True)):
            body=self.body();body[key]=value
            with self.assertRaises(Exception):a.validate(body)

    def test_install_does_not_change_original_pending_reservation(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations').fetchall()
        value=self.install(db)
        self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
        # Proposal pin patched only in this generated fixture; no runtime card.
        with patch.object(a,'PROPOSAL',value['authority']['proposal_sha256']):
            self.assertEqual(a.witness(db)[1],value['sha256'])
        for operation in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET body='{}'"):
            with self.assertRaises(sqlite3.IntegrityError):db.execute(operation)

    def test_real_api_recovery_retains_full_unknown_and_uses_new_token_once(self):
        db=self.fixture();self.append(db);before=f._totals(db)
        a.recover(db,source_sha256='d'*64,now_ms=1795427000000)
        row=db.execute('SELECT state,fault,actual,gets,response FROM reservations WHERE token=?',(old.TOKEN,)).fetchone()
        self.assertEqual(row[:2],('FAILED','PREP_FIT_UNPROVEN_RETAINED'))
        self.assertEqual(json.loads(row[2]),a.OLD_ACTUAL);self.assertEqual(row[3:],(0,0))
        after=f._totals(db)
        for key in ('cpu_millis','read_bytes','output_bytes'):
            self.assertEqual(after[key],before[key]+a.PREP[key])
        self.assertEqual(after['requests'],before['requests'])
        self.assertEqual(after['response_bytes'],before['response_bytes'])
        self.assertEqual(db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall(),[(a.TOKEN,)])
        self.assertEqual(db.execute('SELECT stop_reason FROM meta').fetchone(),(None,))
        a.pending(db,now_ms=1795427000001)
        with self.assertRaisesRegex(Exception,'ONE_NEW_TOKEN'):a.recover(db,source_sha256='d'*64,now_ms=1795427000002)

    def test_bootstrap_witness_alone_is_not_worker_or_pending_authority(self):
        db=self.fixture();self.append(db)
        self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
        with self.assertRaisesRegex(Exception,'OLD_UNKNOWN'):a.authority(db)
        with self.assertRaisesRegex(Exception,'OLD_UNKNOWN'):a.pending(db,now_ms=1795427000000)

    def test_partial_recovery_never_implicitly_resumes(self):
        db=self.fixture();self.append(db)
        f.settle(db,binding=a.BINDING,token=old.TOKEN,actual=a.OLD_ACTUAL,
            outcome='FAILED',fault='PREP_FIT_UNPROVEN_RETAINED',now_ms=1795427000000)
        with self.assertRaisesRegex(Exception,'METERED_PENDING'):a.pending(db,now_ms=1795427000001)
        with self.assertRaises(Exception):a.recover(db,source_sha256='d'*64,now_ms=1795427000002)

    def test_second_witness_or_wrong_old_gets_refuses_before_new_start(self):
        db=self.fixture();self.install(db)
        with self.assertRaisesRegex(Exception,'SECOND_RECOVERY'):self.install(db)
        db2=sqlite3.connect(':memory:',isolation_level=None);db.backup(db2)
        self.addCleanup(db2.close)
        db2.execute('UPDATE reservations SET gets=1 WHERE token=?',(old.TOKEN,))
        with self.assertRaises(Exception):a.closed_prep(db2)

    def test_exact_admission_boundary_and_existing_stop(self):
        db=self.fixture()
        args=dict(proposal_raw=b'card',source_commit='c'*40,source_sha256='d'*64,retained_sha256='e'*64)
        with patch.object(a,'PROPOSAL',hashlib.sha256(b'card').hexdigest()):
            with self.assertRaisesRegex(Exception,'REMAINING_CLOCK'):
                a.install(db,now_ms=(a.PREP_END-10440)*1000,**args)
            db.execute("UPDATE meta SET stop_reason='retained'")
            with self.assertRaisesRegex(Exception,'NO_STOP_CLEARING'):
                a.install(db,now_ms=1795427000000,**args)

    def test_complete_posted_plan_fits_and_never_uses_device_io_as_read_count(self):
        total=ctl.plan_totals()
        self.assertTrue(all(total[k]<=a.PREP[k] for k in total))
        bad=deepcopy(ctl.ACTIONS);bad['planning']['read_bytes']=a.PREP['read_bytes']
        with self.assertRaisesRegex(Exception,'UPPERS_FIT'):ctl.plan_totals(bad)

    def test_action_is_preposted_and_unfinished_or_failed_action_blocks_next(self):
        with tempfile.TemporaryDirectory() as directory,patch.dict(os.environ,{c.KEY:c.CLOSEOUT_NAME}):
            root=Path(directory)
            plan=dict(actions=ctl.ACTIONS,full_upper_total=ctl.plan_totals(),original_first_epoch=a.FIRST,
                prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,no_missing_counter_refund=True)
            (root/'action-plan.json').write_text(json.dumps(plan))
            action.post(root,'freeze98',now_ms=1795427000000)
            self.assertTrue((root/'action-freeze98-intent.json').is_file())
            with self.assertRaisesRegex(Exception,'UNRESOLVED_ACTION'):
                action.post(root,'native98',now_ms=1795427000001)
            (root/'action-freeze98-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
            with self.assertRaisesRegex(Exception,'FAILED_ACTION'):
                action.post(root,'native98',now_ms=1795427000002)
            with self.assertRaisesRegex(Exception,'NO_RETRY'):
                action.post(root,'freeze98',now_ms=1795427000003)

    def test_old_context_does_not_inherit_new_witness_or_caps(self):
        db=self.fixture();self.append(db)
        for name in (c.HOLD_JOIN_NAME,c.RESCHEDULE_NAME,''):
            with patch.dict(os.environ,{c.KEY:name}):
                with self.assertRaisesRegex(Exception,'EXPLICIT_CONTEXT'):a.witness(db)
                self.assertEqual(a.effective_caps(db,{'old':1}),{'old':1})

    def test_fresh_import_routes_all_producers_and_keeps_original_day_witness(self):
        code='''from tools.okx_overnight import f4r_context as c
from tools.okx_overnight import f4_production18_native as n, f4full_measure as m, f4now_day as day
assert n.folder_for(98,2).name=='native-98-2g'
assert n.folder_for(99,1).name=='native-99-1g'
assert n.DOC=='OKX_F4_PREP_ACCOUNTING_CLOSEOUT_EXECUTION_20261123.md'
assert m.folder().parent==c.context()['root']
assert day.TABLE=='f4_stage9_reschedule_shared_authority_20261123'
assert day.a.TOKEN==c.context()['token']
try:n.folder_for(97,1)
except AssertionError:pass
else:raise AssertionError('old native alias')
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.CLOSEOUT_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)


if __name__=='__main__':unittest.main()
