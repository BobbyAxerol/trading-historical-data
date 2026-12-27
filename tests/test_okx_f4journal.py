"""Generated recovery authority/closeout fixtures; never host/runtime proof."""
import copy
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
from tools.okx_overnight import f4journal_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as f,n04_budget as d

class JournalAuthority(unittest.TestCase):
    def setUp(self):
        from tests import test_okx_f4now as old
        self.old=old.NowAuthority();self.old.setUp();self.addCleanup(self.old.doCleanups)
        self.old.close();self.old.install();self.db=self.old.db;self.now=self.old.now+10
        f.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now)
        self.card=b'generated journal-recovery card'
        _,pin=a.parent.authority(self.db)
        for key,value in (('PARENT_SHA',pin),('PROPOSAL',hashlib.sha256(self.card).hexdigest())):
            task=patch.object(a,key,value);task.start();self.addCleanup(task.stop)

    def close(self):
        self.db.execute('UPDATE reservations SET gets=2,response=54147 WHERE token=?',(a.OLD_FINITE,))
        f.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=2,response_bytes=54147),
            outcome='FAILED',fault=a.FAULT,now_ms=self.now+1)

    def install(self):
        return a.install(self.db,proposal_raw=self.card,source_sha256='a'*64,
            closeout_proof_sha256='b'*64,now_ms=self.now+2)

    def test_pending_failed_market_is_not_auto_adopted(self):
        with self.assertRaises(f.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_only_authenticated_additive_read_cap_changes(self):
        self.close();before=f.status(self.db,binding=a.BINDING,now_ms=self.now+2)
        policy=f.policy_sha();self.install()
        after=f.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(f.policy_sha(),policy)
        self.assertEqual(f.CAPS['read_bytes'],2048*f.GIB)
        self.assertEqual(after['caps'],dict(f.CAPS,read_bytes=2224*f.GIB))
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        limits=f.costs(read_bytes=2100*f.GIB)
        self.assertFalse(f._limits(limits))
        self.assertTrue(f._limits(limits,db=self.db))
        self.assertEqual(after['charged']['requests'],2)
        self.assertEqual(after['charged']['response_bytes'],54147)

    def test_only_exact_sixth_successor_no_seventh_or_retry(self):
        self.close();self.install()
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='c'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+3)
        f.reserve(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',
            source_sha='d'*64,budget=f.costs(cpu_millis=1),now_ms=self.now+3)
        f.settle(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=f.costs(cpu_millis=1),
            outcome='FAILED',fault='HARNESS',now_ms=self.now+4)
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='e'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+5)

    def test_changed_traffic_debt_tampered_authority_refused(self):
        self.close();self.install()
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute('DELETE FROM '+a.TABLE)
        self.db.execute('UPDATE reservations SET response=response+1 WHERE token=?',(a.OLD_FINITE,))
        with self.assertRaises(f.Refused):f.effective_caps(self.db)

    def test_unqualified_similarly_named_table_never_grants_read(self):
        self.db.execute('CREATE TABLE '+a.TABLE+'(body TEXT,sha256 TEXT)')
        with self.assertRaises(f.Refused):f.effective_caps(self.db)

class StoppedWork(unittest.TestCase):
    def setUp(self):
        from tools.okx_overnight import f4r_stop
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.clock=a.OLD_STARTED+10
        self.shared=d.DailyLedger(Path(self.tmp.name)/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=self.clock)
        self.addCleanup(self.shared.db.close);self.db=self.shared.db
        # Full exact original reservation in an isolated fixture DB only.
        self.db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?)',
            (a.OLD_SHARED,a.OLD_STARTED//d.DAY,'work','a'*64,a.OLD_SOURCE,0,a.OLD_STARTED,
                a.OLD_STARTED+a.OLD_WORK['wall_millis']-60000,f.encoded(a.OLD_WORK).decode(),None,'PENDING'))
        row=dict(self.db.execute('SELECT * FROM reservations').fetchone())
        self.body=dict(proposal_sha256=a.PROPOSAL,container_id=a.OLD_CONTAINER,
            source_zip_sha256=a.OLD_SOURCE,stopped_ms=a.OLD_STOPPED,verified_ms=self.clock+1000000,
            actual_GET=2,response_bytes=54147,worker_exited_1_no_oom_restart_0=True,
            host_and_waiter_terminal=True,shared_row_sha256=hashlib.sha256(f.encoded(row)).hexdigest())

    def register(self,body=None):
        from tools.okx_overnight.f4r_authority import immutable_record
        with f.transaction(self.db):return immutable_record(self.db,a.CLOSE,body or self.body)

    def test_late_admin_closeout_retains_full_resources_not_idle_wall(self):
        pin=self.register();stamp=a.OLD_STARTED+a.OLD_WORK['wall_millis']+100000
        result=self.shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,growth_bytes=123,now_ms=stamp,
            stopped_work_proof_sha256=pin)
        self.assertEqual(result['status'],'SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT')
        row=self.db.execute('SELECT * FROM reservations').fetchone()
        self.assertEqual(json.loads(row['actual']),a.OLD_WORK)
        self.assertEqual(row['state'],'SETTLED')
        self.assertEqual(self.db.execute('SELECT stop_reason FROM meta').fetchone()[0],'')

    def test_no_proof_retains_generic_late_accounting_stop(self):
        with self.assertRaises(ValueError):self.shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,
            growth_bytes=123,now_ms=a.OLD_STARTED+a.OLD_WORK['wall_millis']+100000)
        self.assertEqual(self.db.execute('SELECT state FROM reservations').fetchone()[0],'OVERRUN_STOP')

    def test_wrong_stop_flag_or_hash_refused_without_terminal_write(self):
        body=copy.deepcopy(self.body);body['host_and_waiter_terminal']=False
        pin=self.register(body)
        with self.assertRaises(f.Refused):self.shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,
            growth_bytes=0,now_ms=self.clock+1000001,stopped_work_proof_sha256=pin)
        self.assertEqual(self.db.execute('SELECT state FROM reservations').fetchone()[0],'PENDING')

    def test_cannot_refund_or_apply_to_another_work(self):
        pin=self.register()
        with self.assertRaises(f.Refused):self.shared.settle(a.OLD_SHARED,
            actual=dict(a.OLD_WORK,cpu_millis=0),growth_bytes=0,now_ms=self.clock+1000001,
            stopped_work_proof_sha256=pin)
        self.assertEqual(self.db.execute('SELECT actual FROM reservations').fetchone()[0],None)

class Context(unittest.TestCase):
    def test_system_metadata_context_list_matches_explicit_context_authorities(self):
        from tools.okx_overnight import f4_production18_protocol as protocol
        for name in (None,c.NAME,c.RM_NAME,*c.FULL_CONTEXTS):
            code=protocol.system_metadata_bootstrap(Path('/fixture/source.zip'),'a'*64,context_name=name)
            compile(code,'<metadata-fixture>','exec')
            if name:self.assertIn(repr(name),code)
        with self.assertRaises(ValueError):protocol.system_metadata_bootstrap(
            Path('/fixture/source.zip'),'a'*64,context_name='F4JOURNAL_LATEST')

    def test_fresh_imports_use_new_authority_and_names_without_io(self):
        code="""
from tools.okx_overnight import f4r_context as c, f4now_day as day, f4now_waiter as waiter
from tools.okx_overnight import f4_production18_runtime as runtime, f4finish_measure as measure
from tools.okx_overnight import f4_production18_native as native, f4_m5_precreate as precreate
assert day.a.__name__.endswith('.f4journal_authority')
assert day.TABLE=='f4_journal_recovery_shared_authority_20261119'
assert runtime.STAGE.name=='f4-stage-6'
assert runtime.container_name('canary')=='primus-hmd-okx-f4-journal-stage6-canary'
assert waiter.UNIT=='primus-hmd-okx-f4-journal-waiter-20261119.service'
assert waiter.a.DEADLINE==1795316400
assert '--unit=primus-hmd-okx-f4-journal-canary-1-20261119' in waiter.argv('canary-1','fixture')
assert native.folder_for(40,2).name=='native-40-2g'
assert native.folder_for(41,1).name=='native-41-1g'
try:native.folder_for(40,1)
except AssertionError:pass
else:raise AssertionError('wrong memory accepted')
assert measure.FOLDER.name=='whole-mode-measurement-journal'
assert precreate.FOLDER.name=='f4-journal-precreate'
assert runtime.packet.WHOLE_CAPS['read_bytes']==6449967136768
"""
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.JOURNAL_NAME}))

    def test_exact_paths_profiles_authority_and_fixed_clock(self):
        for name,pair in ((c.JOURNAL_NAME,('native-40-2g','native-41-1g')),
                (c.JOURNAL_CORRECTED_NAME,('native-42-2g','native-43-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context();self.assertEqual(value['stage'].name,'f4-stage-6')
                self.assertEqual(value['native_pair'],pair)
                self.assertEqual(c.authority_module(name),a)
                self.assertEqual(c.expanded_cap(),6*1024**2)
                self.assertIn('f4-stage-6',c.allocation_stages())
                self.assertEqual(c.stage_pattern(),'f4-stage-[1-6]')
        self.assertEqual(a.PREP_END,1795118400)
        self.assertEqual(a.DEADLINE,1795316400)
        self.assertEqual(a.WHOLE_READ_CAP,a.parent.WHOLE_READ_CAP+176*f.GIB)
        with patch.dict(os.environ,{c.KEY:c.NOW_NAME}):
            self.assertNotIn('f4-stage-6',c.allocation_stages())
            self.assertEqual(c.stage_pattern(),'f4-stage-[1-5]')

    def test_new_stage6_registration_only_explicit_new_context(self):
        from tests.test_okx_finish_f4_worker import registration,NOW
        from tools.okx_overnight import f_finish_f4_worker as worker
        reg=registration();reg['relative_folder']='f4-stage-6/fixtures'
        with patch.dict(os.environ,{c.KEY:c.JOURNAL_NAME}):
            self.assertEqual(worker.registration(reg,relative=reg['relative_folder'],now=NOW),reg['work_limits'])
        with patch.dict(os.environ,{c.KEY:c.NOW_NAME}):
            with self.assertRaises(ValueError):worker.registration(reg,relative=reg['relative_folder'],now=NOW)
