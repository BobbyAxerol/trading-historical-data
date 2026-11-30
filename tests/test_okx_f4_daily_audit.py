"""Generated exact audit/pending/immutable graph fixtures, no host qualification."""
from copy import deepcopy
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4_daily_audit as a,f4full_manifest as m,f4r_context as c
from tools.okx_overnight import f4_production18_install as root,n04_budget as daily,f4r_stop
from tests.test_okx_f4full import manifest,encoded


class DailyAuditTests(unittest.TestCase):
    def setUp(self):
        self.old=manifest();self.new=deepcopy(self.old)
        self.audit=encoded(dict(status='pass',rows=123))
        self.new['updated_at']='2026-11-20T01:12:19+00:00'
        self.new['datasets'][5]['audit_sha256']=m.sha(self.audit)
        self.now=1795446000000

    def check(self):return a.compare(encoded(self.old),encoded(self.new),self.audit,now_ms=self.now)

    def test_exact_both_leaves_full_diff_and_independent_pass_audit(self):
        result=self.check()
        self.assertEqual({tuple(p) for p in result['diff']['changed_paths']},m.ALLOWED)
        self.assertEqual(result['source_audit_sha256'],hashlib.sha256(self.audit).hexdigest())
        self.assertFalse(result['work_started'])

    def test_other_context_has_no_automatic_handoff(self):
        for name in ('',c.GAP_NAME,c.CLOCK_NAME,c.PINJOIN_NAME):self.assertFalse(a.enabled(name))
        self.assertTrue(a.enabled(c.RESCHEDULE_NAME))

    def test_single_leaf_or_other_dataset_and_order_change_refuse(self):
        for change in ('clock','audit','other','order'):
            original=deepcopy(self.new)
            if change=='clock':self.new['updated_at']=self.old['updated_at']
            elif change=='audit':self.new['datasets'][5]['audit_sha256']=self.old['datasets'][5]['audit_sha256']
            elif change=='other':self.new['datasets'][18]['unapproved']=True
            else:self.new['datasets'].reverse()
            with self.assertRaises(Exception):self.check()
            self.new=original

    def test_bad_or_mismatched_audit_never_qualifies(self):
        for raw in (b'{}',b'{"status":"fail"}',b'{"status":"pass","status":"pass"}',b'x'*65537):
            self.audit=raw;self.new['datasets'][5]['audit_sha256']=m.sha(raw)
            with self.assertRaises(Exception):self.check()
        self.audit=b'{"status":"pass"}'
        with self.assertRaises(Exception):self.check()

    def test_backwards_ambiguous_future_and_equal_time_refuse(self):
        for value in ('2026-11-19T01:12:26+00:00','2026-11-18T01:00:00+00:00',
                '2026-11-20T01:00:00','2026-11-20T01:00:00+07:00',
                '2026-11-25T01:00:00+00:00','2026-11-20 01:00:00+00:00'):
            self.new['updated_at']=value
            with self.assertRaises(Exception):self.check()

    def test_live_or_unknown_cost_rows_stop(self):
        settled=dict(id='a'*64,state='SETTLED',kind='work',actual='{}')
        self.assertTrue(a.clean_rows([settled]))
        for changes in (dict(state='PENDING',actual=None),dict(state='SETTLED',actual=None),
                dict(state='OVERRUN_STOP')):
            with self.assertRaises(Exception):a.clean_rows([dict(settled,**changes)])
        own=dict(settled,state='PENDING',actual=None)
        self.assertTrue(a.clean_rows([own],own_token=own['id']))

    def fixture(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        base=Path(tmp.name).resolve();control=base/'control';control.mkdir();(control/'metadata').mkdir()
        storage=base/'storage';(storage/'_primus_metadata').mkdir(parents=True)
        state=base/'state';(state/'f4-shared').mkdir(parents=True);(state/'locks').mkdir()
        (state/'audits').mkdir();(state/'locks/manifest__storage_release.lock').touch()
        (state/'audits/binance_daily_matrix_phase_e.json').write_bytes(self.audit)
        (state/'audits/binance_daily_matrix_phase_e.json').chmod(0o644)
        (storage/'_primus_metadata/release_manifest.json').write_bytes(encoded(self.new))
        pin=m.sha(encoded(self.old))
        cfg=dict(manifest_sha256=pin,commissioning_certificate_sha256='c'*64,
            source_zip_sha256='d'*64,accepted_control_sha256='e'*64,
            activation_binding='f'*64,scope_sha256='a'*64)
        chain=dict(schema='HMD_F4_ONGOING_FRONTIER_V1',initial_manifest_sha256=pin,
            current_manifest_sha256=pin,certificate_sha256='c'*64,previous_cycle=None,
            publication_sha256=None,settlement_sha256=None)
        (control/'frontier.json').write_bytes(encoded(chain))
        (control/'metadata'/(pin+'.manifest')).write_bytes(encoded(self.old))
        path=state/'f4-shared/ledger.sqlite'
        with daily.DailyLedger(path,binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=self.now):pass
        node=path.stat();(control/'certificate.json').write_bytes(encoded(dict(
            ledger_identity=dict(path=str(path),device=node.st_dev,inode=node.st_ino))))
        with sqlite3.connect(state/'budget.sqlite') as db:db.execute('CREATE TABLE reservations(state)')
        from contextlib import ExitStack
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.object(a,'AUDIT_PATH',str(state/'audits/binance_daily_matrix_phase_e.json')))
        stack.enter_context(patch.object(a,'MANIFEST_LOCK',str(state/'locks/manifest__storage_release.lock')))
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.RESCHEDULE_NAME}))
        for key,value in dict(ROOT=control,STATE=state,STORAGE=storage,
                _meter=SimpleNamespace(guard=lambda **k:daily.costs())).items():
            stack.enter_context(patch.object(root,key,value))
        stack.enter_context(patch.object(root.os,'getuid',return_value=0))
        stack.enter_context(patch.object(root.os,'geteuid',return_value=0))
        stack.enter_context(patch.object(root.os,'chown'))
        stack.enter_context(patch.object(root,'protected',side_effect=lambda p,**k:p.stat()))
        stack.enter_context(patch.object(root.time,'time',return_value=self.now/1000))
        def run():return root._daily_audit_transition(cfg,chain,encoded(self.new),
            read_anchor=lambda p,cap:p.read_bytes())
        return control,state,cfg,chain,run

    def test_paid_root_handoff_keeps_immutable_anchor_and_once_per_day(self):
        control,state,cfg,chain,run=self.fixture();after=run()
        self.assertEqual(after['current_manifest_sha256'],m.sha(encoded(self.new)))
        self.assertEqual(after['previous_cycle'],chain['previous_cycle'])
        self.assertEqual(json.loads((control/'frontier.json').read_bytes()),after)
        self.assertEqual((control/'metadata'/(chain['current_manifest_sha256']+'.manifest')).read_bytes(),encoded(self.old))
        with sqlite3.connect(state/'f4-shared/ledger.sqlite') as db:
            rows=db.execute('SELECT state,actual FROM reservations').fetchall()
        self.assertEqual(len(rows),1);self.assertEqual(rows[0][0],'SETTLED')
        self.assertEqual(json.loads(rows[0][1])['cpu_millis'],10000)
        # A second drift in the same UTCday cannot get a second lease, even
        # if another mode/source would otherwise change the frontier hash.
        receipt=control/'metadata'/('audit-day-'+str(self.now//daily.DAY)+'.json')
        self.assertTrue(receipt.exists())
        with self.assertRaises(Exception):run()

    def test_pending_shared_work_refuses_before_evidence_or_new_reservation(self):
        control,state,cfg,chain,run=self.fixture()
        with daily.DailyLedger(state/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=self.now) as ledger:
            ledger.reserve(kind='work',cycle='1'*64,item='2'*64,
                limits=daily.costs(cpu_millis=1000,wall_millis=120000),now_ms=self.now)
        with self.assertRaisesRegex(Exception,'LIVE_PENDING'):run()
        self.assertFalse((control/'metadata-transition.pending').exists())

    def test_finite_live_worker_and_cas_drift_stop_before_work(self):
        control,state,cfg,chain,run=self.fixture()
        with sqlite3.connect(state/'budget.sqlite') as db:db.execute("INSERT INTO reservations VALUES('PENDING')")
        with self.assertRaisesRegex(Exception,'FINITE_WORK'):run()
        with sqlite3.connect(state/'budget.sqlite') as db:db.execute('DELETE FROM reservations')
        (control/'frontier.json').write_bytes(encoded(dict(chain,previous_cycle='b'*64)))
        with self.assertRaisesRegex(Exception,'CAS_RACE'):run()

    def test_existing_manifest_lock_is_read_only_namespace_compatible(self):
        control,state,cfg,chain,run=self.fixture();original_open=os.open;seen=[]
        def readonly_lock(path,flags,*args,**kwargs):
            if str(path)==str(state/'locks/manifest__storage_release.lock'):
                seen.append(flags)
                self.assertEqual(flags&os.O_ACCMODE,os.O_RDONLY)
            return original_open(path,flags,*args,**kwargs)
        with patch.object(root.os,'open',side_effect=readonly_lock):run()
        self.assertEqual(len(seen),1)

    def test_steady_reentry_audit_uses_ordinary_ledger_after_commissioning_hard_end(self):
        from tools.okx_overnight import f4reentry as reentry,f4now_day as day,f4hold_join
        from tools.okx_overnight.f4r_authority import immutable_record
        self.now=(reentry.DEADLINE+86400)*1000
        self.new['updated_at']='2026-12-03T01:12:01+00:00'
        control,state,cfg,chain,run=self.fixture()
        source=cfg['source_zip_sha256']
        actual={mode:dict(mode=mode,status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',
            scheduled_execution_observed=True,report=dict(cycle=str(i)*64,source_zip_sha256=source))
            for i,mode in enumerate(day.ORDER,1)}
        db_path=state/'f4-shared/ledger.sqlite'
        with patch.dict(os.environ,{c.KEY:c.REENTRY_NAME}),\
                patch.object(root,'CONTEXT',dict(name=c.REENTRY_NAME)),\
                patch.object(f4hold_join,'finite_prework',return_value=None),\
                patch.object(day,'authenticated'),patch.object(day,'observed',return_value=actual):
            with self.assertRaisesRegex(Exception,'ONLY_DEC2_AUDIT'):run()
            with sqlite3.connect(db_path) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM reservations').fetchone(),(0,))
                pin=immutable_record(db,day.DONE,dict(
                    status='THREE_REAL_MODES_OBSERVED_STEADY_CAPS_RESTORED',
                    source_zip_sha256=source,observations=actual,epoch=reentry.DEADLINE-60))
            with patch.object(f4hold_join,'finite_prework',return_value={'passive':True}):
                with self.assertRaisesRegex(Exception,'NO_OPEN_FINITE_HOLD'):run()
            after=run()
            with self.assertRaisesRegex(Exception,'ONCE_UTC_DAY'):
                root._daily_audit_transition(cfg,after,encoded(self.new),read_anchor=lambda p,cap:p.read_bytes())
        self.assertEqual(after['current_manifest_sha256'],m.sha(encoded(self.new)))
        self.assertEqual((control/'metadata'/(chain['current_manifest_sha256']+'.manifest')).read_bytes(),encoded(self.old))
        receipt=control/'metadata'/('audit-day-'+str(self.now//daily.DAY)+'.json')
        self.assertEqual(json.loads(receipt.read_bytes())['steady_commissioning_sha256'],pin)
        with sqlite3.connect(db_path) as db:
            rows=db.execute('SELECT state,actual FROM reservations').fetchall()
        self.assertEqual(len(rows),1);self.assertEqual(rows[0][0],'SETTLED')
        self.assertEqual(json.loads(rows[0][1]),dict(reentry.audit_work_limits(),wall_millis=70000))

    def test_exact_hold_join_paid_handoff_keeps_hold_and_original_rows(self):
        control,state,cfg,chain,run=self.fixture()
        from tests.test_okx_f4hold_join import fixture_db
        from tools.okx_overnight import f4reschedule_authority as authority,f_finish_budget as finite
        from tools.okx_overnight import f4commission_network as network
        with sqlite3.connect(state/'budget.sqlite') as db:
            db.execute('DROP TABLE reservations');fixture_db(db)
        with patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}),\
                patch.object(authority,'authority',return_value=({},'b'*64)),\
                patch.object(finite,'_meta',return_value=(authority.BINDING,finite.policy_sha(),0,None,0,None)),\
                patch.object(network,'a',authority):
            after=run()
        self.assertEqual(after['current_manifest_sha256'],m.sha(encoded(self.new)))
        with sqlite3.connect(state/'budget.sqlite') as db:
            row=db.execute('SELECT token,state,actual,gets,response FROM reservations').fetchall()
        self.assertEqual(row,[(authority.OBS_TOKEN,'PENDING',None,0,0)])
        receipt=control/'metadata'/('audit-day-'+str(self.now//daily.DAY)+'.json')
        self.assertFalse(json.loads(receipt.read_bytes())['passive_accounting_hold']['provider_authority'])

    def test_finite_writer_cannot_commit_admission_during_locked_handoff(self):
        control,state,cfg,chain,run=self.fixture();original=root.install_bytes;blocked=[]
        def competing(path,raw):
            if path.name=='metadata-transition.pending':
                with sqlite3.connect(state/'budget.sqlite',timeout=0) as writer:
                    writer.execute("INSERT INTO reservations VALUES('PENDING')")
                    with self.assertRaises(sqlite3.OperationalError):writer.commit()
                    writer.rollback();blocked.append(True)
            return original(path,raw)
        with patch.object(root,'install_bytes',side_effect=competing):run()
        self.assertEqual(blocked,[True])


if __name__=='__main__':unittest.main()
