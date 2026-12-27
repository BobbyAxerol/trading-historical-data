"""Generated contract/ledger negatives; never real market/native evidence."""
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
from tools.okx_overnight import f4producer_contract as p,f4cached_witness as q
from tools.okx_overnight import f4prep_closeout as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f4prep_closeout_action as action
from tools.okx_overnight.f4r_authority import immutable_record
from tests import test_okx_f4prep_closeout as old_tests


class ProducerContractTests(unittest.TestCase):
    def fixture(self):
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.PRODUCER_NAME}))
        db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(db.close)
        f.create(db,binding=a.BINDING,now_ms=f.ACTIVATED*1000)
        parent=immutable_record(db,a.TABLE,old_tests.CloseoutTests().body())
        stack.enter_context(patch.object(a,'predecessor',return_value=('a'*64,'b'*64)))
        body=dict(q.expected(),closeout_sha256=parent,source_commit='a'*40,source_sha256='b'*64,
            original_plan_sha256='c'*64,amended_plan_sha256='d'*64,retained_sha256='e'*64)
        self.parent=immutable_record(db,q.TABLE,body)
        for token,state,budget,actual,fault in ((a.original.TOKEN,'FAILED',a.original.PREP,a.OLD_ACTUAL,'PREP_FIT_UNPROVEN_RETAINED'),
                (a.TOKEN,'PENDING',a.PREP,None,None)):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (token,'F4','PREP','d'*64,f.encoded(budget).decode(),
                f.encoded(actual).decode() if actual is not None else None,state,fault,0,None,0,0))
        a._DEADLINE_WITNESSES.clear();self.addCleanup(a._DEADLINE_WITNESSES.clear)
        return db

    def install(self,db,now=1795434000000):
        with patch.object(p,'PROPOSAL',hashlib.sha256(b'card').hexdigest()):
            return p.install(db,proposal_raw=b'card',source_commit='a'*40,source_sha256='b'*64,
                retained_sha256='c'*64,now_ms=now)

    def test_context_is_explicit_same_root_same_original_token_new_pair(self):
        with patch.dict(os.environ,{c.KEY:c.PRODUCER_NAME}):
            value=c.context();self.assertIs(c.authority_module(c.PRODUCER_NAME),p)
            self.assertEqual(value['root'],c.CONTROL/a.ROOT_NAME)
            self.assertEqual(value['native_pair'],('native-102-2g','native-103-1g'))
            self.assertEqual(value['token'],a.TOKEN)
            self.assertEqual((value['first'],value['prep_end'],value['deadline']),(a.FIRST,a.PREP_END,a.DEADLINE))

    def test_complete_plan_keeps_every_old_upper_and_exact_new_total(self):
        old=q.plan();new=p.plan()
        for k,v in old['actions'].items():self.assertEqual(new['actions'][k],v)
        self.assertEqual(new['full_upper_total'],dict(cpu_millis=7550000,read_bytes=133613748224,output_bytes=3519021056))
        self.assertEqual(p.PRICING_PREP,dict(a.PREP,cpu_millis=8000000,read_bytes=160*f.GIB))
        for cap in ('INCLUSIVE','FINITE_CAPS','WHOLE_CAPS'):
            self.assertEqual({k:getattr(p,cap)[k]-getattr(a,cap)[k] for k in p.EXTRA},p.EXTRA)

    def test_install_is_immutable_and_never_edits_financial_rows(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations').fetchall();receipt=self.install(db)
        with patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']):
            self.assertEqual(p.authenticate(db,parent_sha256=self.parent)[1],receipt['sha256'])
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
            with self.assertRaisesRegex(Exception,'ONE_AMENDMENT'):self.install(db)
        for sql in ('DELETE FROM '+p.TABLE,'UPDATE '+p.TABLE+" SET body='{}'"):
            with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)

    def test_wrong_parent_caps_network_or_clock_never_authenticate(self):
        body=dict(p.expected(),cached_sha256='a'*64,source_commit='b'*40,source_sha256='c'*64,
            retained_sha256='d'*64,plan_sha256='e'*64)
        p.validate(body)
        for key,value in (('new_get_quota',1),('deadline_epoch',a.DEADLINE+1),
                ('supplemental_caps',dict(p.EXTRA,output_bytes=1)),('source_commit','x'*40)):
            bad=deepcopy(body);bad[key]=value
            with self.assertRaises(Exception):p.validate(bad)
        db=self.fixture()
        with self.assertRaisesRegex(Exception,'REMAINING_CLOCK'):self.install(db,now=(a.PREP_END-10440)*1000)

    def test_original_reserve_api_allows_only_exact_offline_supplement(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']),\
                patch.object(f,'effective_caps',return_value=p.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=p.STAGE_CAP)):
            args=dict(binding=a.BINDING,stage='F4',kind='PREP',source_sha='b'*64,now_ms=1795434000001)
            with self.assertRaises(Exception):f.reserve(db,token='f'*64,budget=p.EXTRA,**args)
            with self.assertRaises(Exception):f.reserve(db,token=p.EXTRA_TOKEN,budget=dict(p.EXTRA,requests=1),**args)
            f.reserve(db,token=p.EXTRA_TOKEN,budget=p.EXTRA,**args)
            p.pending(db,now_ms=1795434000002)
            self.assertEqual(db.execute('SELECT gets,response FROM reservations WHERE token=?',(p.EXTRA_TOKEN,)).fetchone(),(0,0))
            with self.assertRaises(Exception):f.reserve(db,token=p.EXTRA_TOKEN,budget=p.EXTRA,**args)
            db.execute("UPDATE reservations SET gets=1 WHERE token=?",(p.EXTRA_TOKEN,))
            with self.assertRaisesRegex(Exception,'EXTRA_NETWORK'):p.pending(db,now_ms=1795434000003)

    def test_old_context_and_ttl_never_adopt_new_authority(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']):
            self.assertEqual(p.authenticated_deadline(db),a.DEADLINE)
            with patch.dict(os.environ,{c.KEY:c.CACHED_NAME}):
                with self.assertRaisesRegex(Exception,'OLD_CONTEXT_RETIRED'):a.witness(db)

    def test_renewal_modes_are_explicit_not_empty_argv(self):
        self.assertEqual(action.COMMANDS['renewal'],('f4fit_renewal','run'))
        self.assertEqual(action.COMMANDS['renewal_config'],('f4fit_renewal','print-config'))
        for name,mode in (('freeze102','freeze'),('native102','run'),('freeze103','freeze'),('native103','run')):
            self.assertEqual(action.COMMANDS[name][1],mode)
        self.assertEqual(action.COMMANDS['whole_fit_prepare'],('f4_production18_control','prepare'))

    def test_real_renewal_control_and_installer_parsers_without_side_effects(self):
        code='''import contextlib,io
from unittest.mock import patch
from tools.okx_overnight import f4fit_renewal as renewal,f4_production18_control as control,f4_production18_install as install
with patch.object(renewal,'run') as run,patch.object(renewal,'candidate_config',return_value={'fixture':True}) as config:
 renewal.main(['run']);run.assert_called_once();config.assert_not_called()
 with contextlib.redirect_stdout(io.StringIO()):renewal.main(['print-config'])
 config.assert_called_once()
 for bad in ([],['run','run'],['print-config','run']):
  try:renewal.main(bad)
  except ValueError:pass
  else:raise AssertionError('invalid renewal accepted')
for mode,target in [('prepare','prepare'),('queue-scheduled','queue_scheduled'),('heartbeat','heartbeat'),('alert','alert'),('complete','complete')]:
 with patch.object(control,target) as function:
  control.main([mode]);function.assert_called_once_with()
with patch.object(install,'install') as function:
 install.main(['--install']);function.assert_called_once_with()
for mode in install.n2_services.MODES:
 with patch.object(install,'foreman') as function:
  install.main(['--mode',mode,'--accepted',str(install.ROOT/'accepted.json')]);function.assert_called_once_with(mode)
with patch.object(install,'install') as function,patch.object(install,'foreman') as foreman:
 try:install.main(['--install','--mode','venue'])
 except Exception:pass
 else:raise AssertionError('conflicting install accepted')
 function.assert_not_called();foreman.assert_not_called()
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.PRODUCER_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)

    def test_failed_create_is_history_not_permission_for_retry_or_new_failure(self):
        from tools.okx_overnight import f4prep_closeout_control as ctl
        with tempfile.TemporaryDirectory() as directory,patch.dict(os.environ,{c.KEY:c.PRODUCER_NAME}):
            root=Path(directory)
            (root/'action-plan.json').write_text(json.dumps(dict(actions=ctl.ACTIONS,full_upper_total=ctl.plan_totals(),
                original_first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,no_missing_counter_refund=True)))
            for name in ('finite','create'):
                (root/('action-'+name+'-intent.json')).write_text(json.dumps(dict(name=name)))
                (root/('action-'+name+'-result.json')).write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
            with patch.object(p,'amended_plan'),patch.object(p,'failed_proof'):
                action.post(root,'freeze102',now_ms=1795434000000)
                with self.assertRaisesRegex(Exception,'UNRESOLVED'):action.post(root,'native102',now_ms=1795434000001)
                (root/'action-freeze102-result.json').write_text(json.dumps(dict(status='STOP_RETAINED_NO_RETRY')))
                with self.assertRaisesRegex(Exception,'FAILED_ACTION'):action.post(root,'native102',now_ms=1795434000002)
                with self.assertRaisesRegex(Exception,'FRESH_OR_UNUSED'):action.post(root,'create',now_ms=1795434000003)

    def test_authentication_still_checks_live_stop_each_call(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']):
            f._meta(db,a.BINDING,1795434000000)
            db.execute("UPDATE meta SET stop_reason='retained'")
            with self.assertRaisesRegex(Exception,'STOPPED'):f._meta(db,a.BINDING,1795434000001)

    def test_supplement_cannot_spend_network_and_both_holds_settle_full(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']),\
                patch.object(f,'effective_caps',return_value=p.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=p.STAGE_CAP)):
            f.reserve(db,binding=a.BINDING,token=p.EXTRA_TOKEN,stage='F4',kind='PREP',
                budget=p.EXTRA,source_sha='b'*64,now_ms=1795434000001)
            with self.assertRaisesRegex(Exception,'REQUEST_CAP'):
                f.note_get(db,binding=a.BINDING,token=p.EXTRA_TOKEN,now_ms=1795434000002)
            with self.assertRaisesRegex(Exception,'ORIGINAL_RENEWAL'):p.prep_holds(db)
            # Generated traffic only; no real provider request in a fixture.
            db.execute('UPDATE reservations SET gets=20,response=1234 WHERE token=?',(a.TOKEN,))
            holds=p.prep_holds(db);self.assertEqual({k:sum(v[k] for _,v in holds) for k in p.EXTRA},
                dict(p.PRICING_PREP,response_bytes=1234))
            for token,budget in holds:
                f.settle(db,binding=a.BINDING,token=token,actual=budget,outcome='PASS',now_ms=1795434000003)
            self.assertEqual(db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],0)
            self.assertEqual(json.loads(db.execute('SELECT actual FROM reservations WHERE token=?',(p.EXTRA_TOKEN,)).fetchone()[0]),p.EXTRA)

    def test_calendar_preserves_split_finite_and_original_mode_order(self):
        from tools.okx_overnight import f4complete_preflight as pre,n04_budget as daily
        costs=dict(f.costs(),wall_millis=1,temp_peak_bytes=0)
        prices=dict(finite_price=costs,finalization=costs,prep_debit=p.PRICING_PREP,
            modes={k:dict(transaction=costs) for k in pre.calendar.MODES})
        with patch.object(pre.fit,'screen',return_value={'fixture':True}),patch.object(pre.fit,'require_fit'),\
                patch.object(pre.calendar,'pack',return_value={'status':'FORECAST_PACKABLE_NOT_ADMISSION'}) as pack:
            pre.calendar_fit(prices,now_ms=1795434000000,charged=daily.costs(),prep_wall_millis=1,policy=p)
            self.assertIs(pack.call_args.kwargs['split_finite'],True)
            self.assertEqual(pack.call_args.kwargs['mode_order'],pre.calendar.MODES)
            self.assertEqual(pack.call_args.kwargs['dated_caps'],a.DATED_CAPS)

    def test_new_paths_production_shapes_and_actual_entrypoint_parsers(self):
        code='''from tools.okx_overnight import f4r_context as c
from tools.okx_overnight import f4_m5_precreate as pre,f4_production18_runtime as r,f4full_measure as m
from tools.okx_overnight import f4_production18_native as n,f4fit_renewal as renewal
from tools.okx_overnight import f4_production18_control as control,f4now_waiter as waiter
name=pre.candidate_name();assert name=='primus-hmd-okx-f4-stage9-producer-contract-precreate'
pre.available_name(name,[])
try:pre.available_name(name,[name])
except AssertionError:pass
else:raise AssertionError('collision accepted')
old='primus-hmd-okx-f4-commission-stage9-canary-stage9-clock-corrected-precreate'
try:pre.available_name(old,[])
except AssertionError:pass
else:raise AssertionError('overlong accepted')
assert pre.FOLDER.name=='precreate-producer-contract'
assert n.folder_for(102,2).name=='native-102-2g' and n.folder_for(103,1).name=='native-103-1g'
assert m.folder().name=='full-density-producer-contract'
assert len(set(m.container_name(v) for v in m.PROFILES))==2
cfg=dict(source_path=str(r.STAGE/'source.zip'),source_zip_sha256='a'*64)
for mode in ('canary','scheduled'):
 r.precreate_shape(cfg,mode)
 argv=r.profile.create_argv(mode=mode,name=r.container_name(mode),source=cfg['source_path'],command=['-c','pass'])
 assert argv[3]=='create' and '--pull' in argv and '--restart' in argv
assert renewal.CONFIG=='configs/okx_f4_stage9_reschedule_renewal_20261123.json'
assert control.NATIVE.name=='native-102-2g' and control.LOWER.name=='native-103-1g'
assert waiter.a.DEADLINE==c.context()['deadline']
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.PRODUCER_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)


if __name__=='__main__':unittest.main()
