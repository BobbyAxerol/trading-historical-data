"""Generated M5 authority/producer/path fixtures, not runtime acceptance."""
import hashlib
import json
import os
import sqlite3
import unittest
import copy
from pathlib import Path
from unittest.mock import patch
from tools.okx_overnight import f4complete_m5_authority as a,f_finish_budget as f,f4r_context as c

class PrecreateSuccessor(unittest.TestCase):
    def setUp(self):
        from tests.test_okx_f4complete_m4 import BridgeRecovery
        self.fixture=BridgeRecovery();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.close();self.fixture.install();self.db=self.fixture.db;self.now=self.fixture.now+10
        f.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now)
        self.raw=b'generated exact M5 approval'
        _,pin=a.parent.authority(self.db)
        for key,value in (('PARENT_SHA',pin),('PROPOSAL',hashlib.sha256(self.raw).hexdigest())):
            task=patch.object(a,key,value);task.start();self.addCleanup(task.stop)

    def close(self):
        f.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,now_ms=self.now+1)

    def install(self):
        return a.install(self.db,proposal_raw=self.raw,source_sha256='a'*64,preget_proof_sha256='b'*64,now_ms=self.now+2)

    def test_pending_old_never_grants_successor(self):
        with self.assertRaises(f.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_append_only_caps_keep_all_costs_and_original_policy(self):
        self.close();before=f.status(self.db,binding=a.BINDING,now_ms=self.now+2)
        self.install();after=f.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_fourth_worker_exception_is_only_exact_token_and_fault(self):
        self.close();self.install()
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='c'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+3)
        f.reserve(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',
            source_sha='d'*64,budget=f.costs(cpu_millis=1),now_ms=self.now+3)
        f.settle(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=f.costs(cpu_millis=1),
            outcome='BLOCKED',fault='OTHER',now_ms=self.now+4)
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='e'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+5)

    def test_old_network_or_fault_change_blocks_authority(self):
        self.close();self.db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.OLD_FINITE,))
        with self.assertRaises(f.Refused):self.install()

    def test_fixed_end_no_new_clock_or_full_cost_refund(self):
        self.assertEqual(a.PREP_END,1795118400);self.assertEqual(a.DEADLINE,a.parent.DEADLINE)
        self.assertEqual(a.WHOLE_READ_CAP,5891621388288+168*f.GIB)
        self.assertTrue(all(a.RETAINED[k]+a.NEW[k]<=a.CAPS[k] for k in a.NEW))

class Stage4Paths(unittest.TestCase):
    def test_both_explicit_contexts_have_exact_pairs_and_names(self):
        from tools.okx_overnight import f4_production18_runtime as r
        for name,pair in ((c.COMPLETE_M5_NAME,('native-32-2g','native-33-1g')),
                (c.COMPLETE_M5_CORRECTED_NAME,('native-34-2g','native-35-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):value=c.context()
            self.assertEqual(value['native_pair'],pair);self.assertEqual(value['stage'].name,'f4-stage-4')
            with patch.object(r,'CONTEXT',dict(name=name)),patch.object(r,'STAGE',value['stage']):
                cfg=dict(source_path=str(value['stage']/'source.zip'),source_zip_sha256='a'*64)
                for mode in ('canary','scheduled'):
                    argv=r.precreate_shape(cfg,mode)
                    self.assertIn('primus-hmd-okx-f4-m5-stage4-'+mode,argv)
                    self.assertIn('f4-stage-4/'+mode,argv[-1])

    def test_stage4_worker_shape_and_schedule_are_explicit(self):
        import re
        from tools.okx_overnight import f_finish_f4_worker as worker,f_finish_f4_schedule as schedule
        # Check the actual implementation's allowed relative shape, not a
        # fake worker receipt; full native tests independently execute codecs.
        import inspect
        self.assertIn('f4-stage-[1-4]',inspect.getsource(worker))
        self.assertIn('f4-stage-[1-4]',inspect.getsource(schedule))
        self.assertIsNone(re.fullmatch('f4-stage-[1-4]/scheduled','f4-stage-5/scheduled'))

    def test_actual_worker_registration_accepts_exact_stage4_not_stage5(self):
        from tests.test_okx_finish_f4_worker import registration,NOW
        from tools.okx_overnight import f_finish_f4_worker as w
        reg=registration();reg['relative_folder']='f4-stage-4/fixtures'
        self.assertEqual(w.registration(reg,relative=reg['relative_folder'],now=NOW),reg['work_limits'])
        reg['relative_folder']='f4-stage-5/fixtures'
        with self.assertRaises(ValueError):w.registration(reg,relative=reg['relative_folder'],now=NOW)

    def test_actual_metadata_protocol_accepts_only_explicit_m5(self):
        from tools.okx_overnight import f4_production18_protocol as p
        for name in c.M5_CONTEXTS:
            code=p.system_metadata_bootstrap(Path('/tmp/source.zip'),'a'*64,context_name=name)
            compile(code,'<m5-metadata>','exec');self.assertIn(repr(name),code)
        with self.assertRaises(ValueError):p.system_metadata_bootstrap(Path('/tmp/source.zip'),'a'*64,context_name='M5')

class ConcretePrecreate(unittest.TestCase):
    def fixture(self):
        from tools.okx_overnight import f4_m5_precreate as p
        from tools.okx_overnight.f4_production18_protocol import IMAGE
        source=Path(p.r.profile.CONTROL)/'f4-m5-precreate/source.zip';argv=['docker','create','--name','primus-hmd-okx-f4-m5-stage4-canary-precreate',IMAGE,'-c','fixed']
        value=dict(Id='1'*64,Image=IMAGE,RestartCount=0,Name='/'+argv[3],
            Config=dict(Cmd=['-c','fixed'],Entrypoint=['python'],User='1000:1000'),
            State=dict(Status='created',Running=False,Pid=0,OOMKilled=False,Error='',StartedAt='0001-01-01T00:00:00Z'),
            HostConfig=dict(NanoCpus=10**9,Memory=2*1024**3,MemorySwap=2*1024**3,
                PidsLimit=128,ReadonlyRootfs=True,NetworkMode='bridge',RestartPolicy=dict(Name='no'),
                CapDrop=['ALL'],SecurityOpt=['no-new-privileges'],CgroupParent='primus-build.slice'),
            Mounts=[dict(Destination=dest,Source=src,RW=rw)
                for dest,(src,rw) in p.r.profile.mount_map(str(source)).items()])
        return p,source,argv,value

    def test_real_inspect_contract_requires_never_started_and_exact_limits(self):
        p,source,argv,value=self.fixture()
        with patch.object(p.r,'read',return_value=b'source'):
            pin=p.r.sha(b'source')
            self.assertFalse(p.checked(value,argv=argv,source=source,pin=pin)['started'])
            for field,new in (('Status','exited'),('Running',True),('Pid',42),('OOMKilled',True),('StartedAt','nonzero')):
                bad=copy.deepcopy(value);bad['State'][field]=new
                with self.assertRaises(AssertionError):p.checked(bad,argv=argv,source=source,pin=pin)
            for field,new in (('MemorySwap',-1),('NetworkMode','host'),('ReadonlyRootfs',False),('PidsLimit',256)):
                bad=copy.deepcopy(value);bad['HostConfig'][field]=new
                with self.assertRaises(AssertionError):p.checked(bad,argv=argv,source=source,pin=pin)

class SleepingCoordinator(unittest.TestCase):
    def test_fixed_clock_and_order_no_early_market_or_synthetic_completion(self):
        from tools.okx_overnight import f4_m5_waiter as w
        args=dict(canary=False,scheduled=False,installed=False,observed={})
        self.assertEqual(w.next_step(now=w.NOT_BEFORE-1,**args),'SLEEP')
        self.assertEqual(w.next_step(now=w.NOT_BEFORE,**args),'CANARY')
        args['canary']=True
        self.assertEqual(w.next_step(now=w.NOT_BEFORE,**args),'SCHEDULED')
        args['scheduled']=True
        self.assertEqual(w.next_step(now=w.NOT_BEFORE,**args),'FINALIZE')
        args['installed']=True
        self.assertEqual(w.next_step(now=w.NOT_BEFORE,**args),'OBSERVE')
        args['observed']={'eth-rest':{},'venue':{},'eth-archive':{}}
        self.assertEqual(w.next_step(now=w.NOT_BEFORE,**args),'COMPLETE')
        with self.assertRaises(AssertionError):w.next_step(now=a.DEADLINE,**args)

    def test_market_actions_use_normal_slot_root_actions_remain_bounded(self):
        from tools.okx_overnight import f4_m5_waiter as w
        normal=w.argv('canary','code',wall=7200)
        self.assertIn('/usr/local/bin/primus-build',normal);self.assertIn('--wait',normal)
        self.assertIn('--property=MemorySwapMax=0',normal)
        root=w.argv('install','code',root=True)
        self.assertIn('--property=User=root',root);self.assertNotIn('/usr/local/bin/primus-build',root)
        self.assertIn('--property=Restart=no',root)
        with self.assertRaises(AssertionError):w.argv('arbitrary','code')

    def test_real_unit_failure_never_becomes_success(self):
        from tools.okx_overnight import f4_m5_waiter as w
        value=dict(Result='success',ExecMainStatus='0',NRestarts='0',MainPID='0',ActiveState='inactive')
        w.clean(value)
        for key,new in (('Result','oom-kill'),('ExecMainStatus','1'),('NRestarts','1'),('MainPID','42'),('ActiveState','active')):
            with self.assertRaises(AssertionError):w.clean(dict(value,**{key:new}))

if __name__=='__main__':unittest.main()
