"""Generated stdlib root-controller fixtures, NOT actual commissioning.

Only temporary metadata/SQLite is written. No root command, native import,
market data, timer, original ledger, installation or publication is run.
"""
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import replace
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4_production18_install as p
from tools.okx_overnight import f_finish_f4_ongoing_worker as worker
from tools.okx_overnight.f_finish_f4_meter import binding


class InstallSourceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.patch=ExitStack();self.addCleanup(self.patch.close)
        for key,value in (('ROOT',self.root/'root'),('STATE',self.root/'state'),
                ('STORAGE',self.root/'storage'),('PACKET',self.root/'packet'),('_meter',None)):
            self.patch.enter_context(patch.object(p,key,value))

    def write(self,path,value):
        path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(encoded(value));return p.sha(encoded(value))

    def test_root_uses_same_explicit_profile_pair_as_admission_before_docker(self):
        from tools.okx_overnight import f4_production18_control as control
        expected=control.native_profile_paths(p.PACKET)
        with patch.object(p,'doc',side_effect=RuntimeError('NO_RUNTIME_IO')) as read,\
                patch.object(p,'_fresh_inspect') as inspect:
            with self.assertRaisesRegex(RuntimeError,'NO_RUNTIME_IO'):
                p._native_profiles(dict(native_profiles=expected))
            read.assert_called_once_with(Path(expected['finite'])/'config.json')
            inspect.assert_not_called()
        old=dict(finite=str(p.PACKET/'native-1-2g'),ongoing=str(p.PACKET/'native-2-1g'))
        with patch.object(p,'doc') as read,patch.object(p,'_fresh_inspect') as inspect:
            with self.assertRaisesRegex(ValueError,'ONLY_ORIGINAL_TWO_NATIVE'):
                p._native_profiles(dict(native_profiles=old))
            read.assert_not_called();inspect.assert_not_called()

    def frontier(self):
        return dict(schema='HMD_F4_ONGOING_FRONTIER_V1',initial_manifest_sha256='1'*64,
            current_manifest_sha256='1'*64,previous_cycle=None,publication_sha256=None,
            settlement_sha256=None,certificate_sha256='2'*64)

    def test_bootstraps_are_valid_exact_pinned_code_and_host_prints_actual_result(self):
        compile(p.root_bootstrap('a'*64),'<root-bootstrap>','exec')
        argv=p.bobby_command('venue',dict(source_zip_sha256='a'*64))
        compile(argv[-1],'<bobby-bootstrap>','exec')
        self.assertEqual(argv[:3],[p.PYTHON,'-I','-B'])
        self.assertIn('F4_ONGOING_HOST_RESULT ',argv[-1])
        self.assertIn("v=run('venue')",argv[-1])
        self.assertIn(str(p.ROOT/'source.zip'),argv[-1])
        with self.assertRaises(ValueError):p.bobby_command('foreign',{})

    def test_frontier_cannot_seed_from_latest_or_partial_prior_publication(self):
        first=self.frontier();self.assertEqual(p.frontier(first),first)
        for key,value in (('current_manifest_sha256','3'*64),('publication_sha256','4'*64),('extra',True)):
            bad=dict(first,**{key:value})
            with self.subTest(key=key),self.assertRaises(ValueError):p.frontier(bad)

    def test_manager_duplicate_or_missing_fields_are_not_actual_proof(self):
        for raw in (b'Id=x\nId=y\n',b'Id=x\n',b'Id=x\nResult\n'):
            with patch.object(p,'command',return_value=raw),self.assertRaises(ValueError):
                p.show('unit','Id','Result')
        with patch.object(p,'command',return_value=b'Id=x\nResult=success\n'):
            self.assertEqual(p.show('unit','Id','Result'),dict(Id='x',Result='success'))

    def test_whole_output_preflight_refuses_before_any_root_write(self):
        p.preflight_output({self.root/'file':(b'a',0o640)},reserve=65536)
        with self.assertRaisesRegex(ValueError,'BEFORE_FIRST_WRITE'):
            p.preflight_output({self.root/'file':(b'x'*(2*p.MIB),0o640)},reserve=1)
        self.assertFalse((self.root/'file').exists())
        with self.assertRaises(ValueError):p.preflight_output({self.root/'file':('text',0o640)},reserve=0)

    def test_reentry_install_fits_growing_source_inside_same_closeout_reservation(self):
        from tools.okx_overnight import f4r_context as c,f4_production18_bounds as bounds
        paths={self.root/'source.zip':(bytes(2115000),0o640),
            self.root/'receipt':(bytes(128*1024),0o640)}
        with patch.dict(os.environ,{c.KEY:''}):
            with self.assertRaisesRegex(ValueError,'BEFORE_FIRST_WRITE'):
                p.preflight_output(paths,reserve=65536)
        phases=('finalization','root_install')
        before={k:sum(bounds.CAPS[name][k] for name in phases) for k in bounds.CAPS[phases[0]]}
        with patch.dict(os.environ,{c.KEY:c.REENTRY_NAME}):
            caps=bounds.HostPhases(guard=lambda:None,charge=lambda *args:None)
            self.assertEqual([caps.phase(name).cap['output_bytes'] for name in phases],
                [2*p.MIB,4*p.MIB])
            self.assertEqual(before,{k:sum(caps.phase(name).cap[k] for name in phases) for k in before})
            p.preflight_output(paths,reserve=65536)
            with self.assertRaisesRegex(ValueError,'BEFORE_FIRST_WRITE'):
                p.preflight_output({self.root/'archive':(bytes(4*p.MIB),0o640)},reserve=1)
            with patch.object(p.Finalization,'cpu',return_value=0),\
                    patch.object(p.Finalization,'io',return_value=0),\
                    patch.object(p.Finalization,'group_cpu',return_value=0):
                with self.assertRaises(ValueError):p.Finalization().guard(output_bytes=2*p.MIB+1)
                meter=p.Finalization(installation=True)
                meter.guard(output_bytes=4*p.MIB)
                with self.assertRaises(ValueError):meter.guard(output_bytes=1)
        self.assertFalse(any(path.exists() for path in paths))

    def test_root_meter_preserves_coordinator_actual_and_uses_max_same_host_read(self):
        with patch.object(p.Finalization,'cpu',return_value=0),patch.object(p.Finalization,'io',return_value=100),\
                patch.object(p.Finalization,'group_cpu',return_value=0):
            meter=p.Finalization(p.daily.costs(cpu_millis=29000,read_bytes=2,wall_millis=3000))
            with patch.object(p.Finalization,'io',return_value=200):
                self.assertEqual(meter.guard(read_bytes=40)['read_bytes'],200)
            with patch.object(p.Finalization,'cpu',return_value=1.001),self.assertRaises(ValueError):meter.guard()
        with patch.object(p.Finalization,'cpu',return_value=0),patch.object(p.Finalization,'io',return_value=0),\
                patch.object(p.Finalization,'group_cpu',return_value=0):
            meter=p.Finalization(p.daily.costs(output_bytes=2*p.MIB-1))
            meter.guard(output_bytes=1)
            with self.assertRaises(ValueError):meter.guard(output_bytes=1)
        with self.assertRaises(ValueError):p.Finalization(p.daily.costs(requests=1))

    def test_root_subreserve_cannot_consume_coordinator_reserved_remainder(self):
        limits=p.daily.costs(cpu_millis=10000,read_bytes=64*p.MIB,output_bytes=p.MIB)
        with patch.object(p.Finalization,'cpu',return_value=0),patch.object(p.Finalization,'io',return_value=0),\
                patch.object(p.Finalization,'group_cpu',return_value=0):
            meter=p.Finalization(own_limits=limits)
            meter.guard(output_bytes=p.MIB)
            with self.assertRaisesRegex(ValueError,'RESOURCE_STOP'):meter.guard(output_bytes=1)
            with self.assertRaisesRegex(ValueError,'EXACT_SUBRESERVE'):
                p.Finalization(own_limits=p.daily.costs(cpu_millis=30001,read_bytes=1,output_bytes=1))

    def test_root_metadata_transport_bounded_not_unbounded_check_output(self):
        # The only command is a tiny generated child; no daemon/root/native IO.
        import sys
        raw=p.command([sys.executable,'-c','print("ok")'],maximum=16)
        self.assertEqual(raw,b'ok\n')
        with self.assertRaisesRegex(ValueError,'OUTPUT_CAP'):
            p.command([sys.executable,'-c','print("x"*100)'],maximum=16)
        with self.assertRaisesRegex(ValueError,'COMMAND_FAILED'):
            p.command([sys.executable,'-c','raise SystemExit(3)'])

    def test_nonroot_verification_cannot_consume_green_completion(self):
        with patch.object(p.os,'getuid',return_value=1000),patch.object(p.os,'geteuid',return_value=1000),\
                self.assertRaisesRegex(ValueError,'INDEPENDENT_COMMISSIONING_ONLY'):
            p.verify_commissioning(dict(status='PASS'))

    def test_foreman_needs_own_real_timer_not_only_an_invocation_string(self):
        service=p.n2_services.name('venue')+'.service';timer=p.n2_services.name('venue')+'.timer'
        actual=dict(Id=service,User='root',MainPID=str(p.os.getpid()),ExecMainPID=str(p.os.getpid()),
            InvocationID='a'*32,TriggeredBy=timer,RefuseManualStart='yes',NRestarts='0',Restart='no')
        linked=dict(Id=timer,LoadState='loaded',ActiveState='active',Unit=service,LastTriggerUSecMonotonic='1')
        with patch.object(p,'show',side_effect=[actual,linked]):p._actual_foreman('venue','a'*32)
        for field,value in (('MainPID','123'),('RefuseManualStart','no'),('TriggeredBy','foreign.timer')):
            with patch.object(p,'show',return_value=dict(actual,**{field:value})),self.assertRaises(ValueError):
                p._actual_foreman('venue','a'*32)

    def ledger(self):
        path=p.STATE/'f4-shared/ledger.sqlite';path.parent.mkdir(parents=True,exist_ok=True)
        db=sqlite3.connect(path)
        db.execute('CREATE TABLE reservations(id TEXT,kind TEXT,cycle TEXT,item TEXT,state TEXT,reserved TEXT,actual TEXT)')
        db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,stop_reason TEXT)')
        db.execute("INSERT INTO meta VALUES(1,'')")
        return path,db

    def test_original_settlement_refuses_missing_unknown_overrun_and_receipt_swap(self):
        _,db=self.ledger();self.addCleanup(db.close)
        reg=dict(daily_work_token='a'*64,cycle_sha256='b'*64,source_zip_sha256='c'*64)
        actual=p.daily.costs(cpu_millis=1);limits=p.daily.costs(cpu_millis=2)
        with self.assertRaises(ValueError):p._original_settlement(db,reg,dict(actual=actual))
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?)',
            (reg['daily_work_token'],'work',reg['cycle_sha256'],reg['source_zip_sha256'],
                'SETTLED',encoded(limits).decode(),encoded(actual).decode()))
        p._original_settlement(db,reg,dict(actual=actual))
        with self.assertRaises(ValueError):p._original_settlement(db,reg,dict(actual=limits))
        db.execute("UPDATE reservations SET state='PENDING'")
        with self.assertRaises(ValueError):p._original_settlement(db,reg,dict(actual=actual))
        db.execute("UPDATE reservations SET state='SETTLED',reserved=?",(encoded(p.daily.costs()).decode(),))
        with self.assertRaises(ValueError):p._original_settlement(db,reg,dict(actual=actual))

    def fixture_ongoing(self,mode='eth-archive'):
        p.ROOT.mkdir();p.STORAGE.mkdir();p.PACKET.mkdir()
        cfg=dict(source_zip_sha256=p.sha(b'source'),commissioning_certificate_sha256='2'*64,
            accepted_control_sha256='3'*64,activation_binding='4'*64,scope_sha256='5'*64,
            growth_baseline_sha256='6'*64)
        cycle='7'*64;cid='8'*64;limits=p.daily.costs(cpu_millis=100000,read_bytes=1024,output_bytes=1024,wall_millis=180000)
        item=p.sha(encoded([p.ongoing.SCHEMA,cfg['commissioning_certificate_sha256'],
            cfg['source_zip_sha256'],cycle,1,limits]))
        token=p.sha(encoded([binding(cfg['activation_binding'],cfg['scope_sha256']),'work',cycle,item,0]))
        work=p.ongoing.Work(cfg['commissioning_certificate_sha256'],cfg['source_zip_sha256'],
            token,cycle,1,p.daily.DAY+1,p.daily.DAY+120001,encoded(limits))
        reg=dict(**cfg,schema=worker.SCHEMA,mode=mode,cycle_sha256=cycle,daily_work_token=token,
            manifest_sha256='1'*64,relative_folder='f4-ongoing/'+cycle,host_namespaces={},work=worker.work_document(work))
        folder=p.STATE/reg['relative_folder'];pin=self.write(folder/'registration.json',reg)
        (folder/'source.zip').write_bytes(b'source')
        self.write(folder/'kernel.json',dict(collected_epoch_ns=1000000000))
        self.write(folder/'launch-intent.json',dict(argv=['fixture'],registration_sha256=pin,
            source_sha256=cfg['source_zip_sha256']))
        actual=p.daily.costs(cpu_millis=1,read_bytes=2,output_bytes=3)
        receipt=dict(schema='HMD_F4_ONGOING_ACTUAL_WORK_SETTLEMENT_V1',cycle=cycle,daily_work_token=token,
            source_zip_sha256=cfg['source_zip_sha256'],commissioning_certificate_sha256=cfg['commissioning_certificate_sha256'],
            actual=actual)
        settlement_pin=self.write(folder/'settlement.json',receipt)
        path,db=self.ledger()
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?)',
            (token,'work',cycle,item,'SETTLED',encoded(limits).decode(),encoded(actual).decode()))
        db.commit();db.close();st=path.stat()
        self.write(p.ROOT/'certificate.json',dict(ledger_identity=dict(path=str(path),device=st.st_dev,inode=st.st_ino)))
        self.write(p.ROOT/'frontier.json',self.frontier())
        manifest=p.STORAGE/'_primus_metadata/release_manifest.json';self.write(manifest,dict(fixture=True))
        before=dict(self.frontier(),initial_manifest_sha256=p.sha(manifest.read_bytes()),
            current_manifest_sha256=p.sha(manifest.read_bytes()))
        reg['manifest_sha256']=before['current_manifest_sha256'];pin=self.write(folder/'registration.json',reg)
        self.write(folder/'launch-intent.json',dict(argv=['fixture'],registration_sha256=pin,
            source_sha256=cfg['source_zip_sha256']))
        self.write(p.ROOT/'frontier.json',before)
        report=dict(status='F4_ONGOING_CYCLE_SETTLED_REQUIRES_ROOT_FRONTIER_PROMOTION',mode=mode,
            cycle=cycle,container_id=cid,source_zip_sha256=cfg['source_zip_sha256'],
            commissioning_certificate_sha256=cfg['commissioning_certificate_sha256'],
            previous_manifest_sha256=before['current_manifest_sha256'],manifest_sha256=before['current_manifest_sha256'],
            registration_path=str(folder/'registration.json'),registration_sha256=pin,daily_work_token=token,
            settlement_path=str(folder/'settlement.json'),settlement_sha256=settlement_pin,
            publication_path=None,publication_sha256=None,actual_archive_idle=True,root_frontier_promoted=False)
        self.write(folder/'completion.json',report)
        self.write(folder/'result.json',dict(status='F4_ONGOING_ARCHIVE_GUARDED_IDLE_NO_APPROVED_DAY_WORK',
            provider_requests=0,archive_work_performed=False,consumer_released=False,accepted_frontier_advanced=False))
        return cfg,before,report,folder

    def promote_mocks(self):
        stack=ExitStack()
        stack.enter_context(patch.object(p,'_fresh_inspect',return_value=dict(Name='/fixture')))
        stack.enter_context(patch.object(worker,'create_argv',return_value=['fixture']))
        stack.enter_context(patch.object(worker,'registration'))
        check=stack.enter_context(patch.object(worker,'check_execution'))
        return stack,check

    def test_ongoing_actual_paths_and_derived_work_item_archive_stays_honest_idle(self):
        cfg,before,report,folder=self.fixture_ongoing()
        with self.promote_mocks()[0]:p.promote(cfg,before,report)
        self.assertEqual(p.doc(p.ROOT/'frontier.json'),before)
        self.assertFalse((p.ROOT/'frontier.json.pending').exists())
        # The real coordinator emits settlement.json/commissioning_certificate
        # and actual_archive_idle, not the old finite names or green aliases.
        self.assertFalse((folder/'inclusive-host-settlement.json').exists())

    def test_report_alias_path_mutation_or_source_change_cannot_promote(self):
        cfg,before,report,folder=self.fixture_ongoing()
        for key,value in (('settlement_path',str(folder/'inclusive-host-settlement.json')),
                ('commissioning_certificate_sha256','a'*64),('registration_sha256','b'*64)):
            changed=dict(report,**{key:value});self.write(folder/'completion.json',changed)
            with self.promote_mocks()[0],self.subTest(key=key),self.assertRaises(ValueError):
                p.promote(cfg,before,changed)
        self.write(folder/'completion.json',report);(folder/'source.zip').write_bytes(b'changed')
        with self.promote_mocks()[0],self.assertRaises(ValueError):p.promote(cfg,before,report)
        self.assertEqual(p.doc(p.ROOT/'frontier.json'),before)

    def test_archive_cannot_claim_publication_or_market_work(self):
        cfg,before,report,folder=self.fixture_ongoing()
        result=p.doc(folder/'result.json');result['archive_work_performed']=True
        self.write(folder/'result.json',result)
        with self.promote_mocks()[0],self.assertRaisesRegex(ValueError,'NOT_MARKET_UPDATE'):
            p.promote(cfg,before,report)

    def bounded_fixture(self,*,idle=False):
        from tools.okx_overnight import f4rm_rotation as rotation
        cfg,before,report,folder=self.fixture_ongoing(mode='venue')
        state=rotation.empty();now=1000000
        proposal=rotation.select([rotation.task('minute','ETH')],mode='venue',accepted=state,now_ms=now)
        plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[] if idle else [{'fixture':True}],
            core_windows=[],native_windows=[],catalogue=[],spreads=[])
        planpin=self.write(folder/'request-plan.json',plan)
        reg=p.doc(folder/'registration.json');reg.update(plan_clock_ms=now,request_plan_sha256=planpin,
            mode_rotation=dict(state=state,proposal_sha256=p.sha(encoded(proposal))))
        regpin=self.write(folder/'registration.json',reg)
        self.write(folder/'host-plan-proof.json',dict(rotation=proposal))
        self.write(folder/'launch-intent.json',dict(argv=['fixture'],registration_sha256=regpin,
            source_sha256=cfg['source_zip_sha256']))
        report.update(registration_sha256=regpin,actual_archive_idle=False,actual_bounded_idle=idle)
        if idle:
            self.write(folder/'result.json',dict(status='F4_ONGOING_BOUNDED_IDLE_NO_DUE_WORK',provider_requests=0,
                consumer_released=False,accepted_frontier_advanced=False,
                rotation_proposal_sha256=reg['mode_rotation']['proposal_sha256']))
        else:
            final=self.write(p.STORAGE/'_primus_metadata/release_manifest.json',dict(fixture='own-cas'))
            pubpath=folder.parent/('host-'+report['cycle'])/'cycle-publication.json'
            pub=dict(container_id=report['container_id'],cycle=report['cycle'],
                previous_manifest_sha256=before['current_manifest_sha256'],manifest_sha256=final,
                actual_three_environments_pre_and_post_passed=True,original_native_source_cycle_authenticated=True,
                commissioning_certificate_sha256=cfg['commissioning_certificate_sha256'],
                ongoing_day_work_token=reg['daily_work_token'])
            pubpin=self.write(pubpath,pub)
            report.update(manifest_sha256=final,publication_path=str(pubpath),publication_sha256=pubpin)
        self.write(folder/'completion.json',report)
        return cfg,before,report,folder,proposal

    def test_bounded_cursor_advances_only_after_original_own_cas_and_settlement(self):
        from tools.okx_overnight import f4rm_rotation as rotation
        cfg,before,report,folder,proposal=self.bounded_fixture()
        def fixture_install(path,raw,mode=0o640):path.write_bytes(raw)
        with self.promote_mocks()[0],patch.object(p,'install_bytes',side_effect=fixture_install):
            p.promote(cfg,before,report)
        after=p.doc(p.ROOT/'frontier.json')
        self.assertEqual(after['mode_rotation'],rotation.advance(rotation.empty(),proposal))
        self.assertEqual(after['current_manifest_sha256'],report['manifest_sha256'])

    def test_bounded_idle_cannot_advance_cursor_or_claim_a_publication(self):
        cfg,before,report,folder,_=self.bounded_fixture(idle=True)
        with self.promote_mocks()[0]:p.promote(cfg,before,report)
        self.assertEqual(p.doc(p.ROOT/'frontier.json'),before)

    def test_bounded_bad_user_gate_retains_old_cursor_and_frontier(self):
        cfg,before,report,folder,_=self.bounded_fixture()
        path=Path(report['publication_path']);pub=p.doc(path)
        pub['actual_three_environments_pre_and_post_passed']=False
        report['publication_sha256']=self.write(path,pub);self.write(folder/'completion.json',report)
        with self.promote_mocks()[0],self.assertRaisesRegex(ValueError,'ACTUAL_OWN_CAS'):
            p.promote(cfg,before,report)
        self.assertEqual(p.doc(p.ROOT/'frontier.json'),before)

    def test_bounded_changed_proposal_is_not_a_cursor_advance_authority(self):
        cfg,before,report,folder,_=self.bounded_fixture()
        proof=p.doc(folder/'host-plan-proof.json');proof['rotation']['selected']=[]
        self.write(folder/'host-plan-proof.json',proof)
        with self.promote_mocks()[0],self.assertRaisesRegex(ValueError,'PROPOSAL_BOUND'):
            p.promote(cfg,before,report)
        self.assertEqual(p.doc(p.ROOT/'frontier.json'),before)


if __name__=='__main__':unittest.main()
