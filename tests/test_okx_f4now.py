"""Generated FINISH-NOW accounting/admission fixtures, not market proof."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4now_authority as a,f4now_day as day
from tools.okx_overnight import f_finish_budget as f,n04_budget as daily,f4r_context as c

class NowAuthority(unittest.TestCase):
    def setUp(self):
        from tests.test_okx_f4complete_m5 import PrecreateSuccessor
        self.old=PrecreateSuccessor();self.old.setUp();self.addCleanup(self.old.doCleanups)
        self.old.close();self.old.install();self.db=self.old.db;self.now=self.old.now+10
        f.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now)
        self.card=b'generated exact FINISH-NOW approved card'
        _,pin=a.parent.authority(self.db)
        for key,value in (('PARENT_SHA',pin),('PROPOSAL',hashlib.sha256(self.card).hexdigest())):
            task=patch.object(a,key,value);task.start();self.addCleanup(task.stop)

    def close(self):
        f.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,now_ms=self.now+1)

    def install(self):
        return a.install(self.db,proposal_raw=self.card,source_sha256='a'*64,
            preget_proof_sha256='b'*64,now_ms=self.now+2)

    def test_pending_predecessor_refused(self):
        with self.assertRaises(f.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_full_debt_original_policy_and_rows_retained(self):
        self.close();before=f.status(self.db,binding=a.BINDING,now_ms=self.now+2)
        self.install();after=f.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        self.assertEqual(after['charged']['requests'],0)
        self.assertGreater(after['charged']['read_bytes'],a.OLD_BUDGET['read_bytes'])

    def test_exact_fifth_worker_not_blanket_permission(self):
        self.close();self.install()
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='c'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+3)
        f.reserve(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',
            source_sha='d'*64,budget=f.costs(cpu_millis=1),now_ms=self.now+3)

    def test_mutation_delete_and_changed_network_refused(self):
        self.close();self.install()
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        self.db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.OLD_FINITE,))
        with self.assertRaises(f.Refused):a.authority(self.db)

    def test_full_card_arithmetic_and_fixed_end(self):
        self.assertEqual(a.CAPS['read_bytes'],a.parent.CAPS['read_bytes']+a.NEW['read_bytes'])
        self.assertEqual(a.WHOLE_READ_CAP,a.parent.WHOLE_READ_CAP+176*f.GIB)
        self.assertEqual(a.DEADLINE,a.parent.DEADLINE)
        self.assertTrue(all(a.RETAINED[k]+a.NEW[k]<=a.CAPS[k] for k in a.NEW))

class ScopedDay(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.now=a.FIRST*1000+1000
        self.shared=daily.DailyLedger(Path(self.temp.name)/'budget.sqlite',binding='a'*64,now_ms=self.now)
        self.addCleanup(self.shared.db.close)
        self.body=dict(a.expected(),source_sha256='b'*64,preget_proof_sha256='c'*64)
        self.receipt=dict(authority=self.body,sha256=hashlib.sha256(f.encoded(self.body)).hexdigest())
        self.env=patch.dict(os.environ,{c.KEY:c.NOW_NAME});self.env.start();self.addCleanup(self.env.stop)

    def install(self):day.install(self.shared.db,self.receipt)

    def test_no_table_or_legacy_context_never_increases_caps(self):
        self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)
        self.install()
        with patch.dict(os.environ,{c.KEY:c.COMPLETE_M5_NAME}):
            self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)

    def test_immutable_append_changes_only_scoped_ceiling_not_meta_or_costs(self):
        before=self.shared.db.execute('SELECT * FROM meta').fetchone()
        self.install()
        self.assertEqual(tuple(before),tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()))
        state=self.shared.report(now_ms=self.now)
        self.assertEqual(state['caps'],a.DAY_CAPS);self.assertEqual(state['charged'],daily.costs())
        self.assertEqual(daily.CAPS['read_bytes'],64*f.GIB)
        with self.assertRaises(sqlite3.IntegrityError):self.shared.db.execute('DELETE FROM '+day.TABLE)

    def test_expiry_and_completion_restore_base_without_refund(self):
        self.install()
        self.assertEqual(daily.effective_caps(self.shared.db,a.DEADLINE*1000),daily.CAPS)
        self.shared.db.execute('CREATE TABLE '+day.DONE+'(body TEXT)')
        self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)

    def test_same_shared_reservation_can_use_approved_higher_read(self):
        self.install();cost=daily.costs(cpu_millis=1000,read_bytes=80*f.GIB,wall_millis=120000)
        value=self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,limits=cost,now_ms=self.now+1)
        self.assertEqual(value['limits'],cost)
        self.assertEqual(self.shared.report(now_ms=self.now+2)['charged']['read_bytes'],80*f.GIB)

    def test_quota_deferral_writes_no_work_or_clock(self):
        self.install();before=tuple(self.shared.db.execute('SELECT * FROM meta').fetchone())
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(read_bytes=257*f.GIB,wall_millis=120000),now_ms=self.now+1)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)
        self.assertEqual(tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()),before)

    def test_full_lease_must_fit_same_day(self):
        self.install();stamp=(self.now//daily.DAY+1)*daily.DAY-120000
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(wall_millis=240000),now_ms=stamp)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_initial_mode_priority_and_no_unproven_observation(self):
        self.install();self.assertEqual(day.wanted(self.shared.db),'venue')
        self.shared.db.execute('INSERT INTO '+day.OBS+" VALUES('venue','{}','bad')")
        with self.assertRaises(f.Refused):day.wanted(self.shared.db)

    def test_tampered_authority_is_not_a_grant(self):
        bad=copy.deepcopy(self.receipt);bad['authority']['day_caps']['requests']+=1
        with self.assertRaises(f.Refused):day.install(self.shared.db,bad)

    def prices(self):
        return {mode:daily.costs(cpu_millis=1000,wall_millis=120000,
            read_bytes=2*f.GIB,output_bytes=2*1024**2,requests=10,response_bytes=1024)
            for mode in day.ORDER}

    def test_priority_then_expiry_never_changes_original_charges(self):
        self.install();state=self.shared.report(now_ms=self.now)
        for mode in ('eth-rest','eth-archive'):
            self.assertEqual(day.decision(self.shared.db,state=state,mode=mode,
                prices=self.prices(),now_ms=self.now)['reason'],'PRIORITIZE_FIRST_REQUIRED_MODE')
        self.assertIsNone(day.decision(self.shared.db,state=state,mode='venue',prices=self.prices(),now_ms=self.now))
        value=dict(status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',mode='venue',scheduled_execution_observed=True)
        day.record_observation(self.shared.db,mode='venue',value=value)
        self.assertEqual(day.wanted(self.shared.db),'eth-rest')
        with self.assertRaises(f.Refused):day.record_observation(self.shared.db,mode='venue',value=value)
        self.assertEqual(state['charged'],self.shared.report(now_ms=self.now)['charged'])

    def test_wait_has_measured_bounded_cost_and_immutable_record_not_work(self):
        self.install();before=tuple(self.shared.db.execute('SELECT * FROM meta').fetchone())
        value=dict(reason='NORMAL_SHARED_SLOT',provider_requests=0)
        cost=dict(cpu_millis=1,read_bytes=2,output_bytes=3)
        day.record_deferral(self.shared.db,key='fixture',value=value,cost=cost)
        self.assertEqual(tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()),before)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)
        with self.assertRaises(sqlite3.IntegrityError):self.shared.db.execute('DELETE FROM '+day.DEFERS)
        with self.assertRaises(f.Refused):day.record_deferral(self.shared.db,key='over',value=value,
            cost=dict(cost,cpu_millis=day.DEFER_CAP['cpu_millis']))

    def test_other_serialized_cycle_waits_but_unknown_pending_stops(self):
        self.install();state=self.shared.report(now_ms=self.now);state['pending_reservations']=1
        self.assertEqual(day.decision(self.shared.db,state=state,mode='venue',prices=self.prices(),
            now_ms=self.now,other_cycle=True)['reason'],'OTHER_OWN_CYCLE_ACTIVE')
        with self.assertRaises(f.Refused):day.decision(self.shared.db,state=state,mode='venue',
            prices=self.prices(),now_ms=self.now)

    def test_unperformed_or_out_of_order_observation_is_never_accepted(self):
        self.install()
        for mode,status,scheduled in (('venue','WAITING_PRE_WORK_ADMISSION_NO_WORK_STARTED',True),
                ('venue','F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',False),
                ('eth-rest','F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',True)):
            with self.assertRaises(f.Refused):day.record_observation(self.shared.db,mode=mode,
                value=dict(mode=mode,status=status,scheduled_execution_observed=scheduled))
        self.assertEqual(day.observed(self.shared.db),{})

    def test_full_work_lease_never_straddles_temporary_authority_end(self):
        self.install()
        stamp=a.DEADLINE*1000-120000
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(wall_millis=240000),now_ms=stamp)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_final_utc_minute_defers_without_clock_or_work(self):
        self.install();before=tuple(self.shared.db.execute('SELECT * FROM meta').fetchone())
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(wall_millis=120000),now_ms=(self.now//daily.DAY+1)*daily.DAY-1000)
        self.assertEqual(tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()),before)

    def test_done_or_expired_keeps_overspent_day_waiting_not_fresh_pool(self):
        self.install();self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(read_bytes=80*f.GIB,wall_millis=120000),now_ms=self.now+1)
        self.shared.db.execute('CREATE TABLE '+day.DONE+'(body TEXT)')
        state=self.shared.report(now_ms=self.now+2)
        # A pending genuine Work is NOT a harmless quota WAIT.
        with self.assertRaises(f.Refused):day.decision(self.shared.db,state=state,mode='venue',
            prices=self.prices(),now_ms=self.now+2)
        state['pending_reservations']=0
        self.assertEqual(state['charged']['read_bytes'],80*f.GIB)
        self.assertEqual(day.decision(self.shared.db,state=state,mode='venue',prices=self.prices(),
            now_ms=self.now+2)['reason'],'SHARED_DAY_OR_AUTHORITY_QUOTA')

class Context(unittest.TestCase):
    def test_new_context_pairs_paths_and_legacy_bounds(self):
        for name,pair in ((c.NOW_NAME,('native-36-2g','native-37-1g')),
                (c.NOW_CORRECTED_NAME,('native-38-2g','native-39-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context();self.assertEqual(value['stage'].name,'f4-stage-5')
                self.assertEqual(value['native_pair'],pair)
                self.assertEqual(c.expanded_cap(),6*1024**2)
        with patch.dict(os.environ,{c.KEY:''}):
            self.assertEqual(c.expanded_cap(),4*1024**2)
            self.assertEqual(c.stage_pattern(),'f4-stage-[1-4]')

    def test_stage5_real_registration_only_in_explicit_now_context_and_stage6_never(self):
        from tests.test_okx_finish_f4_worker import registration,NOW
        from tools.okx_overnight import f_finish_f4_worker as w
        reg=registration();reg['relative_folder']='f4-stage-5/fixtures'
        with patch.dict(os.environ,{c.KEY:c.NOW_NAME}):
            self.assertEqual(w.registration(reg,relative=reg['relative_folder'],now=NOW),reg['work_limits'])
            reg['relative_folder']='f4-stage-6/fixtures'
            with self.assertRaises(ValueError):w.registration(reg,relative=reg['relative_folder'],now=NOW)

    def test_no_mandatory_tomorrow_and_exact_six_action_units(self):
        from tools.okx_overnight import f4now_waiter as w
        self.assertEqual(w.NOT_BEFORE,a.FIRST)
        self.assertEqual(w.next_step(now=a.FIRST+1,canary=False,scheduled=False,installed=False,observed={}), 'CANARY')
        for name in ('canary','queue','heartbeat','alert','complete','install','finish'):
            code=w.bootstrap('a'*64,'print("fixture")');compile(code,'<now-frozen>','exec')
            args=w.argv(name,code,root=name in ('alert','complete','install','finish'))
            self.assertIn('--property=Restart=no',args)
        with self.assertRaises(AssertionError):w.argv('retry','')

    def test_canary_rechecks_day_after_normal_slot_before_any_runtime_work(self):
        from tools.okx_overnight import f4now_waiter as w
        from tools.okx_overnight import n02_tests
        with patch.object(n02_tests,'normal_slot'),patch.object(w,'day_ready',return_value=False),\
                patch.object(w.r,'run_cycle') as run:
            w.admitted_canary();run.assert_not_called()

    def test_scheduled_receipt_not_ready_until_actual_service_exit(self):
        from tools.okx_overnight import f4now_waiter as w
        base=dict(LoadState='loaded',Result='success',ExecMainStatus='0',
            NRestarts='0',MainPID='0',ActiveState='inactive',ExecMainExitTimestampMonotonic='0')
        folder=Path('/fixture/scheduled')
        with patch.object(w,'read') as read:
            self.assertFalse(w.scheduled_complete(folder,base))  # Loaded, not yet triggered.
            for phase in ('activating','active','deactivating'):
                self.assertFalse(w.scheduled_complete(folder,dict(base,ActiveState=phase,MainPID='321')))
            read.assert_not_called()
            for bad in (dict(LoadState='not-found'),dict(Result='oom-kill'),
                    dict(ExecMainStatus='1'),dict(NRestarts='1')):
                with self.assertRaisesRegex(AssertionError,'FAILED_OR_LOST'):
                    w.scheduled_complete(folder,dict(base,**bad))

    def test_scheduled_zero_exit_still_needs_both_exact_receipts(self):
        from tools.okx_overnight import f4now_waiter as w
        clean=dict(LoadState='loaded',Result='success',ExecMainStatus='0',
            NRestarts='0',MainPID='0',ActiveState='inactive',ExecMainExitTimestampMonotonic='456')
        cycle=dict(status='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED',
            mode='scheduled',same_finite_worker_pending=True,manifest_sha256='a'*64)
        debit=dict(original_finite_worker_still_pending=True,manifest_sha256='a'*64)
        folder=Path('/fixture/scheduled')
        with patch.object(w,'read',side_effect=[cycle,FileNotFoundError('settlement')]):
            with self.assertRaises(FileNotFoundError):w.scheduled_complete(folder,clean)
        with patch.object(w,'read',side_effect=[cycle,dict(debit,manifest_sha256='b'*64)]):
            with self.assertRaisesRegex(AssertionError,'RECEIPT_SETTLEMENT_JOIN'):
                w.scheduled_complete(folder,clean)
        with patch.object(w,'read',side_effect=[cycle,debit]) as read:
            self.assertTrue(w.scheduled_complete(folder,clean))
            self.assertEqual([c.args[0].name for c in read.call_args_list],
                ['host-cycle-result.json','inclusive-host-settlement.json'])

    def test_ongoing_ignores_partial_foreman_receipt_until_root_exit(self):
        from tools.okx_overnight import f4now_waiter as w,n2_services
        with tempfile.TemporaryDirectory() as folder:
            shared=Path(folder)
            event=shared/'foreman'/('venue-'+'a'*32)
            event.mkdir(parents=True)
            result=event/'result.json';result.write_text('{')
            waiter=object.__new__(w.Waiter)
            waiter.pin='c'*64;waiter.observed={};waiter.cache=set()
            unit=n2_services.name('venue')+'.service';worker='fixture-worker.service'
            terminal=dict(LoadState='loaded',Result='success',ExecMainStatus='0',
                NRestarts='0',MainPID='0',ActiveState='inactive',ExecMainExitTimestampMonotonic='456')
            with patch.object(w.r,'SHARED',shared),patch.object(w,'show') as show:
                show.return_value=dict(terminal,ActiveState='activating',MainPID='321')
                waiter.observe()
                show.assert_called_once_with(unit)
                self.assertFalse(waiter.observed)
                self.assertFalse(waiter.cache)
                result.write_text(json.dumps(dict(status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',
                    mode='venue',scheduled_execution_observed=True,actual_unit=dict(Id=worker),
                    report=dict(source_zip_sha256=waiter.pin))))
                show.reset_mock();show.side_effect=[terminal,terminal]
                waiter.observe()
                self.assertEqual([args.args[0] for args in show.call_args_list],[unit,worker])
                self.assertEqual(waiter.observed['venue']['sha256'],hashlib.sha256(result.read_bytes()).hexdigest())
                self.assertIn(str(result),waiter.cache)

    def test_ongoing_terminal_without_receipt_is_not_a_wait(self):
        from tools.okx_overnight import f4now_waiter as w
        with tempfile.TemporaryDirectory() as folder:
            shared=Path(folder)
            (shared/'foreman'/('eth-archive-'+'a'*32)).mkdir(parents=True)
            waiter=object.__new__(w.Waiter);waiter.cache=set()
            terminal=dict(LoadState='loaded',Result='success',ExecMainStatus='0',
                NRestarts='0',MainPID='0',ActiveState='inactive',ExecMainExitTimestampMonotonic='456')
            with patch.object(w.r,'SHARED',shared),patch.object(w,'show',return_value=terminal):
                with self.assertRaisesRegex(AssertionError,'TERMINAL_WITHOUT_RESULT'):waiter.observe()

    def test_busy_controller_does_not_join_moving_frontier_before_wait(self):
        import inspect
        from tools.okx_overnight import f4_production18_install as p
        source=inspect.getsource(p._foreman)
        busy=source[source.index('if other_cycle:'):source.index('p=n2_services.worker_profile')]
        self.assertIn('else:cfg,chain=current()',busy)
        self.assertNotIn('current()',busy.split('else:')[0])

    def test_protected_prices_preserve_mode_work_and_network_caps(self):
        from tests.test_okx_f4_production18_ongoing import OngoingCoordinatorTests
        from tools.okx_overnight import f4_production18_protocol as p
        cfg=OngoingCoordinatorTests().config()
        cfg['finish_now_mode_prices']={m:dict(v,requests=10,response_bytes=1024) for m,v in cfg['work_limits'].items()}
        with patch.dict(os.environ,{c.KEY:c.NOW_NAME}):
            self.assertIs(p.checked_config(cfg),cfg)
            bad=copy.deepcopy(cfg);bad['finish_now_mode_prices']['venue']['read_bytes']+=1
            with self.assertRaises(f.Refused):p.checked_config(bad)
        with patch.dict(os.environ,{c.KEY:''}):
            with self.assertRaises(ValueError):p.checked_config(cfg)

if __name__=='__main__':unittest.main()
