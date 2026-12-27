"""Generated fixtures only; never activate, fetch, create or publish runtime."""
from copy import deepcopy
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4commission_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily


class CommissioningTests(unittest.TestCase):
    def setUp(self):a._DEADLINE_WITNESSES.clear()
    def tearDown(self):a._DEADLINE_WITNESSES.clear()

    def body(self):
        return dict(deepcopy(a.expected()),source_sha256='a'*64,parent_authority_sha256='b'*64)

    def test_fixed_original_clock_not_new_turn(self):
        self.assertEqual((a.FIRST,a.PREP_END,a.DEADLINE),(1795331851,1795342651,1795417200))
        self.assertEqual(a.PREP_END-a.FIRST,10800)
        self.assertEqual(a.PREP,finite.costs(cpu_millis=4500000,read_bytes=64*finite.GIB,
            output_bytes=2*finite.GIB,requests=20,response_bytes=16*1024**2))

    def test_new_stage9_not_stage8_retry(self):
        self.assertNotEqual(a.WORKER_TOKEN,a.market.WORKER_TOKEN)
        self.assertEqual(len(a.OLD_HISTORY),8)
        self.assertEqual(a.OLD_HISTORY[-1],('FAILED','OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED'))
        for name in c.COMMISSION_CONTEXTS:
            with self.subTest(context=name),patch.dict(os.environ,{c.KEY:name}):
                value=c.context()
                # The dated successor has a new stage10; every historical
                # commissioning context must still remain on stage9.
                stage='f4-stage-10' if name in c.DATED_CONTEXTS else 'f4-stage-9'
                pattern='f4-stage-(?:[1-9]|10)' if name in c.DATED_CONTEXTS else 'f4-stage-[1-9]'
                self.assertEqual(value['stage_name'],stage)
                self.assertEqual(value['stage'],c.CONTROL/stage)
                self.assertEqual(value['worker_token'],a.WORKER_TOKEN)
                self.assertEqual(c.stage_pattern(),pattern)
                self.assertEqual(c.allocation_stages()[-1],stage)
                self.assertEqual(c.live_stage_names()[-1],stage)
                self.assertNotIn(name,c.OFFLINE_CONTEXTS)
                self.assertIn(name,c.QUALIFICATION_CONTEXTS)

    def test_exact_card_correction_and_no_free_fields(self):
        a.validate(self.body())
        for field in ('first_epoch','prep_end_epoch','deadline_epoch','max_native_starts',
                'max_matching_starts','max_actual_starts'):
            body=self.body();body[field]+=1
            with self.assertRaises(Exception):a.validate(body)
        body=self.body();body['new_caps']['cpu_millis']+=1
        with self.assertRaises(Exception):a.validate(body)
        body=self.body();body['extra']=True
        with self.assertRaises(Exception):a.validate(body)

    def test_all_new_fields_include_retained_costs(self):
        self.assertEqual(a.NEW,finite.costs(cpu_millis=16000000,read_bytes=256*finite.GIB,
            output_bytes=12*finite.GIB,requests=3200,response_bytes=2*finite.GIB))
        self.assertEqual(a.CAPS,{k:a.RETAINED[k]+a.NEW[k] for k in a.NEW})
        self.assertEqual((a.RETAINED['requests'],a.RETAINED['response_bytes']),(91,462893))
        for baseline,caps in ((a.RETAINED,a.FINITE_CAPS),
                (a.RETAINED_STAGE,dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))),
                (a.RETAINED_WHOLE,a.WHOLE_CAPS)):
            self.assertTrue(all(baseline[k]+a.NEW[k]<=v for k,v in caps.items()))

    def test_authority_absent_never_changes_old_caps_or_deadline(self):
        with sqlite3.connect(':memory:') as db:
            self.assertIs(a.effective_caps(db,a.parent.FINITE_CAPS),a.parent.FINITE_CAPS)
            with patch.dict(os.environ,{c.KEY:c.COMMISSION_NAME}):
                self.assertEqual(finite.effective_deadline(db),finite.DEADLINE)

    def install_fixture(self,db):
        db.execute('CREATE TABLE reservations(token,stage,kind,state,fault,started_ms,gets,response)')
        for i,(state,fault) in enumerate(a.OLD_HISTORY):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,0,0)',
                (str(i),'F4','WORKER',state,fault,i))
        db.commit()

    def test_install_is_append_only_and_preserves_eight_rows(self):
        card=b'generated card';amend=b'generated correction'
        import hashlib
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            self.install_fixture(db)
            before=db.execute('SELECT * FROM reservations').fetchall()
            with patch.object(a,'PROPOSAL',hashlib.sha256(card).hexdigest()),\
                    patch.object(a,'AMEND_SHA',hashlib.sha256(amend).hexdigest()),\
                    patch.object(a,'predecessor',return_value='b'*64),\
                    patch.object(finite,'_meta'),patch.object(finite,'_totals',
                    side_effect=lambda db,stage=None:a.RETAINED if stage is None else a.RETAINED_STAGE):
                receipt=a.install(db,proposal_raw=card,amendment_raw=amend,source_sha256='a'*64,now_ms=a.FIRST*1000)
                self.assertEqual(a.authority(db)[1],receipt['sha256'])
                self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
                for statement in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
                    with self.assertRaises(sqlite3.IntegrityError):db.execute(statement)
                with self.assertRaises(Exception):a.install(db,proposal_raw=card,
                    amendment_raw=amend,source_sha256='a'*64,now_ms=a.FIRST*1000+1)

    def test_wrong_card_or_late_clock_never_creates_authority(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            self.install_fixture(db)
            for clock in (a.FIRST*1000-1,a.PREP_END*1000):
                with self.assertRaises(Exception):a.install(db,proposal_raw=b'wrong',
                    amendment_raw=b'wrong',source_sha256='a'*64,now_ms=clock)
            self.assertFalse(a.exists(db))

    def test_deadline_extension_requires_exact_selected_authority(self):
        body=self.body();raw=finite.encoded(body).decode()
        import hashlib
        pin=hashlib.sha256(raw.encode()).hexdigest()
        with sqlite3.connect(':memory:') as db,patch.object(a,'exists',return_value=True),\
                patch.object(a,'authority',return_value=(body,pin)) as check:
            db.execute('CREATE TABLE '+a.TABLE+'(body,sha256)')
            db.execute('INSERT INTO '+a.TABLE+' VALUES(?,?)',(raw,pin))
            with patch.dict(os.environ,{c.KEY:c.COMMISSION_NAME}):
                self.assertEqual(finite.effective_deadline(db),a.DEADLINE)
            with patch.dict(os.environ,{c.KEY:''}):
                self.assertEqual(finite.effective_deadline(db),finite.DEADLINE)
            check.assert_called_once()

    def deadline_fixture(self,db):
        import hashlib
        body=self.body();raw=finite.encoded(body).decode();pin=hashlib.sha256(raw.encode()).hexdigest()
        db.execute('CREATE TABLE '+a.TABLE+'(body,sha256)')
        db.execute('INSERT INTO '+a.TABLE+' VALUES(?,?)',(raw,pin))
        return body,pin

    def test_hot_deadline_retains_record_check_without_recursive_authority_per_row(self):
        with sqlite3.connect(':memory:') as db:
            proof=self.deadline_fixture(db)
            with patch.object(a,'authority',return_value=proof) as check,\
                    patch.object(a.time,'monotonic',return_value=100) as clock:
                for _ in range(10000):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
                check.assert_called_once()
                clock.return_value=114.999;a.authenticated_deadline(db);check.assert_called_once()
                clock.return_value=115;a.authenticated_deadline(db);self.assertEqual(check.call_count,2)
                clock.return_value=130;check.side_effect=RuntimeError('generated ancestor changed')
                with self.assertRaises(RuntimeError):a.authenticated_deadline(db)

    def test_deadline_changed_or_missing_record_fails_before_interval(self):
        with sqlite3.connect(':memory:') as db:
            proof=self.deadline_fixture(db)
            with patch.object(a,'authority',return_value=proof) as check,patch.object(a.time,'monotonic',return_value=100):
                a.authenticated_deadline(db)
                db.execute('UPDATE '+a.TABLE+" SET sha256='changed'")
                with self.assertRaises(Exception):a.authenticated_deadline(db)
                self.assertEqual(check.call_count,1)
                db.execute('DELETE FROM '+a.TABLE)
                with self.assertRaises(Exception):a.authenticated_deadline(db)

    def test_deadline_witness_never_crosses_connections_or_unbounded_memory(self):
        connections=[sqlite3.connect(':memory:') for _ in range(6)]
        try:
            proofs=[self.deadline_fixture(db) for db in connections]
            with patch.object(a,'authority',side_effect=proofs) as check,patch.object(a.time,'monotonic',return_value=100):
                for db in connections:a.authenticated_deadline(db)
                self.assertEqual(check.call_count,6)
                self.assertEqual(len(a._DEADLINE_WITNESSES),4)
                self.assertNotIn(connections[0],a._DEADLINE_WITNESSES)
            connections[-1].close()
            with self.assertRaises(sqlite3.ProgrammingError):a.authenticated_deadline(connections[-1])
        finally:
            for db in connections:db.close()

    def test_changed_old_history_never_grants_successor(self):
        with sqlite3.connect(':memory:') as db,patch.object(a,'exists',return_value=True),\
                patch.object(a,'authority',return_value=(self.body(),'c'*64)):
            for history in (a.OLD_HISTORY[:-1],a.OLD_HISTORY+[('FAILED','EXTRA')],
                    a.OLD_HISTORY[:-1]+[('PASS',a.OLD_HISTORY[-1][1])]):
                with self.assertRaises(Exception):a.permits_successor(db,token=a.WORKER_TOKEN,
                    stage='F4',kind='WORKER',previous=history)
            self.assertFalse(a.permits_successor(db,token=a.market.WORKER_TOKEN,
                stage='F4',kind='WORKER',previous=a.OLD_HISTORY))

    def test_only_one_new_successor_after_full_prep_and_exact_renewal(self):
        with sqlite3.connect(':memory:') as db,patch.object(a,'exists',return_value=True),\
                patch.object(a,'authority',return_value=(self.body(),'c'*64)):
            db.execute('CREATE TABLE reservations(token,state,actual,gets,response)')
            actual=dict(a.PREP,requests=20,response_bytes=12345)
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?)',
                (a.TOKEN,'PASS',json.dumps(actual),20,12345))
            self.assertTrue(a.permits_successor(db,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',previous=a.OLD_HISTORY))
            for field,value in (('state','FAILED'),('gets',19),('response',0)):
                db.execute('SAVEPOINT fixture')
                db.execute('UPDATE reservations SET '+field+'=?',(value,))
                with self.assertRaises(Exception):a.permits_successor(db,token=a.WORKER_TOKEN,
                    stage='F4',kind='WORKER',previous=a.OLD_HISTORY)
                db.execute('ROLLBACK TO fixture');db.execute('RELEASE fixture')

    def test_matching_and_old_bounds_are_explicit_and_unchanged_elsewhere(self):
        from tools.okx_overnight import f4full_measure as matching,f4_production18_phase as phase
        for name in c.COMMISSION_CONTEXTS:
            for profile,wall in (('finite',870),('ongoing',1170)):
                expected=dict(a.MATCHING[profile])
                if name in c.SINGLE_CONTEXTS:expected['wall']=wall
                self.assertEqual(matching.measurement_limits(profile,context_name=name),expected)
            self.assertEqual(phase.bounds('worker_old',context_name=name),a.OLD_BOUND)
            self.assertEqual(phase.bounds('daily_finalizer',context_name=name),phase.CAPS['daily_finalizer'])
        self.assertEqual(phase.bounds('worker_old'),phase.CAPS['worker_old'])

    def test_native_pair_and_stage_names_are_isolated(self):
        from tools.okx_overnight import f4_production18_native as native,f4_production18_runtime as runtime
        from pathlib import Path
        for name,numbers in ((c.COMMISSION_NAME,(84,85)),(c.COMMISSION_CORRECTED_NAME,(86,87)),
                (c.COMMISSION_REQUAL_NAME,(88,89))):
            with patch.dict(os.environ,{c.KEY:name}):
                ctx=c.context()
            with patch.object(native,'CONTEXT',ctx),patch.object(native,'ROOT',ctx['root']):
                self.assertEqual(native.folder_for(numbers[0],2).name,'native-%d-2g'%numbers[0])
                self.assertEqual(native.folder_for(numbers[1],1).name,'native-%d-1g'%numbers[1])
                with self.assertRaises(AssertionError):native.folder_for(numbers[0],1)
                with self.assertRaises(AssertionError):native.folder_for(62,2)
            with patch.object(runtime,'CONTEXT',ctx):
                self.assertEqual(runtime.container_name('canary'),'primus-hmd-okx-f4-commission-stage9-canary')

    def test_prestart_witness_is_revalidated_never_overwritten(self):
        from tools.okx_overnight import f4_production18_native as native
        from tempfile import TemporaryDirectory
        from pathlib import Path
        value=dict(status='FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING',source_zip_sha256='a'*64)
        with TemporaryDirectory() as path,patch.object(native,'CONTEXT',dict(name=c.COMMISSION_NAME)):
            folder=Path(path)
            native.system_preflight_record(folder,value)
            p=folder/'system310-preflight.json';before=p.stat();raw=p.read_bytes()
            native.system_preflight_record(folder,value)
            self.assertEqual((p.stat().st_ino,p.stat().st_mtime_ns,p.read_bytes()),
                (before.st_ino,before.st_mtime_ns,raw))
            with self.assertRaises(Exception):native.system_preflight_record(folder,dict(value,source_zip_sha256='b'*64))

    def test_dated_commission_caps_expire_and_ordinary_caps_unchanged(self):
        from tools.okx_overnight import f4now_day as day
        self.assertEqual(set(a.DATED_CAPS),{20779,20780})
        for epoch in (a.FIRST,a.DEADLINE-1):
            with patch.dict(os.environ,{c.KEY:c.COMMISSION_NAME}),patch.object(day,'a',a),\
                    patch.object(day,'selected',return_value=True),\
                    patch.object(day,'exists',side_effect=lambda db,table:table==day.TABLE),\
                    patch.object(day,'authenticated',return_value={}):
                self.assertEqual(day.caps(None,now_ms=epoch*1000,base=daily.CAPS),a.DAY_CAPS)
                self.assertEqual(day.caps(None,now_ms=a.DEADLINE*1000,base=daily.CAPS),daily.CAPS)
        self.assertEqual(daily.CAPS['read_bytes'],64*finite.GIB)

    def test_two_cycles_can_only_use_authenticated_dated_day_caps(self):
        from tools.okx_overnight.f4_production18_control import work_limits
        value=dict(cpu_millis=4815624,read_bytes=91284441312,
            output_bytes=3412066304,wall_millis=15050866)
        with self.assertRaises(Exception):work_limits(value)
        limits=work_limits(value,shared_caps=a.DAY_CAPS)
        self.assertEqual(limits['read_bytes'],(value['read_bytes']+1)//2)
        self.assertEqual(work_limits(dict(value,read_bytes=2*1024**3,wall_millis=1000000))['requests'],0)

    def test_calendar_respects_actual_installed_order(self):
        from tools.okx_overnight import f4_calendar_forecast as cal
        zero=dict.fromkeys(cal.CAPS,0)
        args=dict(finite=dict(zero,wall_millis=1000),modes={m:dict(zero,wall_millis=1000) for m in cal.MODES},
            finalization=zero,now_ms=a.FIRST*1000,prep_wall_millis=0,
            deadline_ms=a.DEADLINE*1000,current_day_charged=zero,caps=a.DAY_CAPS,
            dated_caps=a.DATED_CAPS,split_finite=True,mode_order=cal.MODES)
        value=cal.pack(**args)
        self.assertEqual(value['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        self.assertEqual([v['name'] for v in value['plan']['steps']],
            ['canary','scheduled','venue','eth-rest','eth-archive','finalization'])
        with self.assertRaises(ValueError):cal.pack(**dict(args,mode_order=tuple(reversed(cal.MODES))))

    def test_closed_network_is_actual_while_nonnetwork_keeps_full_debit(self):
        from tools.okx_overnight.f4commission_network import closed_actual
        reserved=finite.costs(cpu_millis=9615844,read_bytes=192213800500,
            output_bytes=6947864576,requests=3110,response_bytes=1162611750)
        actual=closed_actual(reserved,123,4567)
        self.assertEqual(actual,dict(reserved,requests=123,response_bytes=4567))
        for gets,response in ((-1,0),(3111,0),(0,1162611751),(True,0)):
            with self.assertRaises(Exception):closed_actual(reserved,gets,response)

    def link_fixture(self):
        from tools.okx_overnight.f4commission_network import LEGACY_TOKENS
        token=sorted(LEGACY_TOKENS)[0]
        old=[dict(token=('%064x'%i),finite_token=token,before_gets=i,
            state='RESPONSE_DEBITED',response_before=i*10,response_bytes=10) for i in range(91)]
        values=[tuple(r[k] for k in ('token','finite_token','before_gets','state','response_before','response_bytes')) for r in old]
        import hashlib
        return old,hashlib.sha256(finite.encoded(sorted(values))).hexdigest()

    def test_exact_historical_links_retained_no_reset_or_market_claim(self):
        from tools.okx_overnight import f4commission_network as network
        from tools.okx_overnight.f4commission_network import retained_links
        old,pin=self.link_fixture()
        with patch.object(network,'a',a),patch.dict(os.environ,{c.KEY:c.COMMISSION_NAME}),\
                patch.object(a,'LEGACY_LINK_SHA',pin):
            retained_links(old,require_renewal=False)
            with self.assertRaises(Exception):retained_links(old[:-1],require_renewal=False)
            wrong=deepcopy(old);wrong[0]['response_bytes']+=1
            with self.assertRaises(Exception):retained_links(wrong,require_renewal=False)
            with self.assertRaises(Exception):retained_links(old,require_renewal=True)
            renewed=[dict(token=('%064x'%(i+100)),finite_token=a.TOKEN,before_gets=i,
                state='RESPONSE_DEBITED',response_before=i*10,response_bytes=10) for i in range(20)]
            self.assertIn(a.TOKEN,retained_links(old+renewed,require_renewal=True))
            with self.assertRaises(Exception):retained_links(old+renewed[:-1],require_renewal=True)
            renewed[0]['state']='ADMITTED'
            with self.assertRaises(Exception):retained_links(old+renewed,require_renewal=True)

    def test_network_reserve_is_not_another_market_worker_or_free_budget(self):
        self.assertEqual(a.OBS_NETWORK,finite.costs(requests=410,response_bytes=512*1024**2))
        self.assertEqual(len({a.TOKEN,a.WORKER_TOKEN,a.OBS_TOKEN,a.market.WORKER_TOKEN}),4)
        from tools.okx_overnight import f4commission_network as network
        from tools.okx_overnight.f4commission_network import pending_observations
        with sqlite3.connect(':memory:') as db,patch.object(network,'a',a):
            db.execute('CREATE TABLE reservations(token,stage,kind,state,source_sha,reserved,actual,gets,response)')
            self.assertFalse(pending_observations(db,source_sha='a'*64))
            with self.assertRaises(Exception):pending_observations(db,source_sha='a'*64,required=True)
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,NULL,0,0)',
                (a.OBS_TOKEN,'F4','PROBE','PENDING','a'*64,json.dumps(a.OBS_NETWORK)))
            with patch.object(a,'authority',return_value=(self.body(),'b'*64)):
                self.assertTrue(pending_observations(db,source_sha='a'*64,required=True))
                with self.assertRaises(Exception):pending_observations(db,source_sha='c'*64)
                db.execute("UPDATE reservations SET state='PASS',actual=?",(json.dumps(finite.costs(requests=123,response_bytes=456)),))
                self.assertFalse(pending_observations(db,source_sha='a'*64))
                with self.assertRaises(Exception):pending_observations(db,source_sha='a'*64,required=True)
                db.execute("UPDATE reservations SET actual=?",(json.dumps(finite.costs(cpu_millis=1)),))
                with self.assertRaises(Exception):pending_observations(db,source_sha='a'*64)
                db.execute("UPDATE reservations SET state='PENDING',actual=NULL")
                db.execute("UPDATE reservations SET kind='WORKER'")
                with self.assertRaises(Exception):pending_observations(db,source_sha='a'*64)


if __name__=='__main__':unittest.main()
