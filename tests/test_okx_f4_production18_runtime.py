"""Tiny source-only accounting fixtures; no host units or market payload IO."""
import json
import sqlite3
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4_production18_runtime as target
from tools.okx_overnight import n04_budget as daily


class HostMeterTests(unittest.TestCase):
    def test_phase_attributed_work_limits_select_exact_mode_and_keep_legacy(self):
        canary=daily.costs(cpu_millis=10,wall_millis=20)
        scheduled=daily.costs(cpu_millis=30,wall_millis=40)
        config=dict(per_cycle_work_limits=canary,utc_transaction_contract_version=1,
            finite_cycle_work_limits=dict(canary=canary,scheduled=scheduled))
        self.assertEqual(target.cycle_work_limits(config,'canary'),canary)
        self.assertEqual(target.cycle_work_limits(config,'scheduled'),scheduled)
        self.assertEqual(target.cycle_work_limits(dict(per_cycle_work_limits=canary),'scheduled'),canary)
        with self.assertRaises(Exception):target.cycle_work_limits(config,'latest')
        with self.assertRaises(Exception):target.cycle_work_limits(
            dict(config,finite_cycle_work_limits=dict(canary=canary)),'scheduled')
        target.cycle_work_limits(config,'canary',expected=canary)
        with self.assertRaises(Exception):target.cycle_work_limits(config,'canary',expected=scheduled)
        for version in (True,0,'1',2):
            with self.subTest(version=version),self.assertRaises(Exception):
                target.cycle_work_limits(dict(config,utc_transaction_contract_version=version),'canary')

    def meter(self):
        with patch.object(target.time,'time',return_value=100), \
                patch.object(target.HostMeter,'cpu',return_value=0), \
                patch.object(target.measurement,'process_io',return_value={'rchar':100}), \
                patch.object(target,'allocation',return_value={'output_bytes':100,'temp_bytes':0}):
            return target.HostMeter(daily.costs(cpu_millis=100000,wall_millis=1000000,
                read_bytes=2*target.GIB,output_bytes=10*target.MIB),10000)

    def test_external_and_decode_are_outside_host_logical_rchar_max(self):
        meter=self.meter()
        meter.explicit['read_bytes']=1000;meter.external['read_bytes']=600
        meter.explicit['cpu_millis']=7;meter.external['cpu_millis']=11
        meter.decode+=300
        with patch.object(target.time,'time',return_value=101), \
                patch.object(target.amendment,'DEADLINE',10000), \
                patch.object(target.HostMeter,'cpu',return_value=0.125), \
                patch.object(target.measurement,'process_io',return_value={'rchar':900}), \
                patch.object(target,'allocation',return_value={'output_bytes':100,'temp_bytes':0}):
            actual=meter.guard(force=True)
        self.assertEqual(actual['read_bytes'],1000+512*target.MIB+300+600)
        self.assertEqual(actual['cpu_millis'],125+7+11)

    def test_decode_and_external_charges_remain_distinct(self):
        meter=self.meter()
        with patch.object(meter,'guard'):
            meter.charge('read_bytes',90);meter.charge('decode_bytes',30)
            meter.charge_external('read_bytes',70);meter.charge_external('cpu_millis',5)
            with self.assertRaises(Exception):meter.charge_external('output_bytes',1)
            with self.assertRaises(Exception):meter.charge('decode_bytes',True)
        self.assertEqual(meter.explicit['read_bytes'],90)
        self.assertEqual(meter.decode,512*target.MIB+30)
        self.assertEqual(meter.external['read_bytes'],70)
        self.assertEqual(meter.external['cpu_millis'],5)

    def test_repeated_block_charges_keep_immediate_output_reserve_without_quadratic_scans(self):
        meter=self.meter();meter.last=101
        with patch.object(target.time,'time',return_value=101), \
                patch.object(target.amendment,'DEADLINE',10000), \
                patch.object(target.HostMeter,'cpu',return_value=0), \
                patch.object(target.measurement,'process_io',return_value={'rchar':100}), \
                patch.object(target,'allocation',return_value={'output_bytes':100,'temp_bytes':0}) as scan:
            for _ in range(100):meter.charge('read_bytes',1)
            self.assertEqual(scan.call_count,0)
            with self.assertRaises(ValueError):meter.charge('output_bytes',9*target.MIB)
            self.assertEqual(scan.call_count,0)  # logical STOP precedes any write
            meter.explicit['output_bytes']=0;meter.highwater=0
            meter.guard(force=True);self.assertEqual(scan.call_count,1)

    def test_only_pinned_initial_inodes_leave_the_host_allocation_basis(self):
        meter=self.meter();old={(1,2)}
        def sizes(seen=()):return dict(output_bytes=50 if seen==old else 150,temp_bytes=0)
        with patch.object(target,'allocation',side_effect=sizes),patch.object(meter,'guard'):
            meter.install_origin(old)
        self.assertEqual(meter.baseline,0)  # original100 is old; new50 remains charged
        self.assertEqual(meter.canonical_inodes,old)
        with self.assertRaises(ValueError):meter.install_origin({(1,3)})


class PaidCanaryTests(unittest.TestCase):
    def setUp(self):
        self.clock=3*daily.DAY+1000000
        self.db=sqlite3.connect(':memory:')
        self.db.execute('CREATE TABLE reservations(token,stage,kind,state,source_sha,gets,response,reserved)')
        self.sdb=sqlite3.connect(':memory:');self.sdb.row_factory=sqlite3.Row
        self.sdb.executescript(daily.DDL);self.sdb.execute(target.dual.DDL)
        self.shared=SimpleNamespace(db=self.sdb,binding='d'*64)
        self.config=dict(activation_binding='a'*64,scope_sha256='e'*64,source_zip_sha256='f'*64)
        self.canary='b'*64;self.scheduled='c'*64;self.manifest='1'*64
        self.work=target.sha(encoded([self.shared.binding,'work',self.canary,self.config['source_zip_sha256'],0]))
        self.actual=daily.costs(cpu_millis=111,read_bytes=222,output_bytes=333,wall_millis=444)
        self.limits=daily.costs(cpu_millis=10000,read_bytes=10000,output_bytes=10000,wall_millis=1000000)
        self.initial=dict(self.config,mode='canary',finite_token=target.WORKER_TOKEN,
            cycle_sha256=self.canary,daily_work_token=self.work,work_limits=self.limits)
        self.add(self.work,'work',self.canary,self.config['source_zip_sha256'],0,
            self.limits,self.actual,'SETTLED')
        self.get=target.sha(encoded([self.shared.binding,'get',self.canary,'2'*64,0]))
        self.add(self.get,'get',self.canary,'2'*64,0,daily.costs(requests=1,response_bytes=100),
            daily.costs(requests=1,response_bytes=17),'SETTLED')
        self.sdb.execute('INSERT INTO f4_finite_links VALUES(?,?,?,?,?,?)',
            (self.get,target.WORKER_TOKEN,0,'RESPONSE_DEBITED',0,17))
        self.db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?)',
            (target.WORKER_TOKEN,'F4','WORKER','PENDING',self.config['source_zip_sha256'],1,17,
             json.dumps(target.finite.costs(cpu_millis=5000,read_bytes=5000,output_bytes=5000,
                 requests=20,response_bytes=2000))))
        public=dict(status='F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS',
            mode='canary',cycle=self.canary,consumer_released=True,
            original_native_source_cycle_authenticated=True,
            actual_three_environments_pre_and_post_passed=True,
            source_zip_sha256=self.config['source_zip_sha256'],manifest_sha256=self.manifest)
        result=dict(status='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED',
            mode='canary',registration_sha256=target.sha(encoded(self.initial)),
            publication_sha256=target.sha(encoded(public)),completed_ms=self.clock-2000,
            manifest_sha256=self.manifest)
        self.reg=dict(self.config,mode='scheduled',finite_token=target.WORKER_TOKEN,
            cycle_sha256=self.scheduled,daily_work_token='3'*64,manifest_sha256=self.manifest,
            canary_publication_sha256=target.sha(encoded(public)),
            canary_host_result_sha256=target.sha(encoded(result)),
            canary_completed_ms=result['completed_ms'],scheduled_not_before_ms=self.clock-1000)
        settlement=dict(actual=self.actual,settlement=dict(day=3,
            status='SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT'),
            host_meter_basis='ACTUAL_HOST_PLUS_EXPLICIT_WORKER_AND_USER',
            original_finite_worker_still_pending=True,manifest_sha256=self.manifest)
        self.files={target.STAGE/'canary/registration.json':encoded(self.initial),
            target.STAGE/'host-canary/cycle-publication.json':encoded(public),
            target.STAGE/'canary/host-cycle-result.json':encoded(result),
            target.STAGE/'canary/inclusive-host-settlement.json':encoded(settlement)}

    def tearDown(self):
        self.db.close();self.sdb.close()

    def add(self,token,kind,cycle,item,ordinal,reserved,actual,state):
        self.sdb.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?)',
            (token,3,kind,cycle,item,ordinal,self.clock-100000,self.clock+100000,
             json.dumps(reserved),json.dumps(actual) if actual is not None else None,state))

    def credit(self,reg=None):
        def bounded(path,cap=4*target.MIB):
            value=self.files[path];self.assertLessEqual(len(value),cap);return value
        with patch.object(target,'read',side_effect=bounded):
            return target.paid_canary_credit(self.config,self.db,self.shared,
                self.reg if reg is None else reg,manifest_pin=self.manifest,clock=self.clock)

    def test_only_exact_paid_inclusive_work_and_linked_get_are_model_credit(self):
        self.add('4'*64,'work','5'*64,'6'*64,0,self.limits,
            daily.costs(cpu_millis=999,read_bytes=999,output_bytes=999),'SETTLED')
        before=self.sdb.total_changes
        self.assertEqual(self.credit(),target.daily.costs(cpu_millis=111,read_bytes=222,
            output_bytes=333,requests=1,response_bytes=17,wall_millis=444))
        self.assertEqual(self.sdb.total_changes,before)  # no refund, reservation, or reset
        self.assertEqual(self.credit()['wall_millis'],444)
        self.assertEqual(self.db.execute('SELECT gets,response FROM reservations').fetchone(),(1,17))

    def test_canary_does_not_receive_any_completed_cost_credit(self):
        self.assertEqual(self.credit(dict(mode='canary')),target.daily.costs())

    def test_other_utc_day_never_carries_credit(self):
        self.sdb.execute('UPDATE reservations SET day=2,started_ms=started_ms-?',(daily.DAY,))
        key=target.STAGE/'canary/inclusive-host-settlement.json'
        value=json.loads(self.files[key]);value['settlement']['day']=2;self.files[key]=encoded(value)
        self.assertEqual(self.credit(),target.daily.costs())

    def test_pending_work_is_not_paid_actual(self):
        self.sdb.execute("UPDATE reservations SET state='PENDING',actual=NULL WHERE id=?",(self.work,))
        with self.assertRaises(Exception):self.credit()

    def test_unlinked_or_unsettled_get_is_not_credit(self):
        for sql in ('DELETE FROM f4_finite_links',
                "UPDATE f4_finite_links SET finite_token='foreign'",
                "UPDATE f4_finite_links SET state='ADMITTED'",
                'UPDATE f4_finite_links SET response_bytes=18',
                'UPDATE f4_finite_links SET before_gets=2'):
            with self.subTest(sql=sql):
                self.sdb.execute('SAVEPOINT original');self.sdb.execute(sql)
                with self.assertRaises(Exception):self.credit()
                self.sdb.execute('ROLLBACK TO original');self.sdb.execute('RELEASE original')

    def test_receipt_pin_and_inclusive_measured_cost_cannot_drift(self):
        for key in ('canary/host-cycle-result.json','canary/inclusive-host-settlement.json'):
            path=target.STAGE/key;old=self.files[path];value=json.loads(old)
            if 'actual' in value:value['actual']['cpu_millis']+=1
            else:value['completed_ms']-=1
            self.files[path]=encoded(value)
            with self.subTest(path=key),self.assertRaises(Exception):self.credit()
            self.files[path]=old

    def test_source_or_original_finite_counters_cannot_be_substituted(self):
        with self.assertRaises(Exception):self.credit(dict(self.reg,source_zip_sha256='0'*64))
        self.db.execute('UPDATE reservations SET response=16')
        with self.assertRaises(Exception):self.credit()


class ScheduledPrepTests(unittest.TestCase):
    def test_same_work_carries_prep_cpu_read_growth_and_inclusive_wall(self):
        reg=dict(daily_work_token='a'*64,scheduled_trigger_reference={'unit':'actual.timer'},
            work_limits=daily.costs(cpu_millis=10000,read_bytes=10000,
                output_bytes=10000,wall_millis=1000000))
        actual=daily.costs(cpu_millis=111,read_bytes=222,output_bytes=333,wall_millis=444)
        receipt=dict(actual=actual,registration_sha256='b'*64,
            original_same_work_token=reg['daily_work_token'],trigger_reference=reg['scheduled_trigger_reference'])
        charges=[]
        meter=SimpleNamespace(baseline=5000,started=999,deadline=999,
            charge_external=lambda field,value:charges.append((field,value)),guard=lambda **kw:None)
        with patch.object(target,'doc',return_value=receipt), \
                patch('tools.okx_overnight.f_finish_f4_worker.work_lease',
                    return_value={'started_ms':1000,'deadline_ms':1000000}):
            target.carry_scheduled_prep(meter,object(),reg,'b'*64,clock=2000)
        self.assertEqual(meter.started,1)
        self.assertEqual(meter.baseline,5000-333)
        self.assertEqual(charges,[('cpu_millis',111),('read_bytes',222)])

    def test_foreign_prep_receipt_is_not_reusable_credit(self):
        reg=dict(daily_work_token='a'*64,scheduled_trigger_reference='actual.timer',
            work_limits=daily.costs(wall_millis=1000000))
        receipt=dict(actual=daily.costs(),registration_sha256='b'*64,
            original_same_work_token='c'*64,trigger_reference='actual.timer')
        with patch.object(target,'doc',return_value=receipt), \
                patch('tools.okx_overnight.f_finish_f4_worker.work_lease',
                    return_value={'started_ms':1000,'deadline_ms':1000000}):
            with self.assertRaises(Exception):
                target.carry_scheduled_prep(SimpleNamespace(baseline=5000),object(),reg,'b'*64,clock=2000)


class RegistrationSerializationTests(unittest.TestCase):
    def test_production_deadline_survives_real_precise_and_stdlib_json_readers(self):
        from collectors.okx.catalog import strict_json
        from tests.test_okx_finish_f4_worker import registration,NOW,RELATIVE
        from tools.okx_overnight import f_finish_f4_worker as worker
        for remainder in (0,1,93,999):
            reg=registration();work_ms=(NOW+600)*1000+remainder
            reg.update(work_deadline_ms=work_ms,deadline_epoch=target.registration_deadline(work_ms))
            raw=encoded(reg)
            for decode in (json.loads,strict_json):
                decoded=decode(raw)
                self.assertIs(type(decoded['deadline_epoch']),int)
                self.assertEqual(worker.registration(decoded,relative=RELATIVE,now=NOW),reg['work_limits'])
            self.assertLessEqual(reg['deadline_epoch']*1000,work_ms+60000)
            self.assertGreaterEqual(reg['deadline_epoch']*1000,work_ms)

    def test_old_fractional_producer_reproduces_strict_reader_refusal(self):
        from collectors.okx.catalog import strict_json
        from tests.test_okx_finish_f4_worker import registration,NOW,RELATIVE
        from tools.okx_overnight import f_finish_f4_worker as worker
        reg=registration();reg['deadline_epoch']=(reg['work_deadline_ms']+93)/1000+60
        raw=encoded(reg)
        self.assertEqual(worker.registration(json.loads(raw),relative=RELATIVE,now=NOW),reg['work_limits'])
        with self.assertRaisesRegex(ValueError,'F4_WORKER_ORIGINAL_FINITE_CLOCK'):
            worker.registration(strict_json(raw),relative=RELATIVE,now=NOW)

    def test_finalization_does_not_extend_packet_or_accept_coerced_clock(self):
        self.assertEqual(target.registration_deadline(target.DEADLINE*1000-1),target.DEADLINE)
        for value in (True,1.0,0,-1,'123',target.DEADLINE*1000+1):
            with self.subTest(value=value),self.assertRaises(ValueError):target.registration_deadline(value)


if __name__=='__main__':unittest.main()
