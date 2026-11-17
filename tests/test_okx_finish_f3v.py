"""F3V fixed authority/caps/receipt order; not market-data acceptance."""
import inspect
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f3v_budget as b,f_finish_budget as f
from tools.okx_overnight import f_finish_f3v_protocol as p,f_finish_f3v_worker as w
from tools.okx_overnight import f_finish_f3v_host as h,f_finish_f3v_runtime as r
from tools.okx_overnight import f3v_env_host as env
from tools.okx_overnight import f_finish_f3v_admission as admission
from tests.test_okx_finish_f3u import registration as previous

def registration():
    value=previous()
    value.update(caps=dict(p.CAPS),tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS,
        worker_admitted_epoch=p.AMENDED_AT+1,worker_deadline_epoch=p.WORKER_DEADLINE,
        deadline_epoch=p.DEADLINE,f_deadline_epoch=p.DEADLINE)
    return value

def inputs():
    return dict(charged_cpu_seconds=212,charged_read_bytes=34*p.GIB,policy_cpu_seconds=7.937,
        first_day_members=700,payload_cpu_seconds=24.98,first_day_payload_bytes=540294525,
        two_day_payload_bytes=907417313,day_index_bytes=[8*1024**2]*30,late_selection_cpu_seconds=1)

class SuccessorTests(unittest.TestCase):
    def test_full_reservation_no_history_reset(self):
        full={k:h.RESERVATION[k]+b.PREP[k] for k in b.CAPS}
        self.assertEqual(full['cpu_millis'],27750000)
        self.assertTrue(b.fits(full))
        self.assertEqual(b.combined(full)['cpu_millis'],34786379)

    def test_corrected_whole_cap_and_fixed_historical_total(self):
        self.assertEqual(b.WHOLE_CAPS['cpu_millis'],316000000)
        self.assertEqual(b.WHOLE_HISTORICAL['cpu_millis'],216349954)
        self.assertEqual(b.WHOLE_CAPS['output_bytes'],284*b.GIB)
        self.assertEqual(b.packet_debit(dict(cpu_seconds=8000,read_bytes=48*b.GIB,
            output_bytes=6*b.GIB)),f.costs(cpu_millis=8000000,read_bytes=48*b.GIB,output_bytes=6*b.GIB))
        with self.assertRaises(f.Refused):b.packet_debit(dict(cpu_seconds=True,read_bytes=0,output_bytes=0))

    def test_read_overrun_refuses(self):
        self.assertFalse(b.fits(f.costs(read_bytes=387*b.GIB)))

    def test_cpu_overrun_refuses(self):
        self.assertFalse(b.fits(f.costs(cpu_millis=28000000)))

    def test_fixed_original_first_and_approved_clocks(self):
        value=registration();p.registration(value,now=p.AMENDED_AT+2)
        self.assertEqual(value['phase_started_epoch'],1794888433.319444)
        self.assertEqual(p.WORKER_DEADLINE,p.AMENDED_AT+10*3600)
        self.assertEqual(p.DEADLINE,p.AMENDED_AT+12*3600)

    def test_no_deadline_sliding(self):
        for name in ('deadline_epoch','worker_deadline_epoch','phase_started_epoch'):
            value=registration();value[name]+=1
            with self.assertRaises(ValueError):p.registration(value,now=p.AMENDED_AT+2)

    def test_active_eight_hours_and_absolute_both_apply(self):
        value=registration();self.assertEqual(p.worker_stop(value),value['worker_admitted_epoch']+8*3600)
        value['worker_admitted_epoch']=p.AMENDED_AT+3*3600
        self.assertEqual(p.worker_stop(value),p.WORKER_DEADLINE)

    def test_native_profile_no_network_no_retry(self):
        argv=r.create_argv('a'*64,'b'*64)
        self.assertEqual(argv[argv.index('--network')+1],'none')
        self.assertEqual(argv[argv.index('--restart')+1],'no')
        self.assertIn('20261117-F3V-v1',str(r.RUN))

    def test_persist_estimate_before_fit_assertion(self):
        text=inspect.getsource(w.native)
        self.assertIn('recorded_remaining_fit(evaluate',text)
        self.assertLess(text.index("exclusive_json(OUT/'fit-estimates.json'"),text.index("checked(not exceeded"))
        self.assertIn('fixed_finalization_wall_reserve=6300',text)

    def test_original_payload_and_late_query_still_required(self):
        text=inspect.getsource(w.native)
        for required in ('f3_payload_v2 import inspect_public','audit.replay_witness',
                         'late-selection-pilot.json','metadata_bytes_planned','audit_public(ROOT'):
            self.assertIn(required,text)

    def test_refusal_retains_estimate_components(self):
        args=inputs();args['late_selection_cpu_seconds']=100
        value=p.remaining_estimate(**args)
        self.assertGreater(value['worker_total_cpu_estimate'],p.CAPS['worker_cpu_seconds'])
        self.assertEqual(value['uncertainty_factor'],2)
        self.assertEqual(value['replay_complete_original_file_passes'],24)
        with self.assertRaises(ValueError):p.remaining_fit(**args)

    def test_fit_is_not_data_acceptance(self):
        value=p.remaining_fit(**inputs())
        self.assertFalse(value['consumer_released'])
        self.assertEqual(value['finalization_cpu_reserve'],9000)
        self.assertEqual(value['metadata_read_reserve'],40*p.GIB)

    def test_amendment_requires_both_exact_authorities(self):
        with self.assertRaises(f.Refused):b.check_authority(b'{}',b'{}')
        self.assertIn('whole_cpu_clarification_sha256',inspect.getsource(h.candidate_config))
        self.assertIn('validate_whole_history()',inspect.getsource(b.validate_predecessors))
        old=dict(worker_started_epoch=10,publication_deadline_epoch=500)
        completed=dict(finished_epoch=20,reservation_settled=True,consumer_released=False)
        self.assertEqual(admission.historical_clock(old,completed,observed_now=1000),20)
        with self.assertRaises(ValueError):admission.historical_clock(old,completed,observed_now=19)
        with self.assertRaises(ValueError):admission.historical_clock(old,dict(completed,finished_epoch=499),observed_now=1000)

    def test_one_start_guard_cannot_be_refunded(self):
        source=inspect.getsource(b.reserve)
        self.assertIn("kind='WORKER'",source)
        self.assertIn("state='PENDING'",source)
        self.assertIn('fits(',source)

    def test_exact_three_environments_no_broad_sync(self):
        self.assertEqual(env.ENVS,(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')))
        self.assertIn('installed=True,venv=venv',inspect.getsource(env.finish))
        self.assertNotIn('uv sync',inspect.getsource(env.finish))

    def test_settlement_once_and_failure_retained(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            now=int(p.AMENDED_AT*1000);token='a'*64
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(b.AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (token,'F3','PREP',b.AUTHORITY,f.encoded(b.PREP).decode(),'PENDING',now))
            b.settle(db,binding='b'*64,token=token,actual=b.PREP,outcome='FAILED',fault='HARNESS',now_ms=now+1)
            self.assertEqual(db.execute('SELECT stop_reason FROM meta').fetchone()[0],'FAILED_RETAINED')
            with self.assertRaises(f.Refused):
                b.settle(db,binding='b'*64,token=token,actual=b.PREP,outcome='FAILED',fault='HARNESS',now_ms=now+2)

if __name__=='__main__':unittest.main()
