"""F3U fixed amended clocks/cumulative arithmetic; fixtures are not data proof."""
import inspect
import hashlib
import unittest
from tools.okx_overnight import f_finish_f3u_budget as b,f_finish_budget as f
from tools.okx_overnight import f_finish_f3u_protocol as p,f_finish_f3u_worker as w
from tools.okx_overnight import f_finish_f3u_host as h,f_finish_f3u_runtime as r
from tools.okx_overnight import f3u_env_host as env
from tests.test_okx_finish_f3s import registration as previous
from tools.okx_overnight import f3u_predecessor as frozen


def registration():
    value=previous()
    value.update(caps=dict(p.CAPS),tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS,
        worker_admitted_epoch=p.AMENDED_AT+1,worker_deadline_epoch=p.WORKER_DEADLINE,
        deadline_epoch=p.DEADLINE,f_deadline_epoch=p.DEADLINE)
    return value


class RecoveryTests(unittest.TestCase):
    def test_all_cpu_history_and_whole_pipeline_fit(self):
        future=100+p.CAPS['worker_cpu_seconds']+9000+500
        self.assertEqual(future,23100)
        self.assertEqual(b.HISTORICAL['cpu_millis'],6557870)
        self.assertTrue(b.fits(f.costs(cpu_millis=future*1000)))

    def test_full_read_reserves_fit_without_refund(self):
        self.assertTrue(b.fits(f.costs(read_bytes=int(352.75*b.GIB))))
        self.assertEqual(b.CAPS['read_bytes'],1773*b.GIB)

    def test_extra_cpu_and_read_refuse(self):
        self.assertFalse(b.fits(f.costs(read_bytes=354*b.GIB)))
        self.assertFalse(b.fits(f.costs(cpu_millis=23443000)))

    def test_native_keeps_payload_and_genuine_late_selection(self):
        source=inspect.getsource(w.native)
        self.assertIn('f3_payload_v2 import inspect_public',source)
        self.assertIn('late-selection-pilot.json',source)
        self.assertIn('metadata_bytes_planned',source)

    def test_original_start_and_explicit_new_ends(self):
        reg=registration();p.registration(reg,now=reg['worker_admitted_epoch']+1)
        self.assertEqual(reg['phase_started_epoch'],1794888433.319444)
        self.assertEqual(reg['worker_deadline_epoch'],p.AMENDED_AT+8*3600)
        self.assertEqual(reg['deadline_epoch'],p.AMENDED_AT+10*3600)

    def test_deadlines_cannot_slide(self):
        for name in ('worker_deadline_epoch','deadline_epoch','phase_started_epoch'):
            reg=registration();reg[name]+=1
            with self.assertRaises(ValueError):p.registration(reg,now=p.AMENDED_AT+3)

    def test_active_six_hours_and_absolute_end_both_apply(self):
        reg=registration()
        self.assertEqual(p.worker_stop(reg),reg['worker_admitted_epoch']+6*3600)
        reg['worker_admitted_epoch']=p.AMENDED_AT+3*3600
        self.assertEqual(p.worker_stop(reg),p.WORKER_DEADLINE)

    def test_native_meter_stops_at_active_end(self):
        reg=registration()
        with self.assertRaises(ValueError):w.costs(reg,now=p.worker_stop(reg)-59,cpu=1,
            rchar=0,logical=p.DECODE_RESERVE,child_reads=0,allocation={'temp_bytes':0,'output_bytes':0})

    def test_one_start_and_old_side_receipts_required(self):
        self.assertIn("kind='WORKER'",inspect.getsource(b.reserve))
        self.assertIn("frozen['side_receipts']",inspect.getsource(b.validate_predecessors))
        self.assertIn("'prep-completion.json'",inspect.getsource(b.validate_predecessors))
        frozen.checkout_map({'other.py':hashlib.sha256(b'old').hexdigest()},lambda name:b'old')
        with self.assertRaises(ValueError):
            frozen.checkout_map({'other.py':hashlib.sha256(b'old').hexdigest()},lambda name:b'new')
        with self.assertRaises(ValueError):
            frozen.checkout_map({frozen.SELECTION:frozen.OLD},lambda name:b'unapproved fix')

    def test_profile_private_no_retry_or_network(self):
        argv=r.create_argv('a'*64,'b'*64)
        self.assertEqual(argv[argv.index('--network')+1],'none')
        self.assertEqual(argv[argv.index('--restart')+1],'no')
        self.assertIn('20261117-F3U-v1',str(r.RUN))

    def test_three_envs_actual_default_query_before_claim(self):
        self.assertEqual(env.ENVS,(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')))
        source=inspect.getsource(env.finish)
        self.assertIn('installed=True,venv=venv',source)
        self.assertIn('budget.settle',source)
        self.assertNotIn('uv sync',source)

    def test_corrected_prefix_and_late_cpu_reserves(self):
        args=dict(charged_cpu_seconds=212,charged_read_bytes=34*p.GIB,policy_cpu_seconds=7.937,
            first_day_members=700,payload_cpu_seconds=24.98,first_day_payload_bytes=540294525,
            two_day_payload_bytes=907417313,day_index_bytes=[8*1024**2]*30,late_selection_cpu_seconds=1)
        report=p.remaining_fit(**args)
        self.assertEqual(report['metadata_read_reserve'],40*p.GIB)
        self.assertEqual(report['selection_calls'],151)
        args['late_selection_cpu_seconds']=100
        with self.assertRaises(ValueError):p.remaining_fit(**args)


if __name__=='__main__':unittest.main()
