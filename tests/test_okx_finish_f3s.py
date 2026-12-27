"""Delayed-admission process fixture and exact correction fences, not data proof."""
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from tools.okx_overnight import f_finish_f3s_budget as b,f_finish_budget as f
from tools.okx_overnight import f_finish_f3s_protocol as p,f_finish_f3s_worker as worker
from tools.okx_overnight import f_finish_f3s_control as control,f_finish_f3s_runtime as runtime
from tools.okx_overnight import f_finish_f3s_host as host,f_finish_f3s_probe as probe
from tools.okx_overnight.f3_bootstrap_clock import registration_window
from tests.test_okx_finish_f3_protocol import registration as original

def registration():
    value=original();start=b.FIRST
    value.update(schema=p.SCHEMA,caps=dict(p.CAPS),phase_started_epoch=start,
        worker_admitted_epoch=start+480,worker_deadline_epoch=start+6*3600,
        deadline_epoch=b.DEADLINE,f_deadline_epoch=b.DEADLINE,
        tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS)
    return value

def ack(reg,**changes):
    return dict(dict(registration_sha256='a'*64,manifest_sha256=reg['manifest_sha256'],
        actual_predecessor_clean_terminal=True,profile_qualified=False,
        epoch=reg['worker_admitted_epoch']+3),**changes)

class ClockRecoveryTests(unittest.TestCase):
    def test_two_actual_processes_delayed_preparation_handshake(self):
        reg=registration();admitted=reg['worker_admitted_epoch']
        self.assertGreater(admitted+4,reg['phase_started_epoch']+90)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            def save(name,value):
                temporary=root/(name+'.new');temporary.write_text(json.dumps(value));os.replace(temporary,root/name)
            save('ack.json',ack(reg))
            code='''import json,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from tools.okx_overnight.f_finish_f3s_worker import acknowledgement
root=Path(sys.argv[2]);reg=json.loads(sys.argv[3]);at=reg['worker_admitted_epoch']
assert acknowledgement(reg,'a'*64,json.loads((root/'ack.json').read_text()),bootstrap=True,now=at+4) is False
(root/'kernel-ready').touch()
until=time.monotonic()+5
while not (root/'profile.json').exists():
    assert time.monotonic()<until
    time.sleep(.01)
assert json.loads((root/'profile.json').read_text())=={'passed':True}
assert acknowledgement(reg,'a'*64,json.loads((root/'ack.json').read_text()),bootstrap=False,now=at+5) is True
print(json.dumps({'status':'DELAYED_PREP_TWO_PROCESS_FIXTURE_NOT_RUNTIME_ATTESTATION'}))
'''
            child=subprocess.Popen([sys.executable,'-I','-B','-c',code,
                str(Path(worker.__file__).parents[2]),str(root),json.dumps(reg)],
                stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            try:
                until=time.monotonic()+5
                while not (root/'kernel-ready').exists():
                    self.assertIsNone(child.poll());self.assertLess(time.monotonic(),until);time.sleep(.01)
                registration_window(reg,now=admitted+4)
                save('ack.json',ack(reg,profile_qualified=True,epoch=admitted+4))
                save('profile.json',{'passed':True})
                stdout,stderr=child.communicate(timeout=5)
                self.assertEqual(child.returncode,0,stderr)
                self.assertEqual(json.loads(stdout)['status'],'DELAYED_PREP_TWO_PROCESS_FIXTURE_NOT_RUNTIME_ATTESTATION')
            finally:
                if child.poll() is None:child.terminate();child.wait(timeout=2)

    def test_all_three_actual_call_sites_use_sealed_window(self):
        self.assertIn('registration_window(reg,now=time.time())',inspect.getsource(control.run))
        self.assertIn('registration_window(reg,now=time.time())',inspect.getsource(worker.inside))
        self.assertIn('acknowledgement(self.reg,self.reg_pin',inspect.getsource(worker.Guard.__call__))
        for function in (control.run,worker.inside,worker.acknowledgement):
            self.assertNotIn("['phase_started_epoch']+90",inspect.getsource(function))
        self.assertIn('registration_window(reg,now=now)',inspect.getsource(worker.acknowledgement))

    def test_exact_registration_accepts_delayed_admission(self):
        reg=registration();self.assertIs(p.registration(reg,now=reg['worker_admitted_epoch']+4),reg)

    def test_missing_admission_is_not_inferred_or_latest(self):
        reg=registration();del reg['worker_admitted_epoch']
        with self.assertRaises(ValueError):p.registration(reg,now=b.FIRST+484)

    def test_worker_and_whole_deadlines_never_reset(self):
        for key in ('deadline_epoch','worker_deadline_epoch'):
            reg=registration();reg[key]+=480
            with self.assertRaises(ValueError):p.registration(reg,now=b.FIRST+484)

    def test_future_admission_refuses(self):
        with self.assertRaises(ValueError):p.registration(registration(),now=b.FIRST+479)

    def test_fresh_false_ack_does_not_slide_ninety_second_window(self):
        reg=registration();now=reg['worker_admitted_epoch']+90
        with self.assertRaises(ValueError):worker.acknowledgement(reg,'a'*64,ack(reg,epoch=now),bootstrap=True,now=now)

    def test_stale_qualified_ack_refuses(self):
        reg=registration()
        with self.assertRaises(ValueError):worker.acknowledgement(reg,'a'*64,
            ack(reg,profile_qualified=True),bootstrap=False,now=reg['worker_admitted_epoch']+94)

    def test_wrong_registration_pin_refuses(self):
        reg=registration()
        with self.assertRaises(ValueError):worker.acknowledgement(reg,'b'*64,ack(reg),bootstrap=True,
            now=reg['worker_admitted_epoch']+4)

    def test_all_historical_costs_and_complete_cpu_fit(self):
        future=250+p.CAPS['worker_cpu_seconds']+9000+500
        self.assertEqual(future,24750)
        self.assertEqual(b.HISTORICAL['cpu_millis'],4965618)
        self.assertLess(b.HISTORICAL['cpu_millis']+future*1000,30000000)

    def test_complete_read_fits_without_old_refund(self):
        self.assertTrue(b.fits(f.costs(read_bytes=int(353.5*b.GIB))))
        self.assertEqual(b.CAPS['read_bytes'],1065*b.GIB)
        self.assertFalse(b.fits(f.costs(read_bytes=354*b.GIB)))

    def test_new_context_same_pin_and_matching_tests(self):
        self.assertIn('20261117-F3S-v1/stage-1',str(runtime.RUN))
        self.assertEqual(host.CONFIG.name,'okx_finish_f3s_20261117.json')
        self.assertIn(str(runtime.RUN/'publication/proposed-manifest.json'),inspect.getsource(probe.native_argv))
        self.assertEqual(p.EXPECTED_TESTS,177)
        self.assertEqual(p.FIRST,b.FIRST)
        self.assertEqual(p.DEADLINE,b.DEADLINE)
        self.assertIn('tests.test_okx_finish_f3r',p.TESTS)
        self.assertIn('tests.test_okx_bootstrap_clock',p.TESTS)

if __name__=='__main__':unittest.main()
