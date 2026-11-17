"""Exact successor fences; fixture PASS is not market acceptance."""
import inspect
import unittest
from tools.okx_overnight import f_finish_f3t_budget as b,f_finish_f3t_protocol as p
from tools.okx_overnight import f_finish_f3t_host as h,f_finish_f3t_runtime as r,f_finish_f3t_worker as w
from tools.okx_overnight import f3t_env_host as env
from tools.okx_overnight import f_finish_budget as f
from tests.test_okx_finish_f3s import registration as prior_registration

class FooterRecoveryTests(unittest.TestCase):
    def test_same_cpu_and_complete_pipeline_fit(self):
        future=250+p.CAPS['worker_cpu_seconds']+9000+500
        self.assertEqual(future,24250);self.assertLess(b.HISTORICAL['cpu_millis']+future*1000,b.CAPS['cpu_millis'])

    def test_read_caps_include_history_and_exact_amendment(self):
        self.assertEqual(b.CAPS['read_bytes'],1419*b.GIB);self.assertTrue(b.fits(f.costs(read_bytes=int(353.5*b.GIB))))

    def test_extra_read_or_cpu_refused_without_refund(self):
        self.assertFalse(b.fits(f.costs(read_bytes=355*b.GIB)))
        self.assertFalse(b.fits(f.costs(cpu_millis=24482000)))

    def test_native_uses_corrected_full_inventory_successor(self):
        self.assertIn('f3_payload_v2 import inspect_public',inspect.getsource(w.native))
        self.assertNotIn('f_finish_f3_payload import inspect_public',inspect.getsource(w.native))

    def test_new_private_generation_keeps_public_reader_version(self):
        self.assertIn('20261117-F3T-v1',str(r.RUN));self.assertEqual(h.VERSION,'0.1.0rc13')

    def test_old_deadlines_are_unchanged(self):
        reg=prior_registration();reg.update(caps=dict(p.CAPS),tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS)
        p.registration(reg,now=reg['worker_admitted_epoch']+1)
        reg['deadline_epoch']+=1
        with self.assertRaises(ValueError):p.registration(reg,now=reg['worker_admitted_epoch']+1)

    def test_one_start_and_old_side_receipts_are_mandatory(self):
        self.assertIn("kind='WORKER'",inspect.getsource(b.reserve))
        self.assertIn("frozen['side_receipts']",inspect.getsource(b.validate_predecessors))

    def test_profile_no_network_no_swap_no_retry(self):
        argv=r.create_argv('a'*64,'b'*64)
        self.assertEqual(argv[argv.index('--network')+1],'none');self.assertEqual(argv[argv.index('--restart')+1],'no')

    def test_all_three_installed_environments_are_explicit(self):
        self.assertEqual(env.ENVS,(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')))

    def test_no_default_import_claim_before_actual_own_queries(self):
        source=inspect.getsource(env.finish)
        self.assertIn('installed=True,venv=venv',source);self.assertIn('budget.settle',source)
        self.assertNotIn('uv sync',source)
        raw=b'Running as unit: own.service\n{"status":"ACTUAL_OWN_USER_HMD_ENV_STEP_NOT_F3_COMPLETION"}\nFinished with result: success\nMain processes terminated with: code=exited/status=0\n'
        self.assertIn('status',env.parse_step(raw,unit='own.service'))
        with self.assertRaises(ValueError):env.parse_step(raw,unit='other.service')

if __name__=='__main__':unittest.main()
