"""Twelve small recovery-authority/protocol regressions, no market IO."""
import copy
import inspect
import unittest
from pathlib import Path
from tools.okx_overnight import f_finish_f3r_budget as b
from tools.okx_overnight import f_finish_f3r_protocol as p
from tools.okx_overnight import f_finish_f3r_runtime as runtime
from tools.okx_overnight import f_finish_f3r_worker as worker
from tools.okx_overnight import f_finish_f3r_probe as probe
from tools.okx_overnight import f_finish_f3r_admission as admission
from tools.okx_overnight import f_finish_budget as f

class RecoveryTests(unittest.TestCase):
    def test_fixed_eight_hour_inclusive_clock(self):
        self.assertEqual(b.DEADLINE-b.FIRST,8*3600)
        self.assertEqual(p.DEADLINE,b.DEADLINE)
        self.assertLessEqual(b.DEADLINE,1794918600)

    def test_no_new_cpu(self):
        future=500+p.CAPS['worker_cpu_seconds']+p.CAPS['finalization_cpu_seconds']+500
        self.assertEqual(future,25500)
        self.assertLessEqual(b.HISTORICAL['cpu_millis']+future*1000,b.CAPS['cpu_millis'])

    def test_additive_read_only(self):
        self.assertEqual(b.CAPS['read_bytes'],(384+336)*b.GIB)
        self.assertEqual(b.HISTORICAL['read_bytes'],int(356.75*b.GIB))

    def test_complete_future_reservation_fits(self):
        cost=f.costs(cpu_millis=25500000,read_bytes=int(354.5*b.GIB),
            output_bytes=3*b.GIB+72*b.MIB)
        self.assertTrue(b.fits(cost))

    def test_reject_read_overrun_not_refund(self):
        self.assertFalse(b.fits(f.costs(read_bytes=b.CAPS['read_bytes'])))

    def test_reject_cpu_overrun(self):
        self.assertFalse(b.fits(f.costs(cpu_millis=25554446)))

    def test_reject_output_overrun(self):
        self.assertFalse(b.fits(f.costs(output_bytes=16*b.GIB)))

    def test_matching_old_and_new_regressions(self):
        self.assertIn('tests.test_okx_finish_f3n',p.TESTS)
        self.assertIn('tests.test_okx_nested_parquet_codec',p.TESTS)
        self.assertIn('tests.test_okx_finish_f3r',p.TESTS)
        self.assertEqual(p.EXPECTED_TESTS,159)

    def test_new_physical_run_and_old_offline_codecs(self):
        self.assertIn('20261117-F3R-v1/stage-1',str(runtime.RUN))
        code=runtime.bootstrap('a'*64,'b'*64)[-1]
        self.assertIn('f_finish_f3n_codecs',code)
        self.assertIn('f_finish_f3r_worker',code)
        self.assertIn(str(runtime.RUN/'publication/proposed-manifest.json'),inspect.getsource(probe.native_argv))
        compile(code,'<new-bootstrap>','exec')

    def test_fixed_codec_only_payload_cases_reused(self):
        raw=inspect.getsource(worker.native)
        self.assertIn('f3_nested_codec import codec_fixture',raw)
        self.assertIn('h07_native_worker import payload_cases',raw)
        self.assertNotIn('h07_native_worker import codec_fixture',raw)

    def test_no_latest_manifest_adoption(self):
        self.assertEqual(admission.MANIFEST,'9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1')
        with self.assertRaises(ValueError):admission.approved_projection(b'{}',b'{}')

    def test_authority_hash_rejects_counterfeit(self):
        with self.assertRaises((ValueError,RuntimeError)):
            b.check_authority(b'{}')

if __name__=='__main__':unittest.main()
