"""Tiny F3Y scope/profile/accounting fixtures, never actual qualification."""
import inspect
import unittest
from tools.okx_overnight import f3y_host as h,f_finish_f3y_budget as b
from tools.okx_overnight import f3y_diagnostic_native as d

class F3YTests(unittest.TestCase):
    def test_exact_total_and_cumulative_caps_without_refund(self):
        total={k:b.PREP[k]+b.RESERVATION[k] for k in b.PREP}
        self.assertEqual(total['cpu_millis'],1200000)
        self.assertEqual(total['read_bytes'],50*h.GIB)
        self.assertEqual(total['output_bytes'],128*h.MIB)
        self.assertTrue(b.fits(total));self.assertEqual(b.CAPS['read_bytes'],2466*h.GIB)
        self.assertEqual(b.HISTORICAL['cpu_millis'],27949234)
        self.assertEqual(b.DEADLINE-b.APPROVAL,5400)

    def test_diagnostic_retains_nonzero_output_and_does_not_claim_pass(self):
        source=inspect.getsource(d.main)
        for field in ('stderr_base64','stdout_base64','uv_exit','NOT_CERTIFICATION'):
            self.assertIn(field,source)
        self.assertNotIn('result.returncode==0',source)
        self.assertNotIn('pip',source)

    def test_diagnostic_actual_unit_has_readonly_home_and_no_network(self):
        params=dict(groups=[27,1000])
        argv=h.unit_argv('bobby','.venv','diagnostic',b'pass',params)
        for flag in ('--property=PrivateNetwork=yes','--property=ProtectHome=read-only',
                     '--property=MemorySwapMax=0','--property=MemoryMax=2G'):
            self.assertIn(flag,argv)
        self.assertFalse(any(n.startswith('--property=ReadWritePaths=') for n in argv))

    def test_no_publication_or_install_entry_in_diagnostic(self):
        from tools.okx_overnight import f3y_diagnostic
        source=inspect.getsource(f3y_diagnostic.run)
        for forbidden in ('write_release_manifest','install_argv','docker','uv sync'):
            self.assertNotIn(forbidden,source)

if __name__=='__main__':unittest.main()
