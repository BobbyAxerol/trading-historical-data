import unittest
from pathlib import Path
import tempfile
from tools.okx_overnight import n2_r1 as r


class R1Tests(unittest.TestCase):
    def facts(self, **changes):
        facts = dict(now=r.STARTED+10, cpu=120, reads=64*r.MIB, output=8*r.MIB, temporary=64*r.MIB)
        facts.update(changes); return facts

    def test_authority_is_finite_new_budget_and_no_clock_renewal(self):
        self.assertEqual(r.DEADLINE-r.STARTED, 2700)
        r.fence(**self.facts())
        for changes in ({'now':r.STARTED-1}, {'now':r.DEADLINE-60}, {'cpu':1140}):
            with self.assertRaises(Exception): r.fence(**self.facts(**changes))

    def test_reads_temp_all_output_caps_and_invalid_accounting(self):
        for changes in ({'reads':16*r.GIB+1}, {'temporary':2*r.GIB+1},
                        {'output':r.GIB-8*r.MIB}, {'cpu':float('nan')}, {'reads':-1}):
            with self.assertRaises(Exception): r.fence(**self.facts(**changes))

    def test_bootstrap_uses_only_two_named_modes_and_pinned_zip(self):
        self.assertIn('inside(\'fixture\')', r.bootstrap('a'*64,'fixture')[-1])
        self.assertIn('inside(\'measurement\')', r.bootstrap('a'*64,'measurement')[-1])
        for mode in ('full','publish','retry'):
            with self.assertRaises(Exception): r.bootstrap('a'*64,mode)

    def test_old_kernel_without_memory_peak_reports_unknown_not_failure_or_invented_peak(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); (root/'memory.current').write_text('123456')
            result=r.resource_sample(root)
            self.assertIsNone(result['memory_peak_bytes'])
            self.assertEqual(result['memory_current_bytes'],123456)
            self.assertEqual(result['memory_peak_status'],'UNAVAILABLE_KERNEL_NO_MEMORY_PEAK')
            self.assertGreater(result['process_peak_rss_kib'],0)
            (root/'memory.peak').write_text('234567')
            result=r.resource_sample(root)
            self.assertEqual(result['memory_peak_bytes'],234567)
            self.assertEqual(result['memory_peak_status'],'MEASURED')


if __name__ == '__main__': unittest.main()
