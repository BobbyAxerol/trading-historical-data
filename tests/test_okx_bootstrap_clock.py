"""Six clock regressions; source arithmetic only, no runtime/start proof."""
import unittest
from tools.okx_overnight.f3_bootstrap_clock import bootstrap_deadline,require_bootstrap_window

class BootstrapClockTests(unittest.TestCase):
    def clocks(self,**changes):
        return dict(dict(phase_started=1000,worker_admitted=1480,
            worker_deadline=22600,phase_deadline=29800),**changes)

    def test_preparation_longer_than_ninety_seconds_is_not_bootstrap_age(self):
        self.assertEqual(require_bootstrap_window(now=1484,**self.clocks()),1570)

    def test_reject_at_exact_ninety_second_boundary(self):
        with self.assertRaises(ValueError):require_bootstrap_window(now=1570,**self.clocks())

    def test_reject_future_admission(self):
        with self.assertRaises(ValueError):require_bootstrap_window(now=1479,**self.clocks())

    def test_worker_hard_end_is_not_renewed(self):
        clocks=self.clocks(worker_admitted=22500)
        self.assertEqual(bootstrap_deadline(**clocks),22540)
        with self.assertRaises(ValueError):require_bootstrap_window(now=22541,**clocks)

    def test_reject_expired_phase(self):
        with self.assertRaises(ValueError):bootstrap_deadline(**self.clocks(phase_deadline=2000))

    def test_reject_nonfinite_and_boolean_clocks(self):
        for value in (True,float('nan'),float('inf')):
            with self.assertRaises(ValueError):bootstrap_deadline(**self.clocks(worker_admitted=value))

if __name__=='__main__':unittest.main()
