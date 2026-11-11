"""Tiny pure recovery gates, no Docker/runtime/build slot usage."""
import unittest
from tools.resume_okx_native_r_streaming_20261111 import (CHANGED, DEADLINE,
    PRIOR_CPU_DEBIT, remaining_wall, validate_source_amendment)


class HarnessRecoveryGates(unittest.TestCase):
    def test_only_exact_two_test_sources_may_change(self):
        old=dict.fromkeys(CHANGED | {'unchanged'},'old')
        new=dict(old,**{p:'reviewed' for p in CHANGED})
        validate_source_amendment(new,old)
        new['unchanged']='drift'
        with self.assertRaises(ValueError):validate_source_amendment(new,old)

    def test_added_or_missing_source_is_not_a_harness_fix(self):
        old=dict.fromkeys(CHANGED,'old');new=dict.fromkeys(CHANGED,'reviewed')
        for candidate in (dict(new,extra='x'),{next(iter(CHANGED)):'reviewed'}):
            with self.assertRaises(ValueError):validate_source_amendment(candidate,old)

    def test_original_absolute_deadline_is_not_reset(self):
        self.assertEqual(remaining_wall(DEADLINE-1000),1000)
        for now in (DEADLINE-240,DEADLINE,DEADLINE+1000):
            with self.assertRaises(ValueError):remaining_wall(now)

    def test_full_prior_cpu_bound_is_conservatively_debited(self):
        self.assertGreaterEqual(PRIOR_CPU_DEBIT,100+30)
        self.assertLess(1500-PRIOR_CPU_DEBIT,1500)


if __name__=='__main__':unittest.main()
