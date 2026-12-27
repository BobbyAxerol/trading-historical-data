"""Tiny pure recovery gates, no Docker/runtime/build slot usage."""
import unittest
from pathlib import Path
import tempfile
from collectors.okx.derivative_publish import publication_rename_paths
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

    def test_rename_namespace_requires_exact_roots_no_copy_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);shadow=root/'shadow';storage=root/'storage';other=root/'other'
            for path in (shadow/'x/snapshot',storage/'x',other):path.mkdir(parents=True)
            self.assertEqual(publication_rename_paths(shadow,storage,'x/snapshot'),
                             (shadow/'x/snapshot',storage/'x/snapshot'))
            self.assertEqual(publication_rename_paths(shadow,storage,'x/snapshot',(shadow,storage)),
                             (shadow/'x/snapshot',storage/'x/snapshot'))
            with self.assertRaisesRegex(ValueError,'exact shadow/storage'):
                publication_rename_paths(shadow,storage,'x/snapshot',(other,storage))
            alias=root/'alias';alias.symlink_to(shadow,target_is_directory=True)
            with self.assertRaises(ValueError):publication_rename_paths(shadow,storage,'x/snapshot',(alias,storage))
            (storage/'x/snapshot').mkdir()
            with self.assertRaisesRegex(ValueError,'destination drift'):
                publication_rename_paths(shadow,storage,'x/snapshot',(shadow,storage))


if __name__=='__main__':unittest.main()
