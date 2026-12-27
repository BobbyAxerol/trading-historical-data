"""Small stdlib-only V06 card, input and launcher regression fixtures."""
import copy
import unittest

from collectors.okx.catalog import QualificationError
from tools import okx_v06_contract as c
from tools.run_okx_venue_v06_20261114 import bootstrap, command, mounts


class V06ContractTests(unittest.TestCase):
    def test_grant_is_new_and_finite_not_renewed_at_launch(self):
        value = c.authority(boot_id='a'*36, end_ms=1794643200000)
        self.assertEqual(value['deadline_epoch']-value['started_epoch'], 72*3600)
        self.assertEqual(value['caps']['attempts'], 150000)
        self.assertEqual(value['max_capture_starts'], 2)
        self.assertFalse(value['old_budgets_reset'])
        self.assertFalse(value['publication'])

    def test_invalid_clock_or_boot_not_silently_accepted(self):
        for boot, end in [('short', 1794643200000), ('a'*36, 1794643200001),
            ('a'*36, c.FLOOR_MS)]:
            with self.subTest(boot=boot, end=end), self.assertRaises(QualificationError):
                c.authority(boot_id=boot, end_ms=end)

    def test_authority_hash_binds_caps_deadline_and_source(self):
        value = c.authority(boot_id='a'*36, end_ms=1794643200000)
        changed = copy.deepcopy(value)
        changed['caps']['attempts'] += 1
        self.assertNotEqual(c.digest(value), c.digest(changed))
        changed = copy.deepcopy(value)
        changed['deadline_epoch'] += 1
        self.assertNotEqual(c.digest(value), c.digest(changed))

    def test_exact_container_limits_existing_image_no_build_pull(self):
        argv = command('a'*64)
        for key, expected in [('--cpus', '0.5'), ('--memory', '1g'),
            ('--memory-swap', '1g'), ('--pids-limit', '128'), ('--pull', 'never'),
            ('--restart', 'no'), ('--cgroup-parent', 'primus-build.slice')]:
            self.assertEqual(argv[argv.index(key)+1], expected)
        self.assertIn('--read-only', argv)
        self.assertIn(c.IMAGE, argv)
        self.assertNotIn('--privileged', argv)

    def test_only_private_output_is_writable_not_canonical(self):
        writes = [(source, target) for source, target, writable in mounts() if writable]
        self.assertEqual(writes, [(c.RUN, '/output')])
        self.assertTrue(any(target == '/canonical' and not writable
            for _, target, writable in mounts()))
        self.assertFalse(any(target in {'/a1', '/t1', '/storage'} for _, target, _ in mounts()))

    def test_bootstrap_requires_exact_source_zip(self):
        code = bootstrap('b'*64)
        self.assertEqual(code[:2], ['-I', '-B'])
        self.assertIn('b'*64, code[-1])
        self.assertIn('tools.okx_v06_worker', code[-1])
        with self.assertRaises(QualificationError):
            bootstrap('latest')


if __name__ == '__main__':
    unittest.main()
