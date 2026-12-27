"""Tiny pure fixture-unit contract tests; never start a container or consume grant."""
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n02_tests as n


class N02FixtureContractTests(unittest.TestCase):
    def test_fixture_unit_is_not_real_a1_and_cannot_write_canonical(self):
        args=n.argv('a'*64,1,Path('/synthetic/tmp'))
        for flag,value in (('--network','none'),('--cpus','1'),('--memory','2g'),('--memory-swap','2g'),
            ('--cgroup-parent','primus-build.slice'),('--pull','never'),('--restart','no')):
            self.assertEqual(args[args.index(flag)+1],value)
        self.assertIn('--read-only',args)
        mounts=[value for value in args if value.startswith('type=bind,')]
        self.assertEqual(len(mounts),2);self.assertTrue(any(value.endswith('dst=/n,readonly') for value in mounts))
        self.assertFalse(any('dst=/storage' in value or 'dst=/t1' in value or 'src=/srv/primus/src/' in value for value in mounts))

    def test_fixed_code_bootstrap_and_namespace(self):
        code=n.bootstrap('a'*64,2)[3];compile(code,'synthetic-test-bootstrap','exec')
        self.assertIn('/n/n02-regression-2-source.zip',code);self.assertIn('4194304',code)
        self.assertIn('inside(2)',code)
        for digest,number in [('bad',1),('a'*64,0),('a'*64,True),('a'*64,101)]:
            with self.assertRaises(QualificationError):n.bootstrap(digest,number)

    def test_missing_measurement_consumes_cap_never_cost_reset(self):
        self.assertEqual(n.debit(None),240);self.assertEqual(n.debit(dict(cgroup_cpu_seconds=.41)),3)
        self.assertEqual(n.debit(dict(cgroup_cpu_seconds=239.1)),240)
        for cpu in (-1,True,240,float('nan'),float('inf')):
            with self.assertRaises(QualificationError):n.debit(dict(cgroup_cpu_seconds=cpu))

    def test_matching_source_roots_include_worker_and_all_requested_suites(self):
        self.assertEqual(len(n.TESTS),len(set(n.TESTS)))
        self.assertIn('tools/okx_overnight/n02_worker.py',n.ROOTS)
        self.assertIn('tests.test_okx_overnight_a1_pipeline',n.TESTS)
        self.assertIn('tests.test_okx_overnight_a1_benchmark',n.TESTS)
        self.assertIn('tests.test_okx_nonbook_reader',n.TESTS)
        self.assertIn('tests.test_okx_supplement_s1',n.TESTS)


if __name__=='__main__':unittest.main()
