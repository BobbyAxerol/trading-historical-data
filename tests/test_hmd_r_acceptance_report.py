"""Pure stdlib fixtures; no runtime, data scan, Arrow or build slot."""
import unittest
from tools.okx_r_acceptance_report import IDENTITY, merge_verified_acceptance, one_use_deadline


class AcceptanceMergeTests(unittest.TestCase):
    def test_owner_window_is900seconds_from_one_fixed_start(self):
        self.assertEqual(one_use_deadline(1000),1900)
        self.assertEqual(one_use_deadline(1000.5),1900.5)
        for invalid in (True,-1,float('inf'),float('nan'),'1000'):
            with self.assertRaises(ValueError):one_use_deadline(invalid)

    def setUp(self):
        self.old = dict(status='R_INSTALLED_SHADOW_ACCEPTANCE_PASS',
            installed_reader_verified=True, legacy_tests_passed=True, tests=85,
            skipped=0, verified_parts=60, hashed_bytes=19376768541,
            footer_rows=1158071239, row_groups=141396, plan_sha256='plan',
            wheel_sha256='wheel', part_stats={'old': []}, public_reader_smokes=['pinned'])
        self.fresh = {k:self.old[k] for k in IDENTITY}
        self.fresh.update(status='EXACT60_HASH_FOOTER_SCHEMA_PASS',
                          part_stats={str(i):[1, i+1, 100, 200, 300] for i in range(60)})

    def test_integrity_status_never_overwrites_installed_acceptance(self):
        report = merge_verified_acceptance(self.old, self.fresh)
        self.assertEqual(report['status'], 'R_INSTALLED_SHADOW_ACCEPTANCE_PASS')
        self.assertEqual(report['fresh_integrity_status'], 'EXACT60_HASH_FOOTER_SCHEMA_PASS')
        self.assertEqual(report['public_reader_smokes'], ['pinned'])
        self.assertEqual(report['part_stats'], self.fresh['part_stats'])
        self.assertEqual(self.old['part_stats'], {'old': []})

    def test_a_full_hash_alone_is_never_installed_acceptance(self):
        with self.assertRaisesRegex(ValueError, 'installed'):
            merge_verified_acceptance(self.fresh, self.fresh)

    def test_failed_missing_or_skipped_suites_refused(self):
        for key,value in [('status','FAIL'),('installed_reader_verified',False),
                          ('legacy_tests_passed',False),('tests',84),('skipped',1)]:
            with self.subTest(key=key),self.assertRaises(ValueError):
                merge_verified_acceptance(dict(self.old, **{key:value}), self.fresh)

    def test_every_identity_field_must_match(self):
        for key in IDENTITY:
            changed = dict(self.fresh, **{key:'drift'})
            with self.subTest(key=key),self.assertRaisesRegex(ValueError, 'identity'):
                merge_verified_acceptance(self.old, changed)

    def test_missing_identity_is_not_equal_to_missing_identity(self):
        left,right = dict(self.old),dict(self.fresh)
        del left['row_groups'];del right['row_groups']
        with self.assertRaises(ValueError):merge_verified_acceptance(left,right)

    def test_all60_valid_stat_tuples_required(self):
        for stats in ({}, {'x':[1,2,3,4,5]}, dict.fromkeys(range(60),[1,2,3,4,'ctime'])):
            with self.assertRaises(ValueError):
                merge_verified_acceptance(self.old,dict(self.fresh,part_stats=stats))

    def test_unaccepted_fresh_hash_report_refused(self):
        with self.assertRaisesRegex(ValueError, 'integrity'):
            merge_verified_acceptance(self.old,dict(self.fresh,status='FAIL'))


if __name__ == '__main__':unittest.main()
