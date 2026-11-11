"""No real mount/unmount, Docker, market data or privilege changes in tests."""
import contextlib
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import hmd_volume_guard as guard

REPO = Path(__file__).resolve().parents[1]


class VolumeGuardTests(unittest.TestCase):
    def setUp(self):
        self.policy = json.loads((REPO/'configs/hmd_volume_20261110.json').read_text())
        self.fact = dict(target=self.policy['mount_point'],uuid=self.policy['volume_uuid'],
                         fstype='ext4',options='rw,noatime,discard')

    def test_exact_mount_passes_without_mutation(self):
        before = copy.deepcopy(self.policy)
        guard.validate_mount(self.fact,self.policy)
        self.assertEqual(self.policy,before)

    def test_wrong_uuid_root_disk_ro_or_target_rejected(self):
        for change in ({'uuid':'wrong-device'},{'fstype':'xfs'},
                       {'target':'/'},{'options':'ro,noatime'},{'options':'noatime'}):
            with self.subTest(change=change),self.assertRaises(guard.GuardError):
                guard.validate_mount(dict(self.fact,**change),self.policy)

    def test_missing_mount_fails_not_parent_filesystem_fallback(self):
        from subprocess import CompletedProcess
        with patch.object(guard.subprocess,'run',return_value=CompletedProcess([],1,'','')):
            with self.assertRaises(guard.GuardError):guard.mount_fact('/not/mounted')

    def test_ambiguous_mount_rejected(self):
        from subprocess import CompletedProcess
        with patch.object(guard.subprocess,'run',return_value=CompletedProcess([],0,
                json.dumps(dict(filesystems=[self.fact,self.fact])),'')):
            with self.assertRaises(guard.GuardError):guard.mount_fact(self.policy['mount_point'])

    def test_canonical_target_requires_its_own_exact_mount(self):
        target='/srv/primus/historical-market-data/storage'
        guard.validate_mount(dict(self.fact,target=target),self.policy,target)
        with self.assertRaises(guard.GuardError):
            guard.validate_mount(self.fact,self.policy,target)

    def test_byte_and_inode_boundaries(self):
        guard.validate_capacity(100,20,100,20)
        for free,inodes in [(99,20),(100,19)]:
            with self.assertRaises(guard.GuardError):guard.validate_capacity(free,inodes,100,20)

    def test_policy_contract_scope_and_reserve_cannot_expand(self):
        guard.validate_policy(self.policy)
        for key,value in [('project_root','/mnt/other'),('bind_paths',['storage','state']),
                          ('collector_uid',0),('reader_gid',1000),('filesystem','xfs'),
                          ('runtime_root','/srv/other'),('volume_min_free_bytes',1),
                          ('local_min_free_bytes',1),('min_free_inodes',1)]:
            with self.subTest(key=key),self.assertRaises(guard.GuardError):
                guard.validate_policy(dict(self.policy,**{key:value}))

    def test_relative_traversal_and_symlink_rejected(self):
        for path in ('relative/path','/mnt/../other'):
            with self.assertRaises(guard.GuardError):guard.no_symlinks(path)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'real').mkdir();(root/'alias').symlink_to(root/'real')
            with self.assertRaises(guard.GuardError):guard.no_symlinks(root/'alias'/'child')

    def test_untrusted_user_owned_control_file_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'policy.json';path.write_text('{}')
            with self.assertRaises(guard.GuardError):guard.trusted_file(path)

    def test_identity_is_small_versioned_and_does_not_include_private_state(self):
        self.assertEqual(set(guard.identity(self.policy)),
                         {'schema_version','project','volume_uuid','project_root'})

    def test_shared_volume_policy_preserves_identity_acl_and_local_reserve(self):
        shared = json.loads((REPO/'configs/hmd_volume_shared_20261110.json').read_text())
        guard.validate_policy(shared)
        prior = dict(shared)
        prior.pop('capacity_allocation')
        prior['volume_min_free_bytes'] = self.policy['volume_min_free_bytes']
        self.assertEqual(prior, self.policy)
        self.assertEqual(guard.identity(shared), guard.identity(self.policy))

    def test_shared_volume_reserves_ci_headroom_without_claiming_hard_quota(self):
        shared = json.loads((REPO/'configs/hmd_volume_shared_20261110.json').read_text())
        allocation = shared['capacity_allocation']
        gib = 1024**3
        self.assertEqual(allocation['device_capacity_bytes_at_approval'], 1350*gib)
        self.assertEqual(allocation['ci_path'], self.policy['mount_point']+'/ci')
        self.assertEqual(allocation['ci_planning_budget_bytes'], 200*gib)
        self.assertEqual(allocation['ci_additional_free_headroom_bytes'], 200*gib)
        self.assertEqual(allocation['safety_free_bytes'], 105*gib)
        self.assertFalse(allocation['ci_hard_quota_enforced'])
        self.assertFalse(allocation['ci_existing_usage_subtracted_from_headroom'])
        self.assertEqual(shared['volume_min_free_bytes'], 305*gib)
        self.assertEqual(shared['volume_min_free_bytes'],
                         allocation['ci_additional_free_headroom_bytes']+allocation['safety_free_bytes'])
        with self.assertRaises(guard.GuardError):
            guard.validate_capacity(305*gib-1, 100000, shared['volume_min_free_bytes'], 100000)
        guard.validate_capacity(305*gib, 100000, shared['volume_min_free_bytes'], 100000)

    def test_writer_never_runs_against_prepared_only_layout(self):
        with patch.object(guard,'trusted_file'),patch.object(Path,'read_text',return_value=json.dumps(self.policy)),\
             patch.object(guard,'check',side_effect=guard.GuardError('required mount missing: canonical')) as check,\
             patch.object(guard.os,'execvp') as execute,contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(guard.main(['--exec','python','example.py']),1)
            check.assert_called_once_with(self.policy,require_active=True)
            execute.assert_not_called()

    def test_active_check_is_explicit_and_root_writer_exec_rejected(self):
        with patch.object(guard,'trusted_file'),patch.object(Path,'read_text',return_value=json.dumps(self.policy)),\
             patch.object(guard,'check',return_value={}) as check,patch.object(guard.os,'getuid',return_value=0),\
             patch.object(guard.os,'execvp') as execute,contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(guard.main(['--exec','python','example.py']),1)
            check.assert_called_once_with(self.policy,require_active=True);execute.assert_not_called()

    def test_preparation_check_does_not_claim_cutover(self):
        result=dict(status='PREPARED_LAYOUT_VERIFIED',canonical_bindings_checked=False)
        with patch.object(guard,'trusted_file'),patch.object(Path,'read_text',return_value=json.dumps(self.policy)),\
             patch.object(guard,'check',return_value=result) as check,contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(guard.main(['--check']),0)
            check.assert_called_once_with(self.policy,require_active=False)
            self.assertFalse(json.loads(out.getvalue())['canonical_bindings_checked'])


if __name__ == '__main__':
    unittest.main()
