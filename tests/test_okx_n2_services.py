"""Pure source descriptor fixtures, no systemd/Docker/network/market IO."""
import hashlib
import unittest

from tools.okx_overnight import n04_budget, n04_services, n2_services as c


class N2ServiceTests(unittest.TestCase):
    def test_exact_six_n2_files_not_legacy_names_or_persistent_slices(self):
        result = c.descriptors()
        expected = {'/etc/systemd/system/primus-hmd-okx-n2-'+mode+'.'+suffix
            for mode in ('eth-rest', 'eth-archive', 'venue') for suffix in ('service', 'timer')}
        self.assertEqual(set(result['files']), expected)
        self.assertEqual(result['persistent_file_count'], 6)
        self.assertEqual(result['additional_persistent_slice_files'], 0)
        self.assertEqual(result['root_controls_directory'], '/etc/primus-hmd-volume/okx-night-n2-v1')
        self.assertFalse(set(result['files']) & set(n04_services.descriptors()['files']))

    def test_actual_worker_profiles_separate_from_bounded_controller(self):
        for mode, cpus, memory, wall in (('eth-rest', 1, 1024**3, 3600),
                ('venue', 1, 1024**3, 3600), ('eth-archive', 2, 2*1024**3, 3600)):
            with self.subTest(mode=mode):
                p = c.worker_profile(mode)
                self.assertEqual((p['cpu_count'], p['memory_bytes'], p['wall_seconds']), (cpus, memory, wall))
                self.assertEqual(p['cgroup_parent'], 'primus-build.slice')
                self.assertEqual((p['swap_bytes'], p['pids'], p['restart']), (0, 128, 'no'))
                text = c.service(mode)
                for line in ('Slice=primus-build.slice', 'CPUQuota=25%',
                        'MemoryMax=268435456', 'MemorySwapMax=0', 'TasksMax=128',
                        'TimeoutStartSec='+str(c.transaction_wall_seconds(mode)+60), 'Restart=no'):
                    self.assertIn(line+'\n', text)
                self.assertNotIn('set-property', text)

    def test_one_shared_budget_is_not_three_quotas_or_legacy_policy_activation(self):
        result = c.descriptors()
        self.assertEqual(result['shared_daily_caps'], n04_budget.CAPS)
        self.assertEqual(result['shared_growth_cap_bytes'], 32*1024**3)
        self.assertEqual(result['shared_temp_peak_bytes'], 4*1024**3)
        self.assertEqual(result['minimum_shared_get_spacing_ms'], 1010)
        self.assertEqual(result['budget_component_sha256'], n04_budget.policy_sha())
        self.assertIsNone(result['activation_policy_sha256'])
        self.assertTrue(result['requires_one_shared_ledger_and_frozen_id_allowlist'])
        result['shared_daily_caps']['requests'] = 999999
        self.assertEqual(n04_budget.CAPS['requests'], 3000)

    def test_exact_three_schedules_without_persistent_catchup_storm(self):
        for mode, schedule in (('eth-rest', '*-*-* *:00/15:00 UTC'),
                ('venue', '*-*-* *:00/30:00 UTC'), ('eth-archive', '*-*-* 03:00:00 UTC')):
            text = c.timer(mode)
            for line in ('OnCalendar='+schedule, 'Unit='+c.name(mode)+'.service',
                    'Persistent=false', 'RandomizedDelaySec=0'):
                self.assertIn(line+'\n', text)
            self.assertNotIn('OnBootSec', text)

    def test_local_controller_hardening_and_only_private_state_writable(self):
        for mode in c.MODES:
            text = c.service(mode)
            for line in ('User=root', 'PrivateNetwork=yes', 'RestrictAddressFamilies=AF_UNIX',
                    'NoNewPrivileges=yes', 'CapabilityBoundingSet=', 'AmbientCapabilities=',
                    'ProtectHome=yes', 'ProtectSystem=strict', 'ReadWritePaths='+c.STATE,
                    'ConditionPathExists='+c.CONTROL+'/accepted.json',
                    'Requires=docker.service primus-hmd-volume-guard.service'):
                self.assertIn(line+'\n', text)
            self.assertEqual(text.count('ReadWritePaths='), 1)
            self.assertIn('/usr/bin/python3 -I -B '+c.CONTROL+'/control.py --mode '+mode, text)
            for forbidden in ('/bin/sh', 'sudo', 'EnvironmentFile', '--privileged',
                    '/home/bobby', 'docker compose', 'systemctl enable', 'Restart=always'):
                self.assertNotIn(forbidden, text)

    def test_unknown_or_injected_modes_cannot_render_units(self):
        for bad in ('rest', 'archive', 'all', '', '../venue', 'venue\nExecStart=/bin/sh', None):
            for render in (c.name, c.service, c.timer, c.worker_profile):
                with self.subTest(value=bad, render=render.__name__), self.assertRaises(ValueError):
                    render(bad)

    def test_no_runtime_attestation_or_installation_from_rendering(self):
        result = c.descriptors()
        self.assertEqual(result['status'], 'SOURCE_DESCRIPTORS_NOT_INSTALLED_OR_ENABLED')
        for key in ('actual_collection_attested', 'commissioned', 'permanent_updater'):
            self.assertIs(result[key], False)
        for key in ('requires_new_frozen_controller_watchdog_and_actual_canaries',
                'requires_normal_slot_and_actual_aggregate_admission'):
            self.assertIs(result[key], True)

    def test_legacy_four_descriptors_and_worker_contract_remain_unchanged(self):
        # This fixture guards the old contract independently of the new source.
        self.assertEqual(n04_services.descriptors()['persistent_file_count'], 4)
        self.assertEqual(n04_services.MODES, ('rest', 'archive'))
        self.assertEqual(n04_services.CONTROL, '/etc/primus-hmd-volume/okx-overnight-v1')
        self.assertNotEqual(hashlib.sha256(c.service('eth-rest').encode()).hexdigest(),
            hashlib.sha256(n04_services.service('rest').encode()).hexdigest())


if __name__ == '__main__':
    unittest.main()
