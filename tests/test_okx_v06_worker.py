"""Tiny stdlib fixtures only; no Docker, market IO or payload audit."""
import copy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_v06_worker import (APPROVED_CAPS, GIB, MIB, finite_costs,
    control_path, kernel_profile, validate_host_admission, validate_registration)


def registration():
    return dict(caps=dict(APPROVED_CAPS), started_epoch=1000,
        deadline_epoch=1000+72*3600, prep_cpu_debit=600,
        prep_read_debit=256*MIB, source_zip_sha256='a'*64, plan_sha256='b'*64,
        authority_sha256='c'*64, manifest_sha256='d'*64,
        policy_sha256='e'*64, identity_sha256='f'*64,
        pins={'tools/okx_v06_worker.py': 'a'*64}, output_device=1,
        boot_id='actual-boot-context')


class V06WorkerPureTests(unittest.TestCase):
    def test_exact_packet_and_prep_inclusive_clock(self):
        value = registration()
        validate_registration(value, now=1001)
        for field, changed in (('deadline_epoch', value['deadline_epoch']+1),
            ('prep_cpu_debit', 0), ('prep_read_debit', 0), ('plan_sha256', 'latest')):
            trial = copy.deepcopy(value)
            trial[field] = changed
            with self.subTest(field=field), self.assertRaises(QualificationError):
                validate_registration(trial, now=1001)

    def test_no_silent_cpu_ram_get_quota_increase(self):
        for key, changed in (('cpus', 2), ('memory_bytes', 2*GIB),
                ('attempts', 150001), ('output_bytes', 65*GIB)):
            trial = registration()
            trial['caps'][key] = changed
            with self.subTest(field=key), self.assertRaises(QualificationError):
                validate_registration(trial, now=1001)

    def test_cumulative_cpu_maximum_and_all_reads_are_debited(self):
        value = finite_costs(registration(), now=1001, kernel_cpu=12,
            process_cpu=9, actual_rchar=123, read_decode=456, retained_output=789)
        self.assertEqual(value['cpu_seconds_charged'], 612)
        self.assertEqual(value['read_and_decoded_bytes'], 256*MIB+579)
        self.assertEqual(value['all_output_bytes_upper_bound'], 16*MIB+789)
        self.assertIs(value['consumer_released'], False)

    def test_each_hard_cost_fence_stops_without_borrowing(self):
        base = dict(now=1001, kernel_cpu=1, process_cpu=1, actual_rchar=1,
            read_decode=1, retained_output=1)
        for key, value in (('now', registration()['deadline_epoch']),
            ('kernel_cpu', 50000), ('actual_rchar', 512*GIB),
            ('read_decode', 512*GIB), ('retained_output', 64*GIB),
            ('process_cpu', float('nan'))):
            with self.subTest(field=key), self.assertRaises(QualificationError):
                finite_costs(registration(), **(base | {key: value}))

    def test_retry_control_is_separate_but_capture_root_never_changes(self):
        root = Path('/private/v06')
        self.assertEqual(control_path(root, '1'), root)
        self.assertEqual(control_path(root, '2'), root/'attempt-2')
        for value in ('0', '3', '02', '../other', '', 2, None):
            with self.subTest(value=value), self.assertRaises(QualificationError):
                control_path(root, value)

    def test_corrective_registration_keeps_all_prior_cpu_read_costs(self):
        original = registration()
        retry = original | dict(capture_start_number=2, prior_attempt_cpu_debit=123,
            prior_attempt_read_debit=456, retry_of_source_zip_sha256='9'*64)
        validate_registration(retry, now=1001, attempt=2)
        observed = finite_costs(retry, now=1001, kernel_cpu=12, process_cpu=9,
            actual_rchar=100, read_decode=1000, retained_output=2000)
        self.assertEqual(observed['cpu_seconds_charged'], 600+123+12)
        self.assertEqual(observed['read_and_decoded_bytes'], 256*MIB+456+100+1000)
        self.assertEqual(observed['all_output_bytes_upper_bound'], 16*MIB+2000)
        self.assertEqual(retry['started_epoch'], original['started_epoch'])
        self.assertEqual(retry['deadline_epoch'], original['deadline_epoch'])
        # Persisted decoding and retained bytes are already cumulative. They
        # are charged once, not copied into the prior raw-rchar debit again.
        later = finite_costs(retry, now=1002, kernel_cpu=14, process_cpu=10,
            actual_rchar=200, read_decode=1200, retained_output=2500)
        self.assertEqual(later['read_and_decoded_bytes']-observed['read_and_decoded_bytes'], 300)
        self.assertEqual(later['all_output_bytes_upper_bound']-observed['all_output_bytes_upper_bound'], 500)

    def test_retry_identity_costs_and_exact_two_start_limit_are_mandatory(self):
        valid = registration() | dict(capture_start_number=2, prior_attempt_cpu_debit=123,
            prior_attempt_read_debit=456, retry_of_source_zip_sha256='9'*64)
        for change in ({'capture_start_number': 1}, {'capture_start_number': 3},
            {'prior_attempt_cpu_debit': -1}, {'prior_attempt_read_debit': -1},
            {'prior_attempt_cpu_debit': 50000}, {'prior_attempt_read_debit': 512*GIB},
            {'retry_of_source_zip_sha256': 'latest'}):
            with self.subTest(change=change), self.assertRaises(QualificationError):
                validate_registration(valid | change, now=1001, attempt=2)
        for missing in ('prior_attempt_cpu_debit', 'prior_attempt_read_debit',
                'retry_of_source_zip_sha256'):
            trial = dict(valid)
            trial.pop(missing)
            with self.subTest(missing=missing), self.assertRaises(QualificationError):
                validate_registration(trial, now=1001, attempt=2)
        with self.assertRaises(QualificationError):
            validate_registration(valid, now=1001, attempt=3)
        with self.assertRaises(QualificationError):
            validate_registration(valid, now=1001, attempt=1)

    def test_real_kernel_limits_readonly_and_security_required(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name, value in {'cpu.max': '50000 100000', 'memory.max': str(GIB),
                'memory.swap.max': '0', 'pids.max': '128'}.items():
                (root/name).write_text(value)
            status = 'CapEff:\t0000000000000000\nNoNewPrivs:\t1\n'
            mounts = 'overlay / overlay ro,relatime 0 0\n'
            with patch('tools.okx_v06_worker.os.getuid', return_value=1000), \
                    patch('tools.okx_v06_worker.os.geteuid', return_value=1000):
                self.assertEqual(kernel_profile(root, status=status, mounts=mounts)['status'],
                    'ACTUAL_KERNEL_PROFILE_PASS')
                for bad_status, bad_mounts in ((status.replace('0000\n', '0001\n'), mounts),
                    (status.replace('\t1\n', '\t0\n'), mounts),
                    (status, mounts.replace('ro,', 'rw,'))):
                    with self.assertRaises(QualificationError):
                        kernel_profile(root, status=bad_status, mounts=bad_mounts)
                (root/'memory.swap.max').write_text('1024')
                with self.assertRaises(QualificationError):
                    kernel_profile(root, status=status, mounts=mounts)

    def test_no_network_before_exact_host_actual_container_admission(self):
        value = dict(profile_pass=True, container_id='1'*64,
            registration_sha256='a'*64, source_zip_sha256='b'*64)
        args = dict(registration_sha256='a'*64, source_zip_sha256='b'*64,
            hostname='1'*12)
        validate_host_admission(value, **args)
        for key, bad in (('profile_pass', False), ('container_id', '2'*64),
            ('registration_sha256', 'c'*64), ('source_zip_sha256', 'c'*64)):
            with self.subTest(field=key), self.assertRaises(QualificationError):
                validate_host_admission(value | {key: bad}, **args)


if __name__ == '__main__':
    unittest.main()
