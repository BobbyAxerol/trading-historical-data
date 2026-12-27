import copy
import unittest
from tools.hmd_checkpoint50_recovery_20261111 import (
    DEADLINE, LEDGER_SHA, resume_config, validate_checkpoint,
)


class Checkpoint50Tests(unittest.TestCase):
    def setUp(self):
        self.ledger = dict(status='STOPPED', attempts=28, completed={str(i): {} for i in range(50)},
            packet_sha256='7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511',
            cpu_seconds=56740.324164, wall_seconds=49874.421222493984, expanded_bytes=174777448448)
        self.receipt = dict(attempt=28, success=False, expanded_bytes=174777448448,
                            error='CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD')

    def test_exact_checkpoint(self):
        validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_expired_deadline(self):
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE)

    def test_not_a_generic_crash_retry(self):
        self.receipt['error'] = 'OOM'
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_running_refused(self):
        self.ledger['status'] = 'RUNNING'
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_lost_day_refused(self):
        self.ledger['completed'].pop('49')
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_different_attempt_refused(self):
        self.ledger['attempts'] = 27
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_reset_spend_refused(self):
        for field in ('cpu_seconds', 'wall_seconds', 'expanded_bytes'):
            with self.subTest(field=field):
                bad = copy.deepcopy(self.ledger)
                bad[field] = 0
                with self.assertRaises(RuntimeError):
                    validate_checkpoint(bad, self.receipt, DEADLINE-1)

    def test_source_packet_change_refused(self):
        self.ledger['packet_sha256'] = 'other'
        with self.assertRaises(RuntimeError):
            validate_checkpoint(self.ledger, self.receipt, DEADLINE-1)

    def test_only_checkpoint_config_field_changes(self):
        old = dict(resume_ledger_sha256='old', pins={'a': 'b'}, controller_sha256='same', grant_sha256='same')
        expected = copy.deepcopy(old)
        expected['resume_ledger_sha256'] = LEDGER_SHA
        self.assertEqual(resume_config(old, LEDGER_SHA), expected)
        self.assertEqual(old['resume_ledger_sha256'], 'old')
        with self.assertRaises(RuntimeError):
            resume_config(old, 'unreviewed')


if __name__ == '__main__':
    unittest.main()
