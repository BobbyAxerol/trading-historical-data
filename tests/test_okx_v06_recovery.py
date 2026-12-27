"""Tiny offline third-start authority/cost/integrity fixtures, never Docker."""
import copy
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools import okx_v06_contract as c
from tools import okx_v06_recovery_contract as grant
from tools import run_okx_venue_v06_20261114 as launch
from tools.okx_v06_worker import control_path, validate_registration
from tools.recover_okx_v06_20261114 import retained_checkpoint_check
from tests.test_okx_v06_retry import evidence
from tests.test_okx_v06_worker import registration


def stopped():
    reg, result = evidence()
    reg.update(capture_start_number=2, prior_attempt_cpu_debit=17,
        prior_attempt_read_debit=75059881, prep_cpu_debit=660, prep_read_debit=320*c.MIB)
    result.update(capture_start_number=2, failure=dict(type='QualificationError',
        code='V06_TRANSPORT_STOP_V06_SOURCE_ERROR_RETRIES_EXHAUSTED'))
    result['budget'].update(attempts=3950, response_bytes=101202338)
    result['final_observed_resources'].update(kernel_cpu_seconds=283.933373,
        process_cpu_seconds=283.930876, process_io=dict(rchar=1468774804))
    return reg, result


def third():
    reg, result = stopped()
    value = registration() | reg | grant.carry_costs(reg, result, now=c.STARTED+7200)
    return value


class RecoveryTests(unittest.TestCase):
    def test_third_requires_distinct_optin_and_cannot_reopen_old_starts(self):
        self.assertEqual(control_path('/private', '3', settled_recovery=True),
            Path('/private/attempt-3'))
        for attempt in ('3', '4', '03', '../attempt-2'):
            with self.subTest(attempt=attempt), self.assertRaises(QualificationError):
                control_path('/private', attempt)
        with self.assertRaises(QualificationError):
            control_path('/private', '4', settled_recovery=True)
        validate_registration(third(), now=c.STARTED+7200, attempt=3)

    def test_exact_unchanged_clock_and_cumulative_charges(self):
        reg = third()
        self.assertEqual(reg['prep_cpu_debit']+reg['prior_attempt_cpu_debit'], 1141)
        self.assertEqual(reg['prior_attempt_read_debit'], 1543834685)
        self.assertEqual(reg['prep_read_debit'], 320*c.MIB+2*c.GIB)
        self.assertEqual(reg['deadline_epoch'], c.DEADLINE)
        self.assertEqual(reg['caps'], c.CAPS)
        self.assertEqual(reg['max_capture_starts'], 3)

    def test_missing_or_changed_grant_and_fourth_start_fail(self):
        for key, value in (('approved_recovery_proposal_sha256', 'a'*64),
                ('predecessor_registration_sha256', 'b'*64),
                ('predecessor_result_sha256', 'c'*64),
                ('retained_transport_budget_sha256', 'd'*64),
                ('settled_recovery_policy', None), ('prep_cpu_debit', 660),
                ('prior_attempt_cpu_debit', 0), ('prep_read_debit', 320*c.MIB),
                ('prior_attempt_read_debit', 75059881), ('max_capture_starts', 4),
                ('deadline_epoch', c.DEADLINE+1)):
            with self.subTest(key=key), self.assertRaises(QualificationError):
                validate_registration(third() | {key:value}, now=c.STARTED+7200, attempt=3)
        with self.assertRaises(QualificationError):
            validate_registration(third(), now=c.STARTED+7200, attempt=4)

    def test_other_errors_or_unsettled_transport_stop(self):
        reg, result = stopped()
        for key, value in (('failure', dict(type='QualificationError', code='SCHEMA_DRIFT')),
                ('source_zip_sha256', '9'*64), ('canonical_writes', 1)):
            with self.subTest(key=key), self.assertRaises(QualificationError):
                grant.carry_costs(reg, result | {key:value}, now=c.STARTED+7200)
        for key, value in (('pending', {}), ('delivery', {}), ('reserved_bytes', 1),
                ('attempts', 0), ('response_bytes', 0)):
            bad = copy.deepcopy(result)
            bad['budget'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                grant.carry_costs(reg, bad, now=c.STARTED+7200)
        for key, value in (('capture_start_number', 3), ('deadline_epoch', c.DEADLINE+1)):
            with self.assertRaises(QualificationError):
                grant.carry_costs(reg | {key:value}, result, now=c.STARTED+7200)

    def test_existing_command_cannot_start_third_without_new_flag(self):
        with self.assertRaises(QualificationError):
            launch.command('a'*64, attempt=3)
        with self.assertRaises(QualificationError):
            launch.command('a'*64, attempt=4, settled_recovery=True)
        with self.assertRaises(QualificationError):
            launch.command('a'*64, attempt=2, settled_recovery=True)
        argv = launch.command('a'*64, control=Path('/private/attempt-3'), name='fixture',
            attempt=3, settled_recovery=True)
        self.assertIn('PRIMUS_HMD_V06_ATTEMPT=3', argv)
        self.assertIn('PRIMUS_HMD_V06_SETTLED_RECOVERY=approved', argv)
        for flag, value in (('--cpus', '0.5'), ('--memory', '1g'),
                ('--memory-swap', '1g'), ('--pull', 'never'), ('--restart', 'no')):
            self.assertEqual(argv[argv.index(flag)+1], value)

    def test_prefix_hash_probe_reuses_without_mutation_and_stops_at_cap(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for kind in ('minute', 'metrics'):
                base = root/'capture'/kind
                base.mkdir(parents=True)
                member = base/('a'*64)/'page-000000.json'
                member.parent.mkdir()
                member.write_bytes(b'raw')
                with sqlite3.connect(base/'journal.sqlite') as db:
                    db.execute('CREATE TABLE pages(raw_path,raw_sha,part_path,part_sha,written)')
                    db.execute('INSERT INTO pages VALUES(?,?,?,?,?)',
                        (str(member.relative_to(base)), hashlib.sha256(b'raw').hexdigest(),None,None,1))
            initial = member.stat()
            proof = retained_checkpoint_check(root)
            self.assertEqual(proof['pages'], 2)
            self.assertEqual(proof['retained_written_rows'], 2)
            self.assertEqual(member.stat().st_mtime_ns, initial.st_mtime_ns)
            self.assertFalse(proof['full_acceptance'])
            with self.assertRaises(QualificationError):
                retained_checkpoint_check(root, cap=1)
            member.write_bytes(b'bad')
            with self.assertRaises(QualificationError):
                retained_checkpoint_check(root)


if __name__ == '__main__':
    unittest.main()
