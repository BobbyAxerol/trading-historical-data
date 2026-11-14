"""Finite V06 retry qualification/cost fixtures; no network or runtime writes."""
import copy
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools import okx_v06_contract as c
from tools.retry_okx_v06_20261114 import carry_costs, retained_checkpoint_check


def evidence():
    reg = dict(caps=dict(c.CAPS), capture_start_number=1, max_capture_starts=2,
        started_epoch=c.STARTED, deadline_epoch=c.DEADLINE, prep_cpu_debit=600,
        prep_read_debit=256*c.MIB, source_zip_sha256='a'*64,
        plan_sha256='b'*64, authority_sha256='c'*64)
    result = dict(failure=dict(type='ValueError', code='sleep length must be non-negative'),
        status='V06_STOPPED_RETAIN_ALL_NOT_RELEASED', source_zip_sha256='a'*64,
        plan_sha256='b'*64, authority_sha256='c'*64, deadline_epoch=c.DEADLINE,
        canonical_writes=0, raw_deleted=0, consumer_released=False,
        budget=dict(pending=None, delivery=None, reserved_bytes=0,
            authority_sha256='c'*64, attempts=353),
        final_observed_resources=dict(kernel_cpu_seconds=16.673349,
            process_cpu_seconds=16.67, process_io=dict(rchar=75059881)))
    return reg, result


class RetryTests(unittest.TestCase):
    def test_retained_parts_are_verified_without_changing_checkpoint(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for kind in ('minute','metrics'):
                base=root/'capture'/kind;base.mkdir(parents=True)
                with sqlite3.connect(base/'journal.sqlite') as db:
                    db.execute('CREATE TABLE pages(raw_path,raw_sha,part_path,part_sha,written)')
                    relative='a'*64+'/page-000000.json'
                    member=base/relative;member.parent.mkdir();member.write_bytes(b'raw')
                    db.execute('INSERT INTO pages VALUES(?,?,?,?,?)',
                        (relative,hashlib.sha256(b'raw').hexdigest(),None,None,1))
            result=retained_checkpoint_check(root)
            self.assertEqual(result['pages'],2)
            self.assertEqual(result['retained_written_rows'],2)
            member.write_bytes(b'corrupt')
            with self.assertRaises(QualificationError):
                retained_checkpoint_check(root)

    def test_retains_actual_prior_costs_and_charges_retry_prep(self):
        reg, result = evidence()
        value = carry_costs(reg, result, now=c.STARTED+3000)
        self.assertEqual(value['prior_attempt_cpu_debit'], 17)
        self.assertEqual(value['prior_attempt_read_debit'], 75059881)
        self.assertEqual(value['prep_cpu_debit'], 660)
        self.assertEqual(value['prep_read_debit'], 320*c.MIB)
        self.assertEqual(value['capture_start_number'], 2)
        self.assertEqual(reg['deadline_epoch'], c.DEADLINE)
        self.assertEqual(result['budget']['attempts'], 353)

    def test_only_allowlisted_failure_and_unchanged_inputs(self):
        reg, result = evidence()
        for key, bad in (('failure',dict(type='QualificationError',code='SCHEMA_DRIFT')),
            ('plan_sha256','d'*64), ('deadline_epoch',c.DEADLINE+1),
            ('canonical_writes',1), ('raw_deleted',1), ('consumer_released',True)):
            with self.subTest(key=key), self.assertRaises(QualificationError):
                carry_costs(reg, result | {key:bad}, now=c.STARTED+3000)

    def test_no_third_start_no_deadline_extension_or_budget_reset(self):
        reg, result = evidence()
        for key, bad in (('capture_start_number',2), ('max_capture_starts',3),
            ('deadline_epoch',c.DEADLINE+1), ('caps',dict(c.CAPS,attempts=150001))):
            with self.subTest(key=key), self.assertRaises(QualificationError):
                carry_costs(reg | {key:bad}, result, now=c.STARTED+3000)
        with self.assertRaises(QualificationError):
            carry_costs(reg,result,now=c.DEADLINE)

    def test_unknown_http_reservation_not_refunded_or_retried(self):
        reg, result = evidence()
        for key, bad in (('pending',{'attempt':354}), ('delivery',{'sha256':'f'*64}),
            ('reserved_bytes',1)):
            trial=copy.deepcopy(result);trial['budget'][key]=bad
            with self.subTest(key=key), self.assertRaises(QualificationError):
                carry_costs(reg,trial,now=c.STARTED+3000)


if __name__ == '__main__':
    unittest.main()
