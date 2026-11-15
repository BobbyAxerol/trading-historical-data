"""Tiny pre-native guards only; no original payload, Arrow or DuckDB import."""
import sys
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_batched_pipeline import build


class PipelineGuardTests(unittest.TestCase):
    def test_invalid_caps_refuse_before_native_import_or_output_creation(self):
        for key,value in (('read_cap',0),('temp_cap',True),('index_cap',257*1024**2),
                          ('payload_cap',1),('prepared_exact','yes'),('max_parts',0)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                build([], '/this-test-must-never-create-output', prefix='r',guard=lambda:None,**{key:value})
        self.assertNotIn('duckdb',sys.modules);self.assertNotIn('pyarrow',sys.modules)

    def test_measurement_requires_exact_whole_parts_and_forbids_recovery(self):
        for selected in (set(), [('a','b')], {('a','b',0)}, {('a',str(i)) for i in range(17)}):
            with self.subTest(selected=selected),self.assertRaises(QualificationError):
                build([], '/unused',prefix='r',guard=lambda:None,measurement_parts=selected)
        with self.assertRaisesRegex(QualificationError,'RECOVERY_NOT_MEASUREMENT'):
            build([], '/unused',prefix='r',guard=lambda:None,
                measurement_parts={('a','b')},recovery=object())

    def test_public_relative_prefix_and_fresh_target_guard_precede_native(self):
        for prefix in ('','.', '..', '/outside', 'a/../b', 'a\\b'):
            with self.subTest(prefix=prefix),self.assertRaises(QualificationError):
                build([], '/unused',prefix=prefix,guard=lambda:None)
        with self.assertRaisesRegex(QualificationError,'NEW_PHYSICAL_SHADOW'):
            build([], '/srv/primus/src/historical-market-data',prefix='r',guard=lambda:None)
