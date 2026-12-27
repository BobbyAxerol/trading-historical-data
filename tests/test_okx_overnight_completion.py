"""Actual transport-summary/receipt regression; no runtime, HTTP or payload IO."""
import json
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_transport import ArchiveDownloads
from tools.okx_overnight.b1_worker import completion_result


class CompletionTests(unittest.TestCase):
    def setUp(self):
        # Exercise the real summary implementation, not a hand-written substitute.
        ledger = object.__new__(ArchiveDownloads)
        ledger.db = sqlite3.connect(':memory:')
        self.addCleanup(ledger.db.close)
        ledger.db.executescript('''
            CREATE TABLE attempts(reserved INTEGER, actual INTEGER);
            CREATE TABLE tasks(state TEXT);
            INSERT INTO attempts VALUES(1234, 1234), (256, NULL);
        ''')
        ledger.db.executemany('INSERT INTO tasks VALUES(?)', [('CAPTURED',)] * 248)
        self.summary = ledger.summary()
        self.facts = dict(status='N01-B2_ALL248_PRIVATE_REQUIRES_ACTUAL_CLEAN_EXIT',
            files=[dict(logical_file_key=str(i)) for i in range(248)],
            total_cpu_seconds_charged=42930.825247, read_bytes_charged=97859068542,
            all_output_bytes=25584058368, a1_executed=False,
            later_n_deadline_extended=False, manifest_unchanged=True)

    def test_actual_summary_reproduces_old_duplicate_keyword_failure(self):
        with self.assertRaisesRegex(TypeError, 'multiple values for keyword'):
            dict(**self.summary, raw_deleted=0, consumer_released=False,
                prior_budgets_reset=False)

    def test_complete_private_receipt_keeps_every_cost_and_transport_flag(self):
        before = dict(self.summary)
        result = completion_result(self.summary, **self.facts)
        self.assertEqual(self.summary, before)
        self.assertEqual(result, dict(before, **self.facts))
        self.assertEqual(json.loads(json.dumps(result)), result)
        self.assertEqual(result['http_attempts'], 2)
        self.assertEqual(result['response_charged_bytes'], 1490)
        self.assertEqual(result['unknown_response_attempts'], 1)
        self.assertEqual(result['raw_deleted'], 0)
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['prior_budgets_reset'])
        self.assertFalse(result['a1_executed'])
        self.assertNotIn('actual_exit_code', result)
        self.assertNotIn('acceptance_pass', result)

    def test_new_field_collision_never_silently_overwrites_transport_costs(self):
        for key in self.summary:
            with self.subTest(key=key), self.assertRaisesRegex(
                    QualificationError, 'FIELD_COLLISION'):
                completion_result(self.summary, **dict(self.facts, **{key: 0}))

    def test_nonprivate_transport_flags_cannot_be_relabelled(self):
        for key, value in [('raw_deleted', 1), ('consumer_released', True),
                ('prior_budgets_reset', True)]:
            with self.subTest(key=key), self.assertRaisesRegex(
                    QualificationError, 'PRIVATE_TRANSPORT'):
                completion_result(dict(self.summary, **{key: value}), **self.facts)

    def test_incomplete_capture_or_reference_count_is_rejected(self):
        for count in (247, 249):
            with self.subTest(count=count), self.assertRaisesRegex(
                    QualificationError, 'EXACT248'):
                completion_result(dict(self.summary, captured_files=count), **self.facts)
        with self.assertRaisesRegex(QualificationError, 'EXACT248'):
            completion_result(self.summary, **dict(self.facts, files=self.facts['files'][:-1]))


if __name__ == '__main__':
    unittest.main()
