"""Tiny stdlib status fixtures, no host process/IO/API or lifecycle changes."""
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.check_okx_background_20261114 import (Metadata, read_pressure,
    summarize_worker)

CID = 'a'*64


def actual(*, running=True, exit_code=0):
    return dict(Id=CID, RestartCount=0, State=dict(Running=running,
        Status='running' if running else 'exited', ExitCode=exit_code,
        OOMKilled=False, Error='', StartedAt='actual-start', FinishedAt=''))


def summarize(document=None, **kwargs):
    return summarize_worker(launch=dict(container_id=CID),
        actual=actual() if document is None else document,
        progress=kwargs.pop('progress',dict(at_epoch=1000,stage='CROSS_FILE_EXACT_RECONCILIATION')),
        terminal=kwargs.pop('terminal',None), now=1001, pass_status='EXPECTED_PASS', **kwargs)


class BackgroundStatusTests(unittest.TestCase):
    def test_real_running_worker_not_inferred_slot_wait_no_child_required(self):
        value = summarize()
        self.assertEqual(value['status'], 'RUNNING_EXACT_WORKER')
        self.assertIsNone(value['exit_code'])
        self.assertFalse(value['data_accepted'])
        self.assertFalse(value['restart_authorized'])

    def test_different_container_identity_stops(self):
        with self.assertRaises(QualificationError): summarize(actual() | dict(Id='b'*64))

    def test_stale_missing_or_future_progress_never_silent_running_pass(self):
        for progress in (None,dict(at_epoch=800),dict(at_epoch=2000)):
            with self.subTest(progress=progress):
                self.assertEqual(summarize(progress=progress)['status'], 'RUNNING_WITH_WARNINGS')

    def test_iso_progress_requires_timezone(self):
        value = summarize(progress=dict(updated_at='1970-01-01T00:16:40+00:00'))
        self.assertEqual(value['progress_age_seconds'], 1)
        with self.assertRaises(QualificationError):
            summarize(progress=dict(updated_at='1970-01-01T00:16:40'))

    def test_exit0_without_final_report_not_completion_or_publication(self):
        stopped = actual(running=False)
        self.assertEqual(summarize(stopped)['status'], 'STOPPED_RETAINED_REVIEW_REQUIRED')
        value = summarize(stopped,terminal=dict(status='EXPECTED_PASS'))
        self.assertEqual(value['status'], 'CLEAN_EXIT_REPORTED_NOT_PUBLISHED')
        self.assertFalse(value['consumer_released'])
        self.assertFalse(value['publication_authorized'])

    def test_oom_restart_nonzero_or_reported_error_retained(self):
        for key,value in (('OOMKilled',True),('ExitCode',1),('Error','runtime-failed')):
            changed = actual(running=False);changed['State'][key]=value
            self.assertEqual(summarize(changed,terminal=dict(status='EXPECTED_PASS'))['status'],
                'STOPPED_RETAINED_REVIEW_REQUIRED')
        changed = actual(running=False);changed['RestartCount']=1
        self.assertIn('ACTUAL_RESTARTS',summarize(changed)['issues'])
        self.assertIn('REPORTED_FAILURE',summarize(actual(running=False),
            terminal=dict(status='EXPECTED_PASS',failure=dict(code='ERROR')))['issues'])

    def test_report_does_not_replace_real_running_exit(self):
        value = summarize(terminal=dict(status='EXPECTED_PASS'))
        self.assertEqual(value['status'],'RUNNING_WITH_WARNINGS')
        self.assertTrue(value['running'])

    def test_read_cap_pressure_never_resets_or_expands_budget(self):
        for count,status in ((89,'WITHIN_CAP'),(90,'NEAR_CAP'),(100,'AT_OR_OVER_CAP')):
            value = read_pressure(observed=count,cap=100)
            self.assertEqual(value['status'],status)
            self.assertFalse(value['quota_changed'])
            self.assertFalse(value['cumulative_costs_reset'])
        for count in (-1,1.0,True):
            with self.assertRaises(QualificationError): read_pressure(observed=count,cap=100)

    def test_only_bounded_physical_metadata_no_payload_discovery(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);reader=Metadata(cap=2)
            self.assertIsNone(reader.json(root/'missing.json'))
            path=root/'receipt.json';path.write_bytes(b'{}')
            self.assertEqual(reader.json(path),{})
            with self.assertRaises(QualificationError):reader.json(path)
            link=root/'link.json';link.symlink_to(path)
            with self.assertRaises(QualificationError):Metadata().json(link)


if __name__ == '__main__':
    unittest.main()
