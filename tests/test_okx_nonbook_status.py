from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import okx_nonbook_t1_status as status


class StatusTests(unittest.TestCase):
    def test_new_registration_does_not_inherit_old_failure_or_fake_live_proof(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            def write(name,value):(root/name).write_text(json.dumps(value))
            write('registration.json',dict(deadline_epoch=1000,tasks=[]))
            write('capture-failure.json',dict(status='OLD_CAPTURE_STOPPED'))
            write('recovery-r1-registration.json',dict(status='OWNER_APPROVED_ONE_RETRY_T1_R1',
                deadline_epoch=2000,original_deadline_epoch=1000))
            for final,expected in ((None,'REGISTERED_NOT_PROVEN_RUNNING'),
                                   ('recovery-r1-progress.json','RUNNING_FINITE_T1_R1'),
                                   ('recovery-r1-failure.json','NEW_CAPTURE_STOPPED')):
                if final:write(final,dict(status=expected))
                stream=io.StringIO()
                with patch.object(status,'ROOT',root),redirect_stdout(stream):status.main()
                result=json.loads(stream.getvalue())
                self.assertEqual(result['status'],expected)
                self.assertEqual(result['attempt'],'recovery-r1')
                self.assertTrue(result['progress_is_not_live_container_proof'])
                self.assertNotEqual(result['original_deadline_vn'],result['effective_deadline_vn'])

    def test_r2_takes_precedence_over_consumed_r1_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for name,value in {
                'registration.json':dict(deadline_epoch=1000,tasks=[]),
                'recovery-r1-registration.json':dict(deadline_epoch=2000),
                'recovery-r1-failure.json':dict(status='OLD_R1_FAILED'),
                'recovery-r2-registration.json':dict(deadline_epoch=2000),
                'recovery-r2-progress.json':dict(status='PAUSED_MONITOR_T1_R2')}.items():
                (root/name).write_text(json.dumps(value))
            stream=io.StringIO()
            with patch.object(status,'ROOT',root),redirect_stdout(stream):status.main()
            result=json.loads(stream.getvalue())
            self.assertEqual(result['attempt'],'recovery-r2');self.assertEqual(result['status'],'PAUSED_MONITOR_T1_R2')
            self.assertIsNone(result['failure']);self.assertTrue(result['progress_is_not_live_container_proof'])


if __name__=='__main__':unittest.main()
