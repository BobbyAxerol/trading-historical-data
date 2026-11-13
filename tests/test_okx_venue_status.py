import unittest
import json
from pathlib import Path
import tempfile
from tools.check_okx_venue_v02 import disposition,recovery_status


class StatusTests(unittest.TestCase):
    def test_missing_heartbeat_never_implies_running(self):
        self.assertEqual(disposition(heartbeat=None,result=None,now=10),'NO_HEARTBEAT_NOT_PROOF_OF_RUNNING')

    def test_fresh_is_not_acceptance(self):
        self.assertEqual(disposition(heartbeat=dict(at_epoch=9),result=None,now=10),'FRESH_HEARTBEAT_NOT_FULL_ACCEPTANCE')

    def test_stale_and_future_clock(self):
        for stamp in (1,30):
            self.assertEqual(disposition(heartbeat=dict(at_epoch=stamp),result=None,now=20),'STALE_HEARTBEAT_CHECK_CONTAINER')

    def test_terminal_result_precedes_heartbeat(self):
        self.assertEqual(disposition(heartbeat=dict(at_epoch=9),result=dict(status='STOPPED'),now=10),'STOPPED')

    def test_unregistered_recovery_is_not_running(self):
        with tempfile.TemporaryDirectory() as tmp:self.assertIsNone(recovery_status(Path(tmp),10))

    def test_recovery_keeps_old_status_separate_and_terminal_wins(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);recovery=root/'recovery-r';recovery.mkdir()
            (recovery/'registration.json').write_text(json.dumps(dict(deadline_epoch=20,source_zip_sha256='a'*64)))
            (recovery/'heartbeat.json').write_text(json.dumps(dict(at_epoch=9)))
            self.assertEqual(recovery_status(root,10)['status'],'FRESH_HEARTBEAT_NOT_FULL_ACCEPTANCE')
            (recovery/'result.json').write_text(json.dumps(dict(status='V02R_STOPPED_RETAIN_ALL')))
            self.assertEqual(recovery_status(root,10)['status'],'V02R_STOPPED_RETAIN_ALL')


if __name__=='__main__':unittest.main()
