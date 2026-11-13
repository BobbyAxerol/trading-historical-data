import unittest
import json
from pathlib import Path
import tempfile
from tools.check_okx_venue_v02 import disposition,recovery_status,recovery_history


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

    def test_r2_selected_without_hiding_consumed_predecessor(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for name in ('recovery-r','recovery-r2','recovery-r3'):
                path=root/name;path.mkdir()
                (path/'registration.json').write_text(json.dumps(dict(deadline_epoch=20,source_zip_sha256='a'*64)))
            (root/'recovery-r/result.json').write_text(json.dumps(dict(status='V02R_STOPPED_RETAIN_ALL')))
            (root/'recovery-r2/heartbeat.json').write_text(json.dumps(dict(at_epoch=9)))
            (root/'recovery-r2/pending-recovered.json').write_text(json.dumps(dict(new_get=0,attempts=384)))
            history=recovery_history(root,10)
            self.assertEqual([s['generation'] for s in history],['recovery-r','recovery-r2'])
            self.assertEqual(history[0]['status'],'V02R_STOPPED_RETAIN_ALL')
            self.assertEqual(history[-1]['status'],'FRESH_HEARTBEAT_NOT_FULL_ACCEPTANCE')
            self.assertEqual(history[-1]['pending_recovered']['new_get'],0)

    def test_unknown_generation_is_not_a_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):recovery_status(Path(tmp),10,'../escape')


if __name__=='__main__':unittest.main()
