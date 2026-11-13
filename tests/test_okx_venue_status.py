import unittest
from tools.check_okx_venue_v02 import disposition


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


if __name__=='__main__':unittest.main()
