import unittest
from collectors.okx.liquidity_pilot.operations import assess


class OperationsTests(unittest.TestCase):
    def assess(self,**changes):
        progress=dict(updated_at='1970-01-01T00:00:01+00:00',status='RUNNING',
            requests={'rfq':1},network_charged=100,remaining_unmaterialized=0,
            started_at_ms=0,history_deadline_ms=10000,live_deadline_ms=20000)
        progress.update(changes)
        return assess(progress,now_ms=1000,original_started_ms=0,history_seconds=10,live_seconds=20,
            request_caps={'rfq':10},network_cap=1000,output_cap=100*1024**2,actual_output_bytes=100)

    def test_healthy_is_not_process_liveness_or_daemon_approval(self):
        result=self.assess()
        self.assertEqual(result['status'],'PASS_FINITE_PILOT_HEARTBEAT')
        self.assertEqual(result['requests_remaining'],{'rfq':9})
        self.assertFalse(result['permanent_updater'])
        self.assertIn('INDEPENDENT',result['process_liveness'])

    def test_stale_stopped_budget_and_deadline_drift_block(self):
        for changes in ({'updated_at':'1970-01-01T00:10:00+00:00'}, {'status':'STOPPED_RETAINED'},
                {'requests':{'rfq':11}}, {'network_charged':1001}, {'started_at_ms':1},
                {'history_deadline_ms':10001}):
            with self.subTest(changes=changes):self.assertEqual(self.assess(**changes)['status'],'BLOCKED')

    def test_history_deadline_does_not_invent_live_authority(self):
        p=dict(updated_at='1970-01-01T00:00:12+00:00',status='RUNNING',requests={},network_charged=0,
               remaining_unmaterialized=5)
        r=assess(p,now_ms=12000,original_started_ms=0,history_seconds=10,live_seconds=20,
            request_caps={'rfq':10},network_cap=1000,output_cap=100*1024**2,actual_output_bytes=0)
        self.assertEqual(r['history_status'],'DEADLINE_REACHED_CHECKPOINT_RETAINED')
        self.assertFalse(r['permanent_updater']);self.assertEqual(r['pending_rows'],5)


if __name__=='__main__':unittest.main()
