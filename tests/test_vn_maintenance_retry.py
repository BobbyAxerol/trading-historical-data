import contextlib
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

from collectors import data_health_maintenance as maintenance
from collectors import vn_maintenance_recovery as recovery


class RecoveryTests(unittest.TestCase):
    def grant(self):
        return dict(deadline_epoch=time.time()+900, end='2026-11-21',
                    done={'AAA':'written'}, failed_symbols=['BID'], request_limit=100)

    def test_pending_only_failed_same_day(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(recovery, 'ROOT', Path(tmp)), patch.object(recovery, 'STATE', Path(tmp)/'state'):
            (Path(tmp)/'authority.json').write_text(json.dumps(self.grant()))
            self.assertTrue(recovery.pending(dict(status='requires_repair', requested_end='2026-11-21'), '2026-11-21'))
            self.assertFalse(recovery.pending(dict(status='pass', requested_end='2026-11-21'), '2026-11-21'))
            self.assertFalse(recovery.pending(dict(status='requires_repair', requested_end='2026-11-20'), '2026-11-21'))

    def test_claim_prevents_second_cycle(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(recovery, 'ROOT', Path(tmp)), patch.object(recovery, 'STATE', Path(tmp)/'state'):
            (Path(tmp)/'authority.json').write_text(json.dumps(self.grant()))
            (Path(tmp)/'state').mkdir()
            (Path(tmp)/'state/claimed.json').write_text('{}')
            self.assertFalse(recovery.pending(dict(status='requires_repair', requested_end='2026-11-21'), '2026-11-21'))
            with self.assertRaises(FileExistsError):
                recovery.run(MagicMock(), MagicMock(), MagicMock())

    def test_runtime_state_never_uses_read_only_releases(self):
        self.assertEqual(str(recovery.STATE), '/app/state/maintenance/vn_m1_20261121')
        self.assertNotEqual(recovery.STATE, recovery.ROOT)

    def test_completed_prefix_is_preserved(self):
        guard = recovery.Guard(self.grant())
        guard.symbol('BID', {'AAA':'written'})
        self.assertEqual(guard.current, 'BID')
        with self.assertRaises(recovery.RecoveryLimit):
            guard.symbol('BID', {'AAA':'different'})

    def test_out_of_scope_symbol_denied(self):
        guard = recovery.Guard(self.grant())
        for symbol in ('AAA','ETH','VCB'):
            with self.assertRaises(recovery.RecoveryLimit):
                guard.symbol(symbol, {'AAA':'written'})

    def test_deadline_denied(self):
        grant = self.grant(); grant['deadline_epoch'] = time.time()-1
        with self.assertRaises(recovery.RecoveryLimit):
            recovery.Guard(grant).check()

    def test_cpu_cap_denied(self):
        guard = recovery.Guard(self.grant())
        with patch.object(recovery, 'counters', return_value=dict(cpu=guard.start['cpu']+440,read=0,output=0)):
            with self.assertRaises(recovery.RecoveryLimit): guard.check()

    def request(self):
        req = MagicMock(method='POST', url='https://trading.vietcap.com.vn/api/chart/OHLCChart/gap-chart')
        req.body=json.dumps(dict(symbols=['BID'],timeFrame='ONE_DAY')).encode()
        return req

    def test_attempt_debited_before_transport(self):
        guard=recovery.Guard(self.grant());guard.current='BID'
        original=MagicMock(side_effect=ConnectionError('fixture'))
        with self.assertRaises(ConnectionError): guard.send(original,None,self.request())
        self.assertEqual(guard.attempts,1)

    def test_network_outside_source_denied(self):
        guard=recovery.Guard(self.grant());guard.current='BID'
        req=self.request();req.url='https://other.example/'
        original=MagicMock()
        with self.assertRaises(recovery.RecoveryLimit):guard.send(original,None,req)
        original.assert_not_called()

    def test_request_cap_denied(self):
        guard=recovery.Guard(self.grant());guard.current='BID';guard.attempts=100
        with self.assertRaises(recovery.RecoveryLimit):guard.send(MagicMock(),None,self.request())

    def test_response_size_bounded(self):
        guard=recovery.Guard(self.grant());guard.current='BID'
        response=MagicMock();response.iter_content.return_value=[b'x'*65536]*17
        with self.assertRaises(recovery.RecoveryLimit):guard.send(MagicMock(return_value=response),None,self.request())
        response.close.assert_called_once()

    def test_failed_result_is_not_published_or_healed(self):
        evidence=MagicMock();evidence.read.return_value={'status':'requires_repair','requested_end':'2026-11-21'}
        heartbeat=MagicMock()
        with patch.object(maintenance,'setup_logging'),patch.object(maintenance,'Heartbeat',return_value=heartbeat), \
             patch.object(maintenance,'JsonState',return_value=evidence), \
             patch.object(maintenance,'maintenance_lock',return_value=contextlib.nullcontext()), \
             patch.object(maintenance.recovery,'pending',return_value=True), \
             patch.object(maintenance.recovery,'run',return_value={'status':'requires_repair'}), \
             patch.object(maintenance,'publish_references') as publish, \
             patch.object(maintenance,'sleep_with_heartbeat',side_effect=StopIteration), \
             patch('collectors.vn_daily._effective_end_date',return_value='2026-11-21'), \
             patch.dict('os.environ',{'PRIMUS_HMD_MAINTENANCE_VN_DAILY_LIVE_APPROVED':'approved'}), \
             patch('sys.argv',['maintenance','--job','vn_daily','--mode','live']):
            with self.assertRaises(StopIteration):maintenance.main()
        publish.assert_not_called()
        self.assertEqual(heartbeat.beat.call_args.kwargs['status'],'error')

    def test_success_retains_real_result_and_no_publication(self):
        evidence=MagicMock();evidence.read.return_value={'status':'requires_repair','requested_end':'2026-11-21'}
        heartbeat=MagicMock()
        with patch.object(maintenance,'setup_logging'),patch.object(maintenance,'Heartbeat',return_value=heartbeat), \
             patch.object(maintenance,'JsonState',return_value=evidence), \
             patch.object(maintenance,'maintenance_lock',return_value=contextlib.nullcontext()), \
             patch.object(maintenance.recovery,'pending',return_value=True), \
             patch.object(maintenance.recovery,'run',return_value={'status':'pass','completed_symbols':398}), \
             patch.object(maintenance,'publish_references') as publish, \
             patch.object(maintenance,'sleep_with_heartbeat',side_effect=StopIteration), \
             patch('collectors.vn_daily._effective_end_date',return_value='2026-11-21'), \
             patch.dict('os.environ',{'PRIMUS_HMD_MAINTENANCE_VN_DAILY_LIVE_APPROVED':'approved'}), \
             patch('sys.argv',['maintenance','--job','vn_daily','--mode','live']):
            with self.assertRaises(StopIteration):maintenance.main()
        publish.assert_not_called()
        self.assertEqual(evidence.write.call_args.args[0]['completed_symbols'],398)
        self.assertEqual(heartbeat.beat.call_args.kwargs['status'],'ok')


if __name__ == '__main__':
    unittest.main()
