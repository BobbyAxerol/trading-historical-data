"""Finite synthetic N204 contract fixtures, no runtime or real network."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.venue_bars import RATIO_FIELDS
from tools.okx_overnight.n04_budget import DailyLedger, DAY, read_status
from tools.okx_overnight.n04_wire import validate
from tools.okx_overnight import night_n2_incremental as inc


class IncrementalTests(unittest.TestCase):
    def test_withdrawn_native_entrypoints_refuse_before_any_runtime_or_slot(self):
        with patch.object(inc,'normal_slot') as slot,patch.object(inc.os,'umask') as umask:
            for entry in (inc.main,inc.prepare):
                with self.assertRaisesRegex(Exception,'WITHDRAWN_EXECUTION_PROFILE_NOT_QUALIFIED'):
                    entry()
            slot.assert_not_called();umask.assert_not_called()

    def test_oldest_first_overlap_and_no_jump_to_now(self):
        start,end=inc.window(600000,step=60000,count=300,now_ms=100*DAY)
        self.assertEqual((start,end),(360000,18360000))
        self.assertLess(end,100*DAY-120000)
        self.assertEqual(inc.window(600000,step=300000,count=100,now_ms=100*DAY),(600000,30600000))

    def test_closed_lag_and_invalid_frontier(self):
        self.assertEqual(inc.window(600000,step=60000,count=300,now_ms=850000),(360000,720000))
        for last,step,count,now in ((1,60000,300,DAY),(600000,60000,301,DAY),
                (600000,300000,101,DAY),(600000,60000,300,660000)):
            with self.assertRaises(Exception):inc.window(last,step=step,count=count,now_ms=now)

    def test_legacy_scope_stays_closed_and_new_scope_is_exact(self):
        r=inc.request('minute','BTC-USDT-SWAP',600000,18600000)
        with self.assertRaises(Exception):validate(r.path,r.params(),catalogue=(),spreads=())
        for kind,symbol in (('minute','XRP-USDT-SWAP'),('daily','ETH-USDT-SWAP'),
                ('funding','ETH-USDT-SWAP'),('minute','ETH-USDT')):
            with self.assertRaises(Exception):inc.request(kind,symbol,600000,18600000)

    def test_inclusive_metrics_end_is_not_a_missing_half_open_bucket(self):
        r=inc.request('open_interest','ETH-USDT-SWAP',600000,30600000)
        self.assertEqual(r.params()['end'],'30599999')
        self.assertEqual(r.start_ms,600000)

    def test_wire_recovery_uses_same_exact_scope_hook(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);r=inc.request('minute','BTC-USDT-SWAP',600000,18600000)
            with DailyLedger(root/'budget',binding='a'*64,now_ms=DAY+10000,policy_digest=inc.policy_sha()) as db:
                wire_root=root/'wire';wire_root.mkdir()
                wire=inc.VenueWire(requests=[r],ledger=db,root=wire_root,cycle='b'*64,
                    clock_ms=lambda:DAY+10000,guard=lambda reserve:None,growth=lambda:4096,
                    transport=lambda *args:(b'{"code":"0","data":[]}',{'http_status':200}))
                receipt=wire.get(r.path,r.params());wire.recover(receipt['token'])
                self.assertEqual(db.report(now_ms=DAY+10000)['charged']['requests'],1)
                with self.assertRaises(Exception):wire.get(r.path,dict(r.params(),instId='ETH-USDT-SWAP'))

    def test_policy_cannot_rebind_existing_ledger_or_borrow_old_scope(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'budget'
            with DailyLedger(path,binding='a'*64,now_ms=DAY,policy_digest=inc.policy_sha()):pass
            self.assertEqual(read_status(path,binding='a'*64,now_ms=DAY,policy_digest=inc.policy_sha())['charged']['requests'],0)
            with self.assertRaises(Exception):DailyLedger(path,binding='a'*64,now_ms=DAY)
            with self.assertRaises(Exception):DailyLedger(path,binding='a'*64,now_ms=DAY,policy_digest='bad')

    def test_overlap_provenance_change_allowed_but_financial_revision_pauses(self):
        row=dict(value=1,ingested_at=2,source_sha256='a'*64)
        for kind,field in RATIO_FIELDS.items():
            inc.compare_overlap(kind,row,{field:1})
            with self.assertRaisesRegex(Exception,'REVISION_QUARANTINE'):
                inc.compare_overlap(kind,row,{field:2})
        with self.assertRaisesRegex(Exception,'NOT_EMPTY'):inc.compare_overlap('minute',{}, {})


if __name__=='__main__':unittest.main()
