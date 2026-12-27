import os
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4closeout28 as a, f4closeout28_control as ctl, f4r_context as c
from tools.okx_overnight.f_finish_budget import Refused


class TestF4Closeout28(unittest.TestCase):
    def test_explicit_context_distinct_root_preserves_predecessor(self):
        with patch.dict(os.environ,{c.KEY:c.CLOSEOUT_28_NAME}):
            self.assertIs(c.authority_module(c.CLOSEOUT_28_NAME),a)
            self.assertTrue(a.parent.selected())
            self.assertEqual(c.context()['root'],c.CONTROL/a.ROOT_NAME)
            self.assertEqual(c.context()['native_pair'],('native-144-2g','native-145-1g'))
            self.assertEqual(c.context()['manifest'],a.MANIFEST)
        self.assertNotIn(c.CLOSEOUT_28_NAME,c.METADATA_CONTEXTS)

    def test_new_subcap_is_only_cost_change(self):
        original=a.parent.FINITE_COMPONENT
        self.assertEqual(original['cpu_millis'],5300000)
        self.assertEqual(a.FINITE_COMPONENT,dict(original,cpu_millis=5600000))
        self.assertEqual(a.expected()['combined_cpu_millis'],12000000)
        self.assertEqual(a.PREP,a.parent.PREP)
        self.assertEqual(a.TOKEN,a.parent.TOKEN)
        self.assertEqual(a.expected()['new_holds'],0)
        self.assertEqual(a.expected()['new_gets'],0)
        self.assertEqual(a.expected()['new_market_starts'],0)

    def test_expired_admission_cannot_reopen_during_prep(self):
        a.clock(a.WAIT_END-1,initial=True)
        with self.assertRaises(Refused):a.clock(a.WAIT_END,initial=True)
        a.clock(a.PREP_END-1)
        with self.assertRaises(Refused):a.clock(a.PREP_END)
        self.assertEqual(a.DEADLINE,a.parent.DEADLINE)

    def test_receipt_missing_wait_rounds_up_and_does_not_reset(self):
        self.assertEqual(ctl.retained_wait(base=14453,primary=23,corrected=1958,
            queued=1795773571.983468,stopped=1795775138.597725),
            dict(base=14453,primary=23,corrected=1958,missing=1567,seconds=18001))
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT,300)

    def test_full_group_includes_prior_failed_freeze_and_posted_bound(self):
        p=a.whole_plan()
        self.assertEqual(p['cpu_millis'],2830000)
        self.assertEqual(p['retained_cpu_millis'],2440000)
        self.assertLessEqual(p['total_cpu_millis'],a.PREP['cpu_millis'])
        self.assertEqual(p['wall_seconds'],5520)

    def test_witness_rejects_longer_clock_or_latest_pin(self):
        body=dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64)
        self.assertEqual(a.validate(body),body)
        for k,v in (('admission_end_epoch',a.WAIT_END+1),('prep_end_epoch',a.PREP_END+1),
                ('read_manifest_sha256','e'*64),('new_market_starts',1)):
            with self.subTest(field=k),self.assertRaises(Refused):
                a.validate(dict(body,**{k:v}))
