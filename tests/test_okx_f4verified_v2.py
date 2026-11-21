"""Pure V2 regressions; no original ledger, Docker or provider access."""
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4r_context as c, f4verified_v2_authority as a
from tools.okx_overnight import f4verified_authority as old


class V2Tests(unittest.TestCase):
    def test_separate_context_clock_and_offline_identity(self):
        with patch.dict(os.environ,{c.KEY:c.VERIFIED_V2_NAME}):
            v=c.context()
            self.assertEqual(v['native_pair'],('native-76-2g','native-77-1g'))
            self.assertIsNone(v['worker_token'])
            self.assertEqual(v['deadline']-v['first'],6000)
            self.assertNotEqual(v['root'].name,old.ROOT_NAME)

    def test_full_old_and_new_costs_are_separate_not_refunded(self):
        self.assertEqual(a.RETRO,a.PREP)
        self.assertNotEqual(a.TOKEN,a.RETRO_TOKEN)
        self.assertNotEqual(a.TOKEN,old.TOKEN)
        self.assertEqual(a.PREP['cpu_millis'],2000000)
        self.assertEqual(a.PREP['read_bytes'],32*1024**3)
        self.assertEqual(a.PREP['requests'],0)
        self.assertEqual(a.PREP['response_bytes'],0)

    def test_uninstalled_proposal_never_increases_caps(self):
        with sqlite3.connect(':memory:') as db:
            caps=dict(cpu_millis=7)
            self.assertIs(a.effective_caps(db,caps),caps)
            self.assertIs(a.effective_stages(db,caps),caps)

    def test_exact_authority_names_and_terminal_retrospective_semantics(self):
        v=a.expected()
        self.assertEqual(v['owner_approval'],'Duyệt F4 SQLITE-VERIFIED MATCHING V2 đúng card')
        self.assertEqual(v['retrospective_actual_cost'],'UNKNOWN_NOT_ZERO')
        self.assertFalse(v['v1_reopened']);self.assertFalse(v['old_costs_reset'])
        self.assertEqual((v['finite_cpu_cap'],v['stage_cpu_cap'],v['whole_cpu_cap']),
            (190000000,116000000,348000000))
        self.assertEqual((v['max_native_starts'],v['max_matching_starts'],v['market_starts']),(2,2,0))

    def test_matching_names_are_new_not_reused(self):
        from tools.okx_overnight.f4full_measure import container_name
        with patch.dict(os.environ,{c.KEY:c.VERIFIED_V2_NAME}):
            names=[container_name(v) for v in ('finite','ongoing')]
        self.assertEqual(len(set(names)),2)
        self.assertTrue(all('-v2-' in n for n in names))

    def test_authority_digest_is_committed_card_not_placeholder(self):
        self.assertEqual(a.PROPOSAL,'10e3cf9f9545c45a10cb4bc977cb603c37966ad735e0db84fc13e053749afbbd')
        self.assertEqual(a.FIRST,1795281836)
        self.assertEqual(a.DEADLINE,1795287836)


if __name__=='__main__':unittest.main()
