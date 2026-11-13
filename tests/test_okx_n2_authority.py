import unittest

from tools.okx_overnight import night_n2 as n


class N2AuthorityTests(unittest.TestCase):
    def make(self):
        return n.activation({'manifest': n.MANIFEST}, {'source.py': 'a'*64},
                            registered_epoch=n.GOAL_STARTED+30)

    def test_real_owner_reply_and_fixed_window(self):
        doc = self.make()
        self.assertEqual(doc['owner_reply'], 'Duyệt toàn bộ N2 và bắt đầu goal')
        self.assertEqual(n.validate_activation(doc, now=n.GOAL_STARTED+60),
                         n.GOAL_STARTED+14*3600)
        self.assertLessEqual(doc['deadline_epoch'], n.HARD_DEADLINE)

    def test_caps_sum(self):
        self.assertEqual(sum(v['cpu_seconds'] for v in n.CAPS.values()), 30840)
        self.assertEqual(sum(v['read_bytes'] for v in n.CAPS.values()), int(504.125*n.GIB))
        self.assertEqual(sum(v['output_bytes'] for v in n.CAPS.values()), int(54.375*n.GIB))

    def test_expired_activation(self):
        with self.assertRaises(n.N2Error):
            n.activation({}, {'x': 'a'*64}, registered_epoch=n.LATEST_ACTIVATION)

    def test_no_new_deadline_or_caps_by_editing_receipt(self):
        for field, value in [('deadline_epoch', n.DEADLINE+1), ('owner_reply', 'approved'),
                             ('max_starts_per_stage', 3), ('prior_budgets_reset', True)]:
            doc = self.make(); doc[field] = value
            with self.assertRaises(n.N2Error):
                n.validate_activation(doc, now=n.GOAL_STARTED+60)

    def test_old_clock_kept(self):
        old = n.GOAL_STARTED+100
        clock = n.successor_clock('A1', now=old+100,
                                  predecessor={'budget_started_epoch': old})
        self.assertEqual(clock['deadline_epoch'], old+10800)

    def test_wall_exhaustion_is_not_successor_permission(self):
        with self.assertRaises(n.N2Error):
            n.successor_clock('V04', now=n.GOAL_STARTED+1300,
                              predecessor={'budget_started_epoch': n.GOAL_STARTED})

    def test_costs_not_refunded(self):
        self.assertEqual(n.remaining('A1', {'cpu_seconds': 430})['cpu_seconds'], 14570)
        with self.assertRaises(n.N2Error):
            n.remaining('A1', {'cpu_seconds': 15001})
        with self.assertRaises(n.N2Error):
            n.remaining('N204', {'requests': float('nan')})

    def test_only_one_technical_retry(self):
        clock = n.successor_clock('N202', now=n.GOAL_STARTED+10)
        args = dict(starts=1, terminal=True, costs_settled=True,
                    reason='REPORT_COMPOSITION', now=n.GOAL_STARTED+20, clock=clock)
        self.assertTrue(n.retry_allowed('N202', **args))
        for key, value in [('starts', 2), ('terminal', False), ('costs_settled', False),
                           ('reason', 'QUALITY_FAIL'), ('reason', 'OOM_137')]:
            with self.assertRaises(n.N2Error):
                n.retry_allowed('N202', **{**args, key: value})

    def test_live_c_is_only_observed(self):
        self.assertEqual(n.c_admission({'ActiveState': 'active'}, set()), 'OBSERVE_C_QUEUE')
        self.assertEqual(n.c_admission({'ActiveState': 'active'}, {'controller-started.json'}),
                         'OBSERVE_C_WORKER')
        self.assertEqual(n.c_admission({'ActiveState': 'inactive'}, {'completion.json'}),
                         'VERIFY_AND_ADOPT_C_RESULTS')


if __name__ == '__main__':
    unittest.main()
