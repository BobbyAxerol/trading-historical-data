import unittest

from tools.okx_overnight.night_n2_observe import decide


class ObserverTests(unittest.TestCase):
    def test_queue_is_not_cancelled_or_duplicated(self):
        result = decide({'ActiveState': 'active'}, {'approval.json'})
        self.assertEqual(result['status'], 'N2_OBSERVE_C_QUEUE')
        self.assertFalse(result['c_terminal'])
        self.assertFalse(result['starts_heavy_work'])
        self.assertFalse(result['stops_c'])

    def test_controller_receipt_wins_over_earlier_queue_observation(self):
        result = decide({'ActiveState': 'active'}, {'controller-started.json'})
        self.assertEqual(result['status'], 'N2_OBSERVE_C_WORKER')
        self.assertFalse(result['starts_worker'])

    def test_deactivation_is_not_terminal(self):
        result = decide({'ActiveState': 'deactivating'}, {'completion.json'})
        self.assertFalse(result['c_terminal'])

    def test_success_is_subject_to_review_not_assumed_pass(self):
        result = decide({'ActiveState': 'inactive'}, {'completion.json'})
        self.assertEqual(result['status'], 'N2_VERIFY_AND_ADOPT_C_RESULTS')
        self.assertTrue(result['c_terminal'])
        self.assertFalse(result['starts_heavy_work'])

    def test_failed_or_expired_queue_retains_unused_caps_for_review(self):
        result = decide({'ActiveState': 'failed'}, {'activation.json'})
        self.assertEqual(result['status'], 'N2_VERIFY_C_TERMINAL_AND_REMAINING_CAPS')
        self.assertTrue(result['c_terminal'])
        self.assertFalse(result['approval_repeated'])


if __name__ == '__main__':
    unittest.main()
