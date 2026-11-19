"""Pure refusal classification only; never settles a real ledger."""
from copy import deepcopy
import unittest
from tools.okx_overnight import f4r_closeout as stop


class Closeout(unittest.TestCase):
    def documents(self):
        whole=dict(status='ARITHMETIC_FIT_NOT_ADMISSION',exceeded_fields=[],priced_subset_with_margin={'cpu_millis':1})
        modes=dict(status='STOP_REMAINING_OR_MODE_NOT_FIT',two_finite_cycles=whole['priced_subset_with_margin'],
            inclusive_caps=stop.r.CAPS,updater_commissioned=False,new_market_reservation_allowed=False,
            exceeded_fields=['mode.venue.worker_wall_millis'])
        return whole,modes

    def test_only_exact_full_fit_mode_refusal(self):
        whole,modes=self.documents();stop.validate_stop(whole,modes)
        for changes in (dict(status='PASS'),dict(exceeded_fields=[]),
                dict(exceeded_fields=['inclusive.cpu_millis']),dict(inclusive_caps={}),
                dict(new_market_reservation_allowed=True)):
            with self.subTest(changes=changes),self.assertRaises(Exception):
                stop.validate_stop(whole,dict(modes,**changes))

    def test_unpriced_or_different_original_report_cannot_be_relabelled(self):
        whole,modes=self.documents();whole=deepcopy(whole);whole['exceeded_fields']=['unknown.cost']
        with self.assertRaises(Exception):stop.validate_stop(whole,modes)
        whole,modes=self.documents();whole['priced_subset_with_margin']={'cpu_millis':2}
        with self.assertRaises(Exception):stop.validate_stop(whole,modes)


if __name__=='__main__':unittest.main()
