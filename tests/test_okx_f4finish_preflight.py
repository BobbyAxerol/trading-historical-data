"""Pure reservation arithmetic, never real consumption or qualification."""
import unittest
from copy import deepcopy
from tools.okx_overnight import f4finish_preflight as p,f4finish_fit as f
from tests.test_okx_f4finish_fit import Fit


class Preflight(unittest.TestCase):
    def test_fixed_subset_already_exceeds_cpu_and_output(self):
        report=p.screen()
        self.assertEqual(report['status'],'STOP_KNOWN_RESERVATION_FLOOR_EXCEEDS_CARD')
        self.assertEqual(set(report['exceeded_fields']),{'cpu_millis','output_bytes'})
        self.assertGreater(report['known_reservation_floor']['cpu_millis'],9000000)
        self.assertGreater(report['known_reservation_floor']['output_bytes'],6*p.GIB)
        self.assertFalse(report['measurement'])
        self.assertFalse(report['actual_disk_growth'])
        self.assertFalse(report['may_start_native']);self.assertFalse(report['may_start_market'])

    def test_empty_floor_never_becomes_permission(self):
        from unittest.mock import patch
        with patch.dict(p.authority.NEW,{'cpu_millis':10**12,'output_bytes':10**12}):
            self.assertEqual(p.screen()['status'],'UNKNOWN_NOT_FIT')

    def test_full_prep_not_replaced_by_unused_attempt_refund(self):
        args=Fit().arguments();args['prep']=dict(args['prep'],cpu_millis=500000)
        with self.assertRaises(Exception):f.screen(**args)

    def test_forged_green_or_total_cannot_pass_recomputed_fit(self):
        result=f.screen(**Fit().arguments());f.require_fit(result)
        changed=deepcopy(result);changed['inclusive_new_price']['cpu_millis']=0
        with self.assertRaises(Exception):f.require_fit(changed)


if __name__=='__main__':unittest.main()
