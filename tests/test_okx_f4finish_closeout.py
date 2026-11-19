"""Generated preflight only; no original files, SQL or Docker."""
from copy import deepcopy
import unittest
from tools.okx_overnight import f4finish_preflight as p,f4finish_closeout as c


class Closeout(unittest.TestCase):
    def test_exact_stop_not_actual_measurement_or_commissioning(self):
        self.assertEqual(c.validate(p.screen()),p.screen())
        for key in ('measurement','actual_disk_growth','may_start_native','updater_commissioned'):
            changed=deepcopy(p.screen());changed[key]=True
            with self.subTest(key=key),self.assertRaises(Exception):c.validate(changed)

    def test_changed_floor_or_caps_cannot_settle_an_unrelated_stop(self):
        changed=deepcopy(p.screen());changed['known_reservation_floor']['cpu_millis']-=1
        with self.assertRaises(Exception):c.validate(changed)
        changed=deepcopy(p.screen());changed['status']='FIT'
        with self.assertRaises(Exception):c.validate(changed)


if __name__=='__main__':unittest.main()
