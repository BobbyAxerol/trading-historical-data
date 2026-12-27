"""Pure pricing/script fixtures: never run the actual read-only measurement."""
import unittest
from tools.okx_overnight import f4rm_mode_measure as m


class Measurement(unittest.TestCase):
    def test_storage_is_physical_runtime_not_state_storage(self):
        self.assertEqual(str(m.STORAGE),'/mnt/primus_market_data_01/primus/historical-market-data/storage')

    def test_common_caps_do_not_price_a_sample_as_worst_case_or_clamp_wall(self):
        value=m.common_price(assembly=dict(cpu_millis=160000,wall_millis=200000),
            placement=dict(cpu_millis=30000,wall_millis=100000),user_cpu_seconds=45,user_wall_seconds=90)
        self.assertEqual(value['cpu_millis'],920000);self.assertEqual(value['wall_millis'],1680000)
        self.assertGreater(value['wall_millis'],900000)
        self.assertEqual(value['required_user_units'],6);self.assertEqual(value['safety_margin'],2)
        self.assertFalse(value['admission_granted']);self.assertFalse(value['actual_duration_claim'])

    def test_zero_unknown_negative_and_boolean_terms_refuse(self):
        for invalid in ({},dict(cpu_millis=True,wall_millis=1),dict(cpu_millis=0,wall_millis=1)):
            with self.subTest(value=invalid),self.assertRaises(AssertionError):
                m.common_price(assembly=invalid,placement=dict(cpu_millis=1,wall_millis=1),
                    user_cpu_seconds=1,user_wall_seconds=1)
        with self.assertRaises(AssertionError):
            m.common_price(assembly=dict(cpu_millis=1,wall_millis=1),
                placement=dict(cpu_millis=1,wall_millis=1),user_cpu_seconds=True,user_wall_seconds=1)


if __name__=='__main__':unittest.main()
