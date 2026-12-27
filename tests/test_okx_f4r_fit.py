"""Arithmetic only: an estimate or fixture never qualifies production IO."""
import unittest

from tools.okx_overnight import f4r_fit as fit, f4r_authority as r


class Fit(unittest.TestCase):
    def price(self,**updates):
        return dict(cpu_millis=200000,read_bytes=2*fit.GIB,output_bytes=64*1024**2,
            requests=10,response_bytes=1024,wall_millis=240000,temp_peak_bytes=1024,**updates)

    def test_every_new_component_including_installed_cycle_and_prep_is_counted(self):
        price=self.price();result=fit.screen(price,now_ms=r.FIRST*1000)
        fit.require_fit(result)
        for key in r.CAPS:
            self.assertEqual(result['inclusive_new_price'][key],
                price[key]+(price[key]+1)//2+r.PREP[key]+fit.FINAL[key])
        self.assertFalse(result['updater_commissioned'])
        self.assertFalse(result['new_market_reservation_allowed'])

    def test_original_full_cycle_wall_is_never_clamped_to_service_profile(self):
        price=self.price();price.update(wall_millis=13935754,cpu_millis=3649430,
            read_bytes=67987715360,output_bytes=3412066304,requests=2700,response_bytes=857213580)
        result=fit.screen(price,now_ms=r.FIRST*1000)
        self.assertNotIn('inclusive.cpu_millis',result['exceeded_fields'])
        self.assertIn('mode.venue.worker_wall_millis',result['exceeded_fields'])
        self.assertEqual(result['modes']['venue']['worker_profile']['wall_seconds'],900)
        self.assertEqual(result['modes']['venue']['priced_full_cycle']['wall_millis'],6967877)
        with self.assertRaises(Exception):fit.require_fit(result)

    def test_finite_cycles_cannot_borrow_tomorrow_even_inside_packet_end(self):
        now=(r.FIRST*1000//fit.daily.DAY+1)*fit.daily.DAY-120000
        result=fit.screen(self.price(),now_ms=now)
        self.assertIn('finite.same_utc_day_or_packet_end',result['exceeded_fields'])

    def test_original_caps_unknown_bool_or_expired_clock_refused(self):
        for price,now in ((dict(self.price(),cpu_millis=True),r.FIRST*1000),
                (dict(self.price(),wall_millis=None),r.FIRST*1000),
                (self.price(),r.DEADLINE*1000)):
            with self.subTest(now=now),self.assertRaises(Exception):fit.screen(price,now_ms=now)
        result=fit.screen(dict(self.price(),requests=4000),now_ms=r.FIRST*1000)
        self.assertIn('inclusive.requests',result['exceeded_fields'])


if __name__=='__main__':unittest.main()
