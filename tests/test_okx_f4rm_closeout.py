import unittest
from pathlib import Path
import tempfile
from tools.okx_overnight import f4rm_closeout as m


class Closeout(unittest.TestCase):
    def value(self):
        return dict(schema='HMD_F4RM_BOUNDED_PLAN_AND_UNCHANGED_PUBLICATION_COST_V1',
            status='STOP_MODE_PUBLICATION_COST_NOT_QUALIFIED',manifest_sha256=m.rm.MANIFEST,
            failure=None,these_are_upper_bounds_not_observed_durations=True,
            conservative_2x_common_publication_wall_millis=1680000,rest_venue_original_wall_millis=900000,
            new_market_reservation=False,manifest_changed=False,environments_changed=False,
            timer_installed=False,updater_commissioned=False,full_mode_price_qualified=False,
            provider_requests=0,phases={'venue':{},'eth-rest':{}},source_zip_sha256='a'*64)

    def test_exact_retained_stop_only(self):
        value=self.value();self.assertIs(m.validate(value),value)

    def test_no_success_claim_missing_bound_or_real_request_can_close_as_this_stop(self):
        for key,value in (('status','PASS'),('full_mode_price_qualified',True),('provider_requests',1),
                ('these_are_upper_bounds_not_observed_durations',False),('phases',{}),
                ('conservative_2x_common_publication_wall_millis',900000),('manifest_changed',True)):
            with self.subTest(key=key),self.assertRaises(m.finite.Refused):m.validate(dict(self.value(),**{key:value}))

    def test_original_helpers_and_exact_runtime_binding_without_ledger_or_root_io(self):
        self.assertEqual(m.ROOT.parent,m.a.RUN)
        self.assertEqual(m.a.PHYSICAL,m.ROOT.parents[4])
        with tempfile.TemporaryDirectory() as temporary:
            path=Path(temporary).resolve()/'fixture.json';path.write_bytes(b'{}')
            self.assertEqual(m.read(path),b'{}')
            self.assertEqual(m.sha(m.read(path)),m.activation.old.sha(b'{}'))


if __name__=='__main__':unittest.main()
