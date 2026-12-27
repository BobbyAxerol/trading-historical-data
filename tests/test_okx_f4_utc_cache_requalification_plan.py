"""Proposal-only regressions; never install authority or start a container."""
import unittest
from copy import deepcopy
from unittest.mock import patch
from tools.okx_overnight import f4_utc_cache_requalification_plan as p
from tools.okx_overnight import f4utc_authority as parent


class CacheRequalificationPlan(unittest.TestCase):
    def test_prices_all_corrective_actions_without_renewal_or_runtime_grant(self):
        value = p.plan()
        self.assertEqual(value['full_posted_upper'], dict(
            cpu_millis=3160000, read_bytes=59995324416, output_bytes=1505755136))
        self.assertEqual(value['full_wall_upper_seconds'], 7920)
        self.assertEqual(value['conservative_combined_prep_wall_seconds'], 19130)
        self.assertEqual(value['new_network_allocation'], dict(requests=0, response_bytes=0))
        self.assertFalse(value['may_install_authority'])
        self.assertFalse(value['may_start_work'])
        self.assertFalse(value['old_costs_reset'])

    def test_deadlines_and_component_day_start_caps_are_not_changed(self):
        self.assertEqual((p.PREP_END, p.HARD_END), (1795651200, 1795935908))
        self.assertEqual(p.old.START_CAPS, dict(native=27, matching=22, create=10, containers=62))
        self.assertEqual(p.plan()['new_starts'], dict(native=2, matching=2, create=1))

    def test_every_cumulative_envelope_gets_full_addition_and_no_network_increase(self):
        value = p.proposed_caps(parent)
        for key, previous in dict(new_inclusive=parent.NEW, cumulative=parent.CAPS,
                inclusive=parent.INCLUSIVE, finite=parent.FINITE_CAPS,
                whole=parent.WHOLE_CAPS, composite_prep=parent.PRICING_PREP).items():
            self.assertEqual(value[key], {k: previous[k]+p.EXTRA[k] for k in previous})
            for network in ('requests', 'response_bytes'):
                self.assertEqual(value[key][network], previous[network])
        self.assertEqual(value['stage'], [v+p.EXTRA[k] for k, v in zip(
            ('cpu_millis', 'read_bytes', 'output_bytes'), parent.STAGE_CAP)])
        self.assertEqual(value['composite_prep']['cpu_millis'], 35100000)

    def test_quote_preserves_full_failed_costs_without_refund(self):
        previous = dict(cpu_millis=41845808, read_bytes=846391006772,
                        output_bytes=27399290880, requests=3190, response_bytes=1229720614)
        self.assertEqual(p.preserve_quote(previous), dict(
            cpu_millis=45145808, read_bytes=915110483508, output_bytes=29546774528,
            requests=3190, response_bytes=1229720614))

    def test_real_counts_fit_only_when_remaining_market_starts_are_included(self):
        self.assertEqual(p.projected_starts(dict(native=23, matching=14, create=4, containers=41)),
                         dict(native=25, matching=16, create=5, containers=51))
        with self.assertRaises(Exception):
            p.projected_starts(dict(native=23, matching=14, create=4, containers=53))

    def test_rejects_malformed_counts_and_oversized_action(self):
        for counts in ({}, dict(native=True, matching=14, create=4, containers=41),
                       dict(native=-1, matching=14, create=4, containers=41)):
            with self.assertRaises(Exception):
                p.projected_starts(counts)
        actions = deepcopy(p.ACTIONS)
        actions['native122']['cpu_millis'] = p.EXTRA['cpu_millis']+1
        with patch.object(p, 'ACTIONS', actions), self.assertRaises(Exception):
            p.plan()

    def test_caller_mutation_cannot_modify_the_proposed_plan(self):
        value = p.plan()
        value['extra_cap']['requests'] = 999
        value['actions']['native122']['cpu_millis'] = 0
        self.assertEqual(p.EXTRA['requests'], 0)
        self.assertEqual(p.ACTIONS['native122']['cpu_millis'], 315000)
        caps = p.proposed_caps(parent)
        caps['new_inclusive']['requests'] = 0
        self.assertEqual(parent.NEW['requests'], 3200)


if __name__ == '__main__':
    unittest.main()
