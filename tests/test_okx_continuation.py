import unittest

from collectors.okx.continuation import capacity_plan, retirement_plan, two_leg_report
from loaders.okx_options import select_option_candidates, rules_asof
from loaders.okx_history import OkxHistoryUnavailable


def revision(name='ETH-USD-X-100-C', strike='100', right='C', expiry=99999999, **changes):
    return dict(dict(instrument=name, inst_type='OPTION', family='ETH-USD', settlement_ccy='ETH',
                     option_right=right, strike=strike, expiry_ms=expiry, valid_from_ms=1,
                     known_from_ms=1, revision_sha256='a'*64), **changes)


class OptionsTests(unittest.TestCase):
    def reference(self, **changes):
        return dict(dict(venue='OKX', instrument='ETH-USD', role='INDEX', price='100', event_ms=9, known_ms=10), **changes)

    def select(self, rows, **kwargs):
        return select_option_candidates(rows, self.reference(), at_ms=10, max_reference_age_ms=20, **kwargs)

    def test_exact_inclusive_corridor_both_rights_no_implicit_expiry_cap(self):
        rows = [revision('L', '80'), revision('R', '120', 'P', expiry=99999999999),
                revision('OUT', '120.000000000000000000001')]
        self.assertEqual({r['instrument'] for r in self.select(rows)}, {'L', 'R'})

    def test_future_stale_missing_or_wrong_index_fails(self):
        for ref in (self.reference(known_ms=11), self.reference(event_ms=0),
                    self.reference(instrument='ETH-USDT'), self.reference(venue='BINANCE')):
            with self.assertRaises(OkxHistoryUnavailable):
                select_option_candidates([revision()], ref, at_ms=10, max_reference_age_ms=5)

    def test_held_outside_band_not_silently_dropped_or_closed(self):
        row = revision('HELD', '140')
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'HELD_COVERAGE'):
            self.select([row], held=['HELD'])
        result = self.select([row], held=['HELD'], held_coverage=['HELD'])
        self.assertTrue(result[0]['held_pin'])
        self.assertFalse(result[0]['entry_eligible'])
        with self.assertRaises(OkxHistoryUnavailable):
            self.select([], held=['HELD'], held_coverage=['HELD'])

    def test_no_current_registry_backdating_and_conflicts_rejected(self):
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'ASOF'):
            rules_asof([revision(known_from_ms=20)], instruments=['ETH-USD-X-100-C'], at_ms=10)
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'conflicting'):
            rules_asof([revision(), revision(revision_sha256='b'*64)], instruments=['ETH-USD-X-100-C'], at_ms=10)


class CapacityLifecycleTests(unittest.TestCase):
    def test_measured_30days_does_not_prove_2025_capacity(self):
        result = capacity_plan(free_bytes=177*10**9, reserve_bytes=105*1024**3, measured_days=30,
                               canonical_bytes=18918285584, raw_bytes=18000000000,
                               target_days=673, temporary_bytes=4*1024**3)
        self.assertEqual(result['status'], 'BLOCKED_CAPACITY')
        self.assertFalse(result['automatic_fetch'])
        self.assertGreater(result['required_growth_bytes'], result['available_after_reserve_bytes'])

    def test_raw_pins_source_acceptance_and_dry_run(self):
        raws = [dict(path='/srv/primus/historical-market-data/state/a', sha256='a', bytes=100),
                dict(path='/srv/primus/historical-market-data/state/b', sha256='b', bytes=200)]
        result = retirement_plan(raws, released_source_hashes={'a', 'b'}, pinned_hashes={'a'}, accepted_hashes={'a'})
        self.assertEqual(result['eligible_bytes'], 0)
        self.assertEqual(result['deleted_bytes'], 0)
        self.assertIn('SHARED_EVIDENCE_OR_RUN_PIN', result['files'][0]['reasons'])

    def test_two_leg_needs_both_authorities_not_triangle_or_staking(self):
        report = two_leg_report({name: dict(book_replay=True, native_quantity=True) for name in ('BETH-ETH', 'ETH-USDT')}, [])
        self.assertIn('NOT_APPLICABLE', report['staking'])
        self.assertFalse(report['engine_integration'])


if __name__ == '__main__':
    unittest.main()
