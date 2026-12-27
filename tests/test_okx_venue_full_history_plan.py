import datetime as dt
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_minute_plan import AcceptedInterval
from collectors.okx.venue_full_history_plan import native_history_plan, metric_recent_plan


def stamp(day):
    return int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()) * 1000


class FullHistoryPlanTests(unittest.TestCase):
    ETH = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')

    def plan(self, **changes):
        return native_history_plan([self.ETH], **(dict(start_ms=stamp('2026-01-01'),
            end_ms=stamp('2026-04-01')) | changes))

    def test_months_newest_first_exact_grid_and_no_authority(self):
        p = self.plan()
        self.assertEqual([t['start_ms'] for t in p['tasks']],
            [stamp('2026-03-01'), stamp('2026-02-01'), stamp('2026-01-01')])
        self.assertEqual(p['maximum_requested_missing_minutes'], 90 * 1440)
        self.assertFalse(p['requires_s1_t1_acceptance'])
        self.assertFalse(p['consumer_released'])
        self.assertEqual(p['network_requests'], 0)

    def test_exact_accepted_window_not_refetched(self):
        receipt = AcceptedInterval(self.ETH.inst_id, 'SWAP', stamp('2026-02-01'),
            stamp('2026-03-01'), 'a' * 64, 'b' * 64, True, True, True)
        p = self.plan(accepted=[receipt])
        self.assertEqual(len(p['tasks']), 2)
        self.assertEqual(p['reused_receipt_sha256'], ['a' * 64])
        self.assertEqual(p['accepted_minutes_redownloaded'], 0)

    def test_current_listing_not_silently_used_as_historical_floor(self):
        item = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT',
            listed_ms=stamp('2026-03-01'))
        p = native_history_plan([item], start_ms=stamp('2026-01-01'),
            end_ms=stamp('2026-04-01'))
        self.assertEqual(min(t['start_ms'] for t in p['tasks']), stamp('2026-01-01'))
        self.assertFalse(p['current_registry_is_historical_listing_proof'])
        self.assertFalse(p['empty_means_eof'])

    def test_spot_and_explicit_delivery_end_before_expiry(self):
        spot = Instrument('BTC-USDT', 'SPOT', 'BTC', 'USDT')
        delivery = Instrument('ETH-USD-260320', 'FUTURES', 'ETH', 'USD',
            expiry_ms=stamp('2026-03-20'))
        p = native_history_plan([spot, delivery], start_ms=stamp('2026-03-01'),
            end_ms=stamp('2026-04-01'))
        t = next(t for t in p['tasks'] if t['symbol'] == delivery.inst_id)
        self.assertEqual(t['end_ms'], stamp('2026-03-20'))

    def test_cap_does_not_truncate_or_claim_complete(self):
        p = self.plan(request_cap=1)
        self.assertEqual(len(p['tasks']), 3)
        self.assertFalse(p['optimistic_plan_fits'])
        self.assertFalse(p['source_history_complete'])

    def test_delivery_expiry_date_must_match_concrete_id(self):
        bad = Instrument('ETH-USD-260320', 'FUTURES', 'ETH', 'USD',
            expiry_ms=stamp('2026-03-21'))
        with self.assertRaises(QualificationError):
            native_history_plan([bad], start_ms=stamp('2026-03-01'),
                end_ms=stamp('2026-04-01'))

    def test_unverified_receipt_rejected(self):
        receipt = AcceptedInterval(self.ETH.inst_id, 'SWAP', stamp('2026-02-01'),
            stamp('2026-03-01'), 'a' * 64, 'b' * 64, False, True, True)
        with self.assertRaises(QualificationError):
            self.plan(accepted=[receipt])

    def test_invalid_grid_scope_duplicate_and_range_rejected(self):
        for kwargs in [dict(start_ms=stamp('2026-01-01') + 1),
                       dict(end_ms=stamp('2025-01-01')), dict(request_cap=150001)]:
            with self.subTest(kwargs=kwargs), self.assertRaises(QualificationError):
                self.plan(**kwargs)
        with self.assertRaises(QualificationError):
            native_history_plan([self.ETH, self.ETH], start_ms=stamp('2026-01-01'),
                end_ms=stamp('2026-04-01'))

    def test_metrics_do_not_claim_years_from_latest1440(self):
        p = metric_recent_plan([self.ETH], closed_end_ms=stamp('2026-11-14'))
        self.assertEqual(len(p['tasks']), 4)
        self.assertEqual(p['documented_max_points_per_feature'], 1440)
        self.assertEqual(p['optimistic_requests_per_feature'], 15)
        self.assertFalse(p['older_native_history_qualified'])
        self.assertEqual({t['end_ms'] - t['start_ms'] for t in p['tasks']},
            {5 * 86400000})
        with self.assertRaises(QualificationError):
            metric_recent_plan([self.ETH], closed_end_ms=stamp('2026-11-14') + MINUTE)


if __name__ == '__main__':
    unittest.main()
