"""Tiny stdlib tests only; not production source/reference/replay evidence."""
import dataclasses
from decimal import Decimal, localcontext
import random
import unittest

from collectors.okx.option_prefilter import (
    IndexReference, OptionPrefilter, SelectionUnavailable,
    SelectionWindow, confirmed_minute_close,
)


class OptionPrefilterTests(unittest.TestCase):
    def planner(self, references=None, age=1000):
        return OptionPrefilter(references or [IndexReference(0, 0, '100')], max_reference_age_ms=age)

    def windows(self, planner, strike='100', **bounds):
        return planner.windows(strike, **dict(start_ms=0, end_ms=100, listed_ms=0, expiry_ms=1000, **bounds))

    def test_inclusive_exact_boundaries_without_context_rounding(self):
        planner = self.planner()
        for strike in ('80', '120', '100'):
            self.assertEqual(self.windows(planner, strike), (SelectionWindow(0, 100),))
        for strike in ('79.999999999999999999', '120.000000000000000001'):
            self.assertEqual(self.windows(planner, strike), ())
        with localcontext() as context:
            context.prec = 2
            precise = self.planner([IndexReference(0, 0, '100.000000000000000001')])
            self.assertEqual(self.windows(precise, '80'), ())

    def test_reference_changes_not_future_day_range_define_selection(self):
        planner = self.planner([IndexReference(0, 0, '100'), IndexReference(40, 40, '200'),
                                IndexReference(70, 70, '100')])
        self.assertEqual(self.windows(planner), (SelectionWindow(0, 40), SelectionWindow(70, 100)))

    def test_adjacent_eligible_intervals_coalesce_without_sampling(self):
        planner = self.planner([IndexReference(0, 0, '100'), IndexReference(50, 50, '110')])
        self.assertEqual(self.windows(planner), (SelectionWindow(0, 100),))

    def test_lifecycle_clips_no_implicit_dte_or_right_filter(self):
        planner = self.planner()
        self.assertEqual(planner.windows('100', start_ms=0, end_ms=100, listed_ms=20, expiry_ms=80),
                         (SelectionWindow(20, 80),))
        self.assertEqual(planner.windows('100', start_ms=0, end_ms=100, listed_ms=200, expiry_ms=1000), ())

    def test_no_past_reference_rejects_even_far_outside_strike(self):
        planner = self.planner([IndexReference(1, 1, '100')])
        with self.assertRaisesRegex(SelectionUnavailable, 'missing past'):
            self.windows(planner, '999999')

    def test_stale_middle_gap_not_treated_as_outside_band(self):
        planner = self.planner([IndexReference(0, 0, '100'), IndexReference(50, 50, '100')], age=20)
        with self.assertRaisesRegex(SelectionUnavailable, 'coverage gap'):
            self.windows(planner, '999999')

    def test_stale_final_reference_fails_and_inclusive_freshness_is_exact(self):
        planner = self.planner(age=99)
        self.assertEqual(self.windows(planner), (SelectionWindow(0, 100),))
        with self.assertRaisesRegex(SelectionUnavailable, 'coverage gap'):
            planner.windows('100', start_ms=0, end_ms=101, listed_ms=0, expiry_ms=1000)

    def test_wrong_reference_identity_or_future_time_rejects(self):
        for ref in (IndexReference(1, 0, '100'), IndexReference(0, 0, '100', role='MARK'),
                    IndexReference(0, 0, '100', instrument='ETH-USDT'),
                    IndexReference(0, 0, '100', venue='BINANCE')):
            with self.subTest(ref=ref), self.assertRaises(SelectionUnavailable):
                self.planner([ref])

    def test_duplicate_conflict_and_regression_not_silently_sorted(self):
        first = IndexReference(1, 1, '100')
        for second in (first, dataclasses.replace(first, price='200'), IndexReference(0, 2, '100'),
                       IndexReference(2, 1, '100')):
            with self.subTest(second=second), self.assertRaises(SelectionUnavailable):
                self.planner([first, second])

    def test_reference_iterator_stops_at_admitted_limit(self):
        consumed = []
        def source():
            for stamp in range(200000):
                consumed.append(stamp)
                yield IndexReference(stamp, stamp, '100')
        with self.assertRaisesRegex(SelectionUnavailable, 'bounded'):
            self.planner(source())
        self.assertEqual(len(consumed), 100001)

    def test_float_nonfinite_negative_or_unbounded_price_rejects(self):
        for price in (100.0, True, 'NaN', 'Infinity', '0', '-1', '1e999999', 'x', '1'*81):
            with self.subTest(price=price), self.assertRaises(SelectionUnavailable):
                self.windows(self.planner(), price)

    def test_bad_timestamp_and_freshness_bounds_reject(self):
        for age in (False, 0, -1, 1.5):
            with self.subTest(age=age), self.assertRaises(SelectionUnavailable):
                self.planner(age=age)
        for start in (False, -1, 0.5):
            with self.subTest(start=start), self.assertRaises(SelectionUnavailable):
                self.planner().windows('100', start_ms=start, end_ms=100, listed_ms=0, expiry_ms=1000)

    def test_candle_close_not_known_at_bar_open(self):
        ref = confirmed_minute_close(['0', '100', '110', '90', '105', '1'], publication_lag_ms=250)
        self.assertEqual((ref.event_ms, ref.known_ms, ref.price), (59999, 60250, '105'))
        planner = self.planner([ref])
        with self.assertRaisesRegex(SelectionUnavailable, 'missing past'):
            planner.windows('100', start_ms=60249, end_ms=60300, listed_ms=0, expiry_ms=100000)
        self.assertEqual(planner.windows('100', start_ms=60250, end_ms=60300, listed_ms=0, expiry_ms=100000),
                         (SelectionWindow(60250, 60300),))

    def test_unconfirmed_misaligned_or_invalid_ohlc_rejected(self):
        for candle in (['0', '100', '110', '90', '105', '0'], ['1', '100', '110', '90', '105', '1'],
                       ['0', '100', '99', '90', '105', '1'], ['0', '100', '110', '90', 'NaN', '1']):
            with self.subTest(candle=candle), self.assertRaises(SelectionUnavailable):
                confirmed_minute_close(candle, publication_lag_ms=0)

    def test_large_exact_reference_and_strike_remain_exact(self):
        price = '123456789012345678901234567890.123456789'
        planner = self.planner([IndexReference(0, 0, price)])
        with localcontext() as context:
            context.prec = 90
            strike = str(Decimal(price)*Decimal('0.8'))
        self.assertEqual(self.windows(planner, strike), (SelectionWindow(0, 100),))

    def test_bounded_slow_oracle_matches_per_timestamp_selection(self):
        rng = random.Random(20261111)
        for _ in range(40):
            refs = [IndexReference(t, t, str(rng.randint(80, 160))) for t in range(0, 100, 10)]
            planner = self.planner(refs)
            strike = Decimal(rng.randint(70, 180))
            windows = self.windows(planner, str(strike))
            for stamp in range(100):
                ref = refs[stamp//10]
                expected = Decimal('0.8')*Decimal(ref.price) <= strike <= Decimal('1.2')*Decimal(ref.price)
                self.assertEqual(any(w.start_ms <= stamp < w.end_ms for w in windows), expected)


if __name__ == '__main__':
    unittest.main()
