"""Pure readiness policy fixtures; never actual host/native commissioning."""
from dataclasses import replace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY, MINUTE, Instrument
from tools.okx_overnight import f_finish_f4_readiness as r
from tools.okx_overnight.f_finish_f4_venue import Frontier


class ReadinessTests(unittest.TestCase):
    def frontier(self, kind='minute', instrument=None):
        step = DAY if kind == 'daily' else MINUTE if kind == 'minute' else 5*MINUTE
        return Frontier(kind, instrument or Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT'),
            100*DAY, 101*DAY, 'a'*64, 'b'*64)

    def test_minute_is_bounded_older_first_not_current_time_jump(self):
        f = self.frontier();value = r.window_plan(f, now_ms=200*DAY)
        self.assertEqual(value['start_ms'], f.certified_end_ms-5*MINUTE)
        self.assertEqual(value['end_ms']-value['start_ms'], 300*MINUTE)
        self.assertFalse(value['accepted_frontier_advanced'])

    def test_daily_one_new_day_plus_original_overlap_not_entire_backlog(self):
        f = self.frontier('daily');value = r.window_plan(f, now_ms=200*DAY)
        self.assertEqual((value['start_ms'], value['end_ms']), (100*DAY, 102*DAY))
        self.assertEqual(value['end_ms']-f.certified_end_ms, DAY)

    def test_every_native_metric_kind_keeps_five_minute_grid_and_page_cap(self):
        for kind in ('open_interest', 'account_long_short', 'top_account_long_short', 'top_position_long_short'):
            f = self.frontier(kind);value = r.window_plan(f, now_ms=200*DAY)
            self.assertEqual((value['end_ms']-value['start_ms'])//(5*MINUTE), 100)
            self.assertTrue(value['exact_overlap_comparison_required'])

    def test_no_new_closed_bucket_is_not_an_api_request(self):
        f = self.frontier();self.assertIsNone(r.window_plan(f, now_ms=f.certified_end_ms+MINUTE))

    def test_expired_accepted_delivery_is_retained_not_queried_after_expiry(self):
        inst = Instrument('ETH-USD-260925', 'FUTURES', 'ETH', 'USD', 101*DAY)
        self.assertIsNone(r.window_plan(self.frontier(instrument=inst), now_ms=200*DAY))

    def test_invalid_native_identity_or_unaligned_frontier_refuses(self):
        for f in (replace(self.frontier(), certified_end_ms=101*DAY+1),
                self.frontier(instrument=Instrument('BTCUSDT', 'SWAP', 'BTC', 'USDT'))):
            with self.assertRaises(QualificationError):r.window_plan(f, now_ms=200*DAY)

    def test_scope_is_exact_six_and_never_failed_a1_or_book_backfill(self):
        self.assertEqual(len(r.ELIGIBLE), 6)
        self.assertNotIn('okx_nonbook_history_v1', r.ELIGIBLE)
        self.assertNotIn('okx_eth_coin_derivatives_v1', r.ELIGIBLE)
        self.assertNotIn('okx_orderbook_v1', r.ELIGIBLE)

    def test_f3y_certificate_is_fixed_and_has_all_three_existing_environments(self):
        self.assertEqual(len(r.F3Y_AUDIT), 64)
        self.assertEqual(r.ENVIRONMENTS, {'bobby/.venv', 'bobby/.venv-hmd-reader', 'thanhvuong/.venv'})


if __name__ == '__main__':unittest.main()
