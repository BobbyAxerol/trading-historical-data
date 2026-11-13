import unittest

from collectors.okx.venue_bars import DAY
from collectors.okx.venue_inventory import inventory


def registry(kind,identity,family=''):
    return dict(instType=kind,instId=identity,instFamily=family,instCategory='1',state='live',
        listTime='1767225600000',expTime='1798185600000' if kind=='FUTURES' else '')


class VenueInventoryTests(unittest.TestCase):
    def sample(self):
        return dict(SPOT=[registry('SPOT','ETH-USDT')],
            SWAP=[registry('SWAP','ETH-USDT-SWAP','ETH-USDT')],
            FUTURES=[registry('FUTURES','ETH-USD-261225','ETH-USD')])

    def test_separate_native_products_presets_and_explicit_membership_caveat(self):
        result=inventory(self.sample(),floor_ms=1767225600000,end_ms=1767225600000+DAY)
        self.assertEqual(result['current_daily_counts'],dict(SPOT=1,SWAP=1,FUTURES=1))
        self.assertEqual(result['naive_daily_rest_ceiling_requests'],3)
        self.assertEqual(result['naive_minute_rest_ceiling_requests'],15)
        self.assertEqual(result['universes']['top25_usdt_swap_previous_close']['lag_closed_days'],1)
        self.assertIn('ETH-USD-261225',result['minute_instruments'])
        self.assertFalse(result['historical_universe_proof_verified']);self.assertEqual(result['runtime_writes'],0)

    def test_missing_core_ids_reported_not_silently_substituted(self):
        result=inventory(self.sample(),floor_ms=1767225600000,end_ms=1767225600000+DAY)
        self.assertIn('BTC-USDT-SWAP',result['unavailable_binance_core_ids'])
        self.assertNotIn('BTC-USDT-SWAP',result['minute_instruments'])

    def test_requires_all_catalogues_and_exact_closed_day_window(self):
        for changes in [dict(floor_ms=True),dict(end_ms=1767225600000+1),dict(floor_ms=1767225600000+DAY)]:
            args=dict(floor_ms=1767225600000,end_ms=1767225600000+DAY)|changes
            with self.assertRaises(ValueError):inventory(self.sample(),**args)
        with self.assertRaises(ValueError):inventory({},floor_ms=1767225600000,end_ms=1767225600000+DAY)


if __name__=='__main__':unittest.main()
