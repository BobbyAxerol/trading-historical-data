import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.lifecycle import normalize_expiries


def fixture():
    return dict(path='/api/v5/public/delivery-exercise-history', params=dict(instType='OPTION', instFamily='ETH-USD'),
        observed_at_ms=1794200000000, rows=[dict(ts='1794124800000', details=[
            dict(insId='ETH-USD-261108-2000-C', type='exercised', px='2235.7612653382866148')])])


class LifecycleTests(unittest.TestCase):
    def test_observed_fixing_not_coin_premium_or_invented_payoff(self):
        row = next(normalize_expiries(fixture(), source_sha256='a'*64))
        self.assertEqual(row['fixing_index_price'], '2235.7612653382866148')
        self.assertEqual(row['fixing_price_ccy'], 'USD')
        self.assertEqual(row['settlement_ccy'], 'ETH')
        self.assertIsNone(row['payoff_amount'])
        self.assertFalse(row['contract_factors_known'])

    def test_conflicting_identity_date_and_duplicate_reject(self):
        for change in ('date', 'duplicate'):
            doc = fixture()
            if change == 'date':
                doc['rows'][0]['details'][0]['insId'] = 'ETH-USD-261107-2000-C'
            else:
                doc['rows'][0]['details'] *= 2
            with self.subTest(change=change), self.assertRaises(QualificationError):
                list(normalize_expiries(doc, source_sha256='a'*64))
