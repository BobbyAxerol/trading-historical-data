"""Pure exact/unit/universe tests; no fetch or release."""
from decimal import Decimal
import unittest
from collectors.okx.venue_bars import (Instrument,normalize_candle,normalize_open_interest,
    normalize_ratio,rank_daily_universe,crypto_registry_scope,DAY)

STAMP=1767225600000


class VenueBarsTests(unittest.TestCase):
    def row(self,product='SWAP',**changes):
        identity=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT') if product=='SWAP' else Instrument('ETH-USDT','SPOT','ETH','USDT')
        values=[str(STAMP),'2500','2502','2499','2501','10','2','5002','1']
        return normalize_candle(values,identity,interval='1Dutc',observed_ms=STAMP+DAY,source_sha256='a'*64)|changes

    def test_derivative_volume_is_base_not_contracts(self):
        row=self.row();self.assertEqual((row['volume'],row['volume_native'],row['quote_volume']),
                                     (Decimal('2'),Decimal('10'),Decimal('5002')))
        self.assertEqual(row['volume_native_unit'],'CONTRACTS');self.assertIsNone(row['number_of_trades'])

    def test_spot_base_and_quote_are_separate(self):
        row=self.row('SPOT');self.assertEqual(row['volume'],Decimal('10'));self.assertEqual(row['quote_volume'],Decimal('5002'))

    def test_delivery_has_own_native_id_and_expiry(self):
        inst=Instrument('ETH-USDT-261225','FUTURES','ETH','USDT',1798185600000).validate()
        self.assertEqual(inst.inst_type,'FUTURES')
        for bad in [Instrument('ETH-USDT-261225','SWAP','ETH','USDT'),Instrument('ETH-USDT-261225','FUTURES','ETH','USDT')]:
            with self.assertRaises(ValueError):bad.validate()

    def test_confirmed_price_and_quote_validation(self):
        inst=Instrument('ETH-USDT','SPOT','ETH','USDT')
        base=[str(STAMP),'2500','2502','2499','2501','10','5002','5002','1']
        for index,value in [(2,'2400'),(5,'-1'),(7,'NaN'),(8,'bad')]:
            bad=base.copy();bad[index]=value
            with self.assertRaises(ValueError):normalize_candle(bad,inst,interval='1m',observed_ms=STAMP+60000,source_sha256='a'*64)
        base[-1]='0';self.assertIsNone(normalize_candle(base,inst,interval='1m',observed_ms=STAMP+60000,source_sha256='a'*64))

    def test_open_interest_separate_contract_coin_usd_units(self):
        row=normalize_open_interest([str(STAMP),'10','2','5002'],Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
            period='5m',observed_ms=STAMP+300000,source_sha256='a'*64)
        self.assertEqual((row['sum_open_interest'],row['open_interest_contracts'],row['sum_open_interest_value']),
                         (Decimal('2'),Decimal('10'),Decimal('5002')))
        self.assertIsNone(row['count_long_short_ratio'])
        with self.assertRaises(ValueError):normalize_open_interest([str(STAMP+1),'10','2','5002'],
            Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),period='5m',observed_ms=STAMP+300000,source_sha256='a'*64)

    def test_native_ratios_keep_exact_precision_and_population(self):
        inst=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')
        row=normalize_ratio([str(STAMP),'3.5411587135725067'],inst,kind='account_long_short',
            period='5m',observed_ms=STAMP+300000,source_sha256='a'*64)
        self.assertEqual(row['value'],Decimal('3.5411587135725067'))
        self.assertEqual(row['metric'],'count_long_short_ratio')
        self.assertIn('NOT_BINANCE',row['metric_definition'])
        for kind in ('taker_volume','unknown'):
            with self.assertRaises(ValueError):normalize_ratio([str(STAMP),'3'],inst,kind=kind,
                period='5m',observed_ms=STAMP+300000,source_sha256='a'*64)

    def test_future_metric_and_forged_source_context_reject(self):
        inst=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')
        for args in (dict(observed_ms=STAMP-1,source_sha256='a'*64),dict(observed_ms=STAMP,source_sha256='bad')):
            with self.assertRaises(ValueError):normalize_open_interest([str(STAMP),'10','2','5002'],inst,period='5m',**args)

    def test_registry_excludes_equities_unknown_products_and_quote_mismatch(self):
        original=dict(instId='ETH-USDT-SWAP',instFamily='ETH-USDT',instType='SWAP',
            instCategory='1',state='live',listTime=str(STAMP))
        records=[original,original|dict(instId='AAPL-USDT-SWAP',instFamily='AAPL-USDT',instCategory='3'),
            original|dict(instId='ETH-USD_UM_XPERP-310912',instFamily='ETH-USD_UM_XPERP'),
            original|dict(instId='BTC-USD-SWAP',instFamily='BTC-USD')]
        scope=crypto_registry_scope(records,inst_type='SWAP')
        self.assertEqual([x.inst_id for x in scope['instruments']],['ETH-USDT-SWAP'])
        self.assertEqual(len(scope['excluded']),3);self.assertFalse(scope['historical_universe_proof_verified'])
        with self.assertRaises(ValueError):crypto_registry_scope([original,original],inst_type='SWAP')

    def test_coin_delivery_not_renamed_usdt_or_inferred_from_xperp(self):
        record=dict(instId='ETH-USD-261225',instFamily='ETH-USD',instType='FUTURES',
            instCategory='1',state='live',listTime=str(STAMP),expTime='1798185600000')
        scope=crypto_registry_scope([record],inst_type='FUTURES')
        self.assertEqual(scope['instruments'][0].quote,'USD')
        self.assertEqual(scope['instruments'][0].expiry_ms,1798185600000)

    def test_universe_is_point_in_time_and_keeps_membership_caveat(self):
        row=self.row();result=rank_daily_universe([row],decision_ms=STAMP+DAY,top_n=400)
        self.assertEqual(result['symbols'],['ETH-USDT-SWAP']);self.assertFalse(result['historical_universe_proof_verified'])
        for bad in [row|dict(time=STAMP+DAY),row|dict(known_from_ms=STAMP+DAY+1)]:
            with self.assertRaises(ValueError):rank_daily_universe([bad],decision_ms=STAMP+DAY,top_n=400)
        with self.assertRaises(ValueError):rank_daily_universe([row,row],decision_ms=STAMP+DAY,top_n=400)


if __name__=='__main__':unittest.main()
