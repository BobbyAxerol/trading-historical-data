"""Independent digest oracle fixtures; no market payload/DB/native codecs."""
from copy import deepcopy
from decimal import Decimal
import math
import random
import unittest
from unittest.mock import patch

from collectors.okx.history_storage import TEXT,NUMERIC
from collectors.okx.nonbook_archive import market_digest
from tools.okx_overnight.a1_prepared_digest import PreparedMarketDigest,token


def example():
    row={key:None for key in TEXT+NUMERIC}
    row.update(venue='OKX',entity='OKX_GLOBAL_PUBLIC',series_kind='trades',
        instrument='ETH-USD-261225-3000-C',event_ts_ms=1791200000000,
        known_from_ms=1791200000000,observed_at_ms=1794000000000,
        capacity_observed=False,price=Decimal('0.012300000000000000'),
        quantity=Decimal('1.000000000000000000000001'),trade_id='1',
        event_key='a'*64,aggressor_side='buy',native_quantity_unit='CONTRACTS',
        source_sha256='b'*64,raw_json='{"source":"fixture"}')
    return row


class PreparedDigestTests(unittest.TestCase):
    def test_full_row_equivalence_and_no_input_mutation(self):
        row=example();before=deepcopy(row);compiled=PreparedMarketDigest(row)
        self.assertEqual(compiled(row),market_digest(row))
        self.assertEqual(row,before)
        self.assertIsNotNone(compiled.fixed)

    def test_all_schema_fields_mutated_independently_match_reference(self):
        row=example();compiled=PreparedMarketDigest(row)
        for key in row:
            original=row[key]
            value=(Decimal('0.000000000000000000000001') if key in NUMERIC else
                not original if type(original) is bool else original+1 if type(original) is int else
                'changed\\"\n\u1ec7' if isinstance(original,str) else 'non-null')
            changed=dict(row,**{key:value})
            with self.subTest(key=key):self.assertEqual(compiled(changed),market_digest(changed))

    def test_provenance_is_excluded_only_as_in_original_policy(self):
        row=example();compiled=PreparedMarketDigest(row)
        changed=dict(row,source_sha256='f'*64,observed_at_ms=1,raw_json='x'*70000)
        self.assertEqual(compiled(changed),market_digest(row))
        changed['known_from_ms']+=1
        self.assertEqual(compiled(changed),market_digest(changed))
        self.assertNotEqual(compiled(changed),market_digest(row))

    def test_schema_add_remove_or_new_nonnull_fixed_field_uses_reference(self):
        row=example();compiled=PreparedMarketDigest(row)
        changes=[dict(row,extra_field='observed'),dict(row,volume=Decimal('4.2'))]
        removed=dict(row);del removed['rate_role'];changes.append(removed)
        for changed in changes:
            with patch('tools.okx_overnight.a1_prepared_digest.market_digest',wraps=market_digest) as ref:
                self.assertEqual(compiled(changed),market_digest(changed));ref.assert_called_once()

    def test_unicode_escapes_decimal_lexemes_and_signed_zero(self):
        row=example();compiled=PreparedMarketDigest(row)
        for number in ('0','-0','0.000','-0.000','1E-24','1E+12','12345678901234.123456789012345678901234'):
            changed=dict(row,price=Decimal(number),instrument='ETH\\"\n\u1ec7\U0001f680')
            with self.subTest(number=number):self.assertEqual(compiled(changed),market_digest(changed))
        self.assertEqual(token(Decimal('-0.000')),b'"-0"')
        unknown=dict(row,extra_decimal=Decimal('0'))
        compiled=PreparedMarketDigest(unknown);unknown['extra_decimal']=Decimal('-0')
        self.assertEqual(compiled(unknown),market_digest(unknown))

    def test_bars_all_numeric_fields_and_legitimate_nullable_changes(self):
        row=example();row.update(series_kind='bars',trade_id=None,price=None,quantity=None,bar='1m')
        for key in ('open','high','low','close','volume','volume_ccy','volume_quote'):row[key]=Decimal('1.1')
        compiled=PreparedMarketDigest(row)
        for key in NUMERIC:
            changed=dict(row,**{key:None})
            self.assertEqual(compiled(changed),market_digest(changed))

    def test_nonfinite_float_exception_matches_reference_not_false_hash(self):
        row=example();compiled=PreparedMarketDigest(row)
        for value in (math.nan,math.inf,-math.inf):
            changed=dict(row,price=value)
            with self.assertRaises(ValueError):market_digest(changed)
            with self.assertRaises(ValueError):compiled(changed)
        changed=dict(row,price=0.125)
        self.assertEqual(compiled(changed),market_digest(changed))

    def test_no_history_cache_and_constants_bounded(self):
        row=example();compiled=PreparedMarketDigest(row);before=deepcopy(vars(compiled))
        rng=random.Random(123)
        for index in range(300):
            changed=dict(row,instrument='ETH-USD-'+str(index),trade_id=str(index),
                price=Decimal(rng.randrange(1,100000)).scaleb(-6),
                quantity=Decimal(rng.randrange(1,100000)).scaleb(-24),
                event_ts_ms=row['event_ts_ms']+index,event_key=format(index,'064x'))
            self.assertEqual(compiled(changed),market_digest(changed))
        self.assertEqual(vars(compiled),before)
        huge=dict(row,entity='x'*65537);fallback=PreparedMarketDigest(huge)
        self.assertIsNone(fallback.fixed);self.assertEqual(fallback(huge),market_digest(huge))

    def test_unknown_container_does_not_cache_mutable_state(self):
        row=example();row['unexpected']=['fixture'];compiled=PreparedMarketDigest(row)
        self.assertIsNone(compiled.fixed)
        row['unexpected'].append('changed')
        self.assertEqual(compiled(row),market_digest(row))
