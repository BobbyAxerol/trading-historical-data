"""Tiny metadata-order oracle only: no native codecs, DB or market payload."""
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_arrow_finalize import OrderedKeys


class OrderingTests(unittest.TestCase):
    def row(self, trade='1', **changes):
        values=dict(kind='trades', instrument='ETH-USDT-SWAP', bar=None,
            unit='CONTRACTS', stamp=1000, trade=trade, event='a'*64)
        values.update(changes)
        return tuple(values.values())

    def test_numeric_trade_order_not_lexical_or_float(self):
        tracker=OrderedKeys()
        for trade in ('1', '9', '10', '9007199254740993', '9007199254740994', '9'*128):
            key,current,unit=tracker.check(self.row(trade))
            self.assertEqual(current[1:3], (len(trade), trade)); self.assertEqual(unit, 'CONTRACTS')

    def test_event_tiebreak_and_timestamp_are_both_checked(self):
        tracker=OrderedKeys(); tracker.check(self.row(event='a'*64))
        tracker.check(self.row(event='b'*64)); tracker.check(self.row(stamp=1001))
        for row in (self.row(stamp=1001), self.row(stamp=999), self.row(stamp=1001, event='0'*64)):
            with self.assertRaisesRegex(QualificationError, 'CANONICAL_ORDER'): tracker.check(row)

    def test_series_order_global_not_just_adjacent_row_key(self):
        tracker=OrderedKeys(); tracker.check(self.row(kind='bars', bar='1m', trade=None))
        tracker.check(self.row())
        with self.assertRaisesRegex(QualificationError, 'GLOBAL_SERIES_ORDER'):
            tracker.check(self.row(kind='bars', bar='1m', trade=None, stamp=2000))

    def test_native_unit_changes_stop_within_one_series(self):
        tracker=OrderedKeys(); tracker.check(self.row())
        with self.assertRaisesRegex(QualificationError, 'NATIVE_UNIT_REVISION'):
            tracker.check(self.row('2', unit='ETH'))

    def test_absent_unit_and_trade_keep_original_sentinel(self):
        _, current, unit=OrderedKeys().check(self.row(kind='index', trade=None, unit=None))
        self.assertEqual(current[1:3], (1, '0')); self.assertEqual(unit, 'NO_QUANTITY_FIELD')

    def test_bad_types_and_trade_width_are_rejected(self):
        for changes in (dict(stamp=True), dict(stamp=-1), dict(instrument=''), dict(kind='unknown'),
                dict(event='z'*64), dict(bar=1), dict(unit=False), dict(trade='01'),
                dict(trade='-1'), dict(trade='1'*129), dict(trade=1)):
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                OrderedKeys().check(self.row(**changes))
