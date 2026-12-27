"""Tiny stdlib fixtures only; no market data, codec, audit or publication."""
import unittest

from tools.okx_overnight.night_n2_venue import intervals, frozen_mask
from tools.okx_overnight.night_n2 import N2Error, digest


class VenueMathTests(unittest.TestCase):
    def test_gaps_are_not_filled_or_whole_history_claimed(self):
        result = intervals([0, 300000, 900000], 300000)
        self.assertEqual(result['missing_internal'], 1)
        self.assertEqual(result['gaps'], [dict(start_ms=600000, end_ms=900000, missing=1)])
        self.assertEqual(result['rows'], 3)
        self.assertFalse(result['source_history_complete'])

    def test_no_arbitrary_funding_8h_cadence(self):
        result = intervals([1, 9000, 11000], None)
        self.assertIsNone(result['missing_internal'])
        self.assertEqual(result['funding_cadence'], 'NATIVE_SETTLEMENT_NO_FORCED_8H')

    def test_duplicate_unsorted_offgrid_and_empty(self):
        for values in ([0, 0], [300000, 0], [1, 300000]):
            with self.assertRaises(N2Error): intervals(values, 300000)
        self.assertEqual(intervals([], 300000)['rows'], 0)

    def test_frozen_mask_is_exact_whole_series_not_row_selection(self):
        pairs = [(f'{i:064x}', f'C{i}-USDT') for i in range(70)]
        activation = dict(inputs=dict(mask70=[list(p) for p in pairs], mask70_sha256=digest(pairs)))
        coverage = dict(quarantined=[dict(binding=b, request=dict(instrument=dict(inst_id=s)))
                                     for b, s in pairs])
        self.assertEqual(len(frozen_mask(activation, coverage)), 70)
        coverage['quarantined'][-1]['request']['instrument']['inst_id'] = 'OTHER-USDT'
        with self.assertRaises(N2Error): frozen_mask(activation, coverage)

    def test_mask_cannot_expand_after_an_audit_failure(self):
        with self.assertRaises(N2Error): frozen_mask(dict(inputs=dict(mask70=[], mask70_sha256=digest([]))),
                                                    dict(quarantined=[]))


if __name__ == '__main__':
    unittest.main()
