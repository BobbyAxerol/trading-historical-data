"""Generated decode-bound arithmetic, never original/native acceptance."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f3_payload as p


class PayloadTests(unittest.TestCase):
    def records(self):return [dict(instrument='ETH-USD-261009-2050-C',groups=4,decoded_bytes=8*p.MIB) for _ in range(3)]
    def forecast(self,records=None,**kwargs):
        return p.forecast(self.records() if records is None else records,
            first_day_payload_bytes=kwargs.get('first',128*p.MIB),
            two_day_payload_bytes=kwargs.get('both',256*p.MIB))

    def test_original_file_sizes_not_tiny_returned_rows(self):
        value=self.forecast()
        self.assertEqual(value['decode_reserved_bytes'],32*p.GIB)
        self.assertEqual(value['two_day_payload_bytes'],256*p.MIB)
        self.assertFalse(value['returned_row_size_used']);self.assertFalse(value['consumer_released'])

    def test_larger_real_buffers_raise_reserve_with_pilot_and_all_constructor_passes(self):
        rows=[dict(instrument='ETH-USD-261009-2050-C',groups=1024,decoded_bytes=1024*p.MIB) for _ in range(3)]
        value=self.forecast(rows)
        self.assertEqual(value['decode_reserved_bytes'],64*p.GIB)
        self.assertEqual(value['constructor_passes_per_witness'],8)

    def test_unfitted_repeated_decodes_refuse_before_full_replay(self):
        rows=[dict(instrument='ETH-USD-261009-2050-C',groups=4096,decoded_bytes=4096*p.MIB) for _ in range(3)]
        with self.assertRaisesRegex(QualificationError,'HEADROOM'):self.forecast(rows)

    def test_missing_extra_or_empty_case_refuses(self):
        for items in ([],self.records()[:2],[*self.records(),self.records()[0]]):
            with self.subTest(length=len(items)),self.assertRaises(QualificationError):self.forecast(items)

    def test_unknown_unbounded_or_float_group_cost_is_not_zero(self):
        for change in (dict(groups=True),dict(groups=0),dict(decoded_bytes=1.0),
                dict(decoded_bytes=33*p.MIB),dict(groups=65537),dict(instrument='')):
            rows=deepcopy(self.records());rows[0].update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):self.forecast(rows)

    def test_adjacent_original_days_must_both_have_real_positive_bytes(self):
        for args in (dict(first=0),dict(first=256*p.MIB),dict(both=1.0),dict(both=17*p.GIB)):
            with self.subTest(args=args),self.assertRaises(QualificationError):self.forecast(**args)


if __name__=='__main__':unittest.main()
