"""Tiny pure metadata tests, NOT original/private/public data acceptance."""
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.f_finish_f2_union import merge_ranges,_part,PREFIX

M=60000


class F2UnionMetadataTests(unittest.TestCase):
    def test_adjacent_ranges_merge_but_real_holes_remain_explicit(self):
        self.assertEqual(merge_ranges([(2*M,3*M,1,1,0),(0,M,1,1,0),(M,2*M,1,1,0),
            (4*M,5*M,1,1,0)]),[[0,3*M,3,3,0],[4*M,5*M,1,1,0]])

    def test_overlap_missing_boolean_and_unbounded_metadata_refuse(self):
        for values in ([(0,2*M,2,2,0),(M,3*M,2,2,0)],[(0,M,1,0,1)],
                       [(False,M,1,1,0)],[(0,M,1,1,0)]*8193):
            with self.subTest(count=len(values)),self.assertRaises(QualificationError):merge_ranges(values)

    def test_absolute_traversal_other_family_and_nonpublic_parts_refuse_before_io(self):
        for value in ('/tmp/p.parquet','../state/p.parquet','crypto/okx/metrics/a.parquet',
                      'crypto/okx/ohlcv/../../state/a.parquet','crypto/okx/ohlcv/x\\y.parquet'):
            with self.subTest(value=value),self.assertRaises(QualificationError):_part(Path('/tmp'),value)

    def test_new_candidate_part_prefix_cannot_be_guessed_or_shortened(self):
        for value in ('crypto/okx/ohlcv/other/x.parquet',PREFIX+'/x.parquet',PREFIX+'/x/y/z.parquet'):
            with self.subTest(value=value),self.assertRaises(QualificationError):
                _part(Path('/tmp'),value,prefix=PREFIX)


if __name__=='__main__':unittest.main()
