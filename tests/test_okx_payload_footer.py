"""Real tiny Parquet reproduction of lean-vs-global inventory, no market IO."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest
from tools.okx_overnight.f3_payload_footer import verify

class FooterTests(unittest.TestCase):
    def setUp(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self.folder=tempfile.TemporaryDirectory();self.path=Path(self.folder.name)/'fixture.parquet'
        pq.write_table(pa.table({'value':[1,2,3,4,5,6]}),self.path,row_group_size=2)
        self.footer=pq.read_metadata(self.path)
        self.full=[dict(rows=2,minimum=i*2) for i in range(3)]
        self.lean={1:self.full[1]};self.member=[1]

    def tearDown(self):self.folder.cleanup()

    def test_real_lean_view_is_not_whole_file_group_count(self):
        self.assertNotEqual(self.footer.num_row_groups,len(self.lean))
        value=verify(self.footer,self.full,self.lean,self.member)
        self.assertEqual((value['physical_groups'],value['selected_groups'],value['rows']),(3,1,6))
        self.assertFalse(value['original_payload_hashed'])

    def test_missing_full_physical_group_refuses(self):
        with self.assertRaisesRegex(ValueError,'FULL_PINNED_DAY'):verify(self.footer,self.full[:2],self.lean,self.member)

    def test_wrong_rows_even_in_unselected_group_refuses(self):
        full=deepcopy(self.full);full[0]['rows']=3
        with self.assertRaisesRegex(ValueError,'ALL_PHYSICAL_GROUP'):verify(self.footer,full,self.lean,self.member)

    def test_changed_lean_metadata_refuses(self):
        with self.assertRaisesRegex(ValueError,'METADATA_MATCHES'):verify(self.footer,self.full,{1:dict(rows=2,minimum=99)},self.member)

    def test_extra_lean_group_refuses(self):
        with self.assertRaisesRegex(ValueError,'SELECTED_GROUP_KEYS'):verify(self.footer,self.full,{0:self.full[0],1:self.full[1]},self.member)

    def test_unknown_negative_boolean_or_duplicate_group_refuses(self):
        for groups in ([-1],[3],[True],[1,1]):
            with self.subTest(groups=groups),self.assertRaises(ValueError):verify(self.footer,self.full,self.lean,groups)

    def test_missing_rows_refuses(self):
        full=deepcopy(self.full);del full[0]['rows']
        with self.assertRaises(ValueError):verify(self.footer,full,self.lean,self.member)

    def test_all_groups_can_be_selected_without_special_case(self):
        value=verify(self.footer,self.full,dict(enumerate(self.full)),[0,1,2])
        self.assertEqual(value['selected_groups'],3)

if __name__=='__main__':unittest.main()
