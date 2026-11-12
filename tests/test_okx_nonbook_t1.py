import io
from pathlib import Path
import tempfile
import unittest
import zipfile

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_t1 import inspect_zip


class PilotTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'sample.zip'
    def make(self,body,name='public.csv'):
        with zipfile.ZipFile(self.path,'w',zipfile.ZIP_DEFLATED) as z:z.writestr(name,body)
    def test_reads_every_row_and_crc_without_claiming_semantics(self):
        self.make('时间,price\n1,2\n3,4\n')
        result=inspect_zip(self.path,guard=lambda:None)
        self.assertEqual(result['rows'],2);self.assertEqual(result['members'][0]['header'],['时间','price'])
        self.assertTrue(result['all_member_crc_eof_checked'])
        self.assertFalse(result['schema_units_qualified']);self.assertFalse(result['rest_overlap_qualified'])
    def test_rejects_unsafe_and_oversized_or_mismatched_rows(self):
        for body,name in [('a,b\n1,2\n','../bad.csv'),('a,b\n1\n','good.csv'),
                          ('a\n'+'x'*65537+'\n','good.csv'),('a,a\n1,2\n','good.csv')]:
            with self.subTest(name=name,body=body[:20]):
                self.make(body,name)
                with self.assertRaises(QualificationError):inspect_zip(self.path,guard=lambda:None)
    def test_row_cap_applies_before_qualification(self):
        self.make('a,b\n1,2\n3,4\n')
        with self.assertRaisesRegex(QualificationError,'ROW_CAP'):
            inspect_zip(self.path,guard=lambda:None,max_rows=1)
    def test_no_extracted_csv_or_numeric_part_created(self):
        self.make('a,b\n1,2\n');inspect_zip(self.path,guard=lambda:None)
        self.assertEqual(list(self.path.parent.iterdir()),[self.path])
    def test_empty_header_or_no_rows_not_confirmed_empty_market(self):
        for data in ('','a,b\n'):
            self.make(data)
            with self.assertRaises(QualificationError):inspect_zip(self.path,guard=lambda:None)
    def test_corrupt_zip_crc_not_accepted(self):
        self.path.write_bytes(b'PK\x03\x04corrupt')
        with self.assertRaises(zipfile.BadZipFile):inspect_zip(self.path,guard=lambda:None)


if __name__=='__main__':unittest.main()
