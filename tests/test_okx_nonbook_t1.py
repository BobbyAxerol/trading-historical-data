import io
from pathlib import Path
import tempfile
import unittest
import zipfile
from decimal import Decimal

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_t1 import inspect_zip
from collectors.okx.nonbook_t1_capture import PROFILES,compare_overlap,crosscheck_params
from collectors.okx.nonbook_archive import normalize_record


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

    def test_exact_observed_profiles_preserve_source_not_false_clob_claim(self):
        profile=PROFILES['1'];profile.validate()
        values=['ETH-USD-261225-2500-C','9007199254740993','buy','0.002','53.0','1793462400278','0']
        item=dict(inst_type='OPTION',scope='ETH-USD',bucket_ms=1793462400000,logical_file_key='a'*64)
        row=normalize_record(values,profile,item,observed_ms=1794462400000,raw_sha256='b'*64,
            member_name='public.csv',member_row_ordinal=1,source_row_ordinal=1)
        self.assertEqual(row['quantity'],Decimal('53'));self.assertEqual(row['native_quantity_unit'],'CONTRACTS')
        self.assertEqual(row['trade_id'],'9007199254740993')
        self.assertEqual(row['mechanism'],'UNKNOWN_ARCHIVE_EXECUTION_MECHANISM')
        self.assertIn('"source":"0"',row['raw_json'])

    def test_trade_overlap_requires_native_id_timestamp_side_size_and_price(self):
        item=dict(module='1',inst_type='SWAP')
        sample=dict(instrument_name='ETH-USD-SWAP',trade_id='9007199254740993',created_time='1793462400278',
            side='buy',price='2500.010',size='53.0',source='0')
        row=dict(instId=sample['instrument_name'],tradeId=sample['trade_id'],ts=sample['created_time'],
            side='buy',px='2500.01',sz='53',source='0')
        self.assertEqual(compare_overlap(item,sample,[row])['native_quantity_unit'],'CONTRACTS')
        for field,value in [('sz','54'),('side','sell'),('ts','1793462400279'),('source','1')]:
            with self.subTest(field=field),self.assertRaises(QualificationError):
                compare_overlap(item,sample,[dict(row,**{field:value})])
        self.assertEqual(crosscheck_params(item,sample)[1]['after'],'9007199254740994')

    def test_candle_overlap_checks_all_volumes_and_closed_state(self):
        item=dict(module='2',inst_type='OPTION')
        sample=dict(instrument_name='ETH-USD-261225-2500-P',open_time='1793462400000',open='0.1',high='0.2',
            low='0.1',close='0.15',vol='53',vol_ccy='5.3',vol_quote='13000',confirm='1')
        data=[sample[k] for k in ('open_time','open','high','low','close','vol','vol_ccy','vol_quote','confirm')]
        self.assertEqual(compare_overlap(item,sample,[data])['matched_records'],1)
        for index,value in ((5,'5.3'),(7,'13001'),(8,'0')):
            broken=data.copy();broken[index]=value
            with self.subTest(index=index),self.assertRaises(QualificationError):compare_overlap(item,sample,[broken])

    def test_source_unknown_header_is_not_silently_aliased(self):
        self.assertEqual(PROFILES['2'].header[8],'open_time')
        PROFILES['2'].validate()
        from dataclasses import replace
        with self.assertRaises(QualificationError):replace(PROFILES['2'],columns=tuple('bad' for _ in range(10))).validate()


if __name__=='__main__':unittest.main()
