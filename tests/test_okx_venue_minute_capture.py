from dataclasses import replace
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from collectors.okx.catalog import QualificationError, bucket_ms
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_minute_capture import CaptureLimits, convert_archive, minute_schema

START=int(bucket_ms('2026-10-01','2'))
DAY=86400000
HEADER='instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm'
SWAP=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')


class VenueMinuteCaptureTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.raw=self.root/'source.zip'
        self.output=self.root/'candidate';self.guards=0

    def guard(self):self.guards+=1

    def rows(self,count=5):
        return [f'ETH-USDT-SWAP,2,3,1,2.5,17,0.17,0.412345678901234567890123,{START+i*MINUTE},1'
                for i in range(count)]

    def write(self,rows=None,*,header=HEADER,name='native.csv'):
        data=header+'\n'+'\n'.join(self.rows() if rows is None else rows)+'\n'
        with zipfile.ZipFile(self.raw,'w',compression=zipfile.ZIP_STORED) as writer:
            writer.writestr(name,data)

    def run_capture(self,**changes):
        item=dict(module='2',inst_type='SWAP',scope='ETH-USDT',aggregation='daily',
                  bucket_ms=START,logical_file_key='d'*64)
        args=dict(instruments=[SWAP],selections=[dict(symbol=SWAP.inst_id,inst_type='SWAP',
            start_ms=START,end_ms=START+5*MINUTE)],observed_ms=START+DAY,
            raw_sha256=hashlib.sha256(self.raw.read_bytes()).hexdigest(),guard=self.guard,
            limits=replace(CaptureLimits(),group_rows=2))
        args.update(changes)
        item=args.pop('item',item)
        return convert_archive(self.raw,item,self.output,**args)

    def test_exact_native_numeric_multi_group_crc_samples_and_no_release(self):
        import pyarrow.parquet as pq
        self.write();before=self.raw.read_bytes()
        result=self.run_capture()
        self.assertEqual(result['counts']['selected_rows'],5)
        self.assertEqual(result['counts']['row_groups'],3)
        self.assertEqual(result['coverage'][SWAP.inst_id]['missing_minutes'],0)
        self.assertTrue(result['source_eof_crc_verified'])
        self.assertTrue(result['all_group_exact_readback'])
        self.assertFalse(result['native_rest_overlap_verified'])
        self.assertFalse(result['consumer_released'])
        self.assertEqual(result['overlap_samples'][0]['native_candle'][5:8],
                         ['17','0.17','0.412345678901234567890123'])
        with pq.ParquetFile(self.output/'part.parquet') as reader:
            self.assertTrue(reader.schema_arrow.equals(minute_schema(),check_metadata=True))
            row=reader.read(use_threads=False).to_pylist()[0]
        self.assertEqual(row['volume'],Decimal('0.17'))
        self.assertEqual(row['volume_native'],Decimal(17))
        self.assertEqual(row['quote_volume'],Decimal('0.412345678901234567890123'))
        self.assertEqual(row['series_kind'],'minute')
        self.assertEqual(json.loads(row['raw_json'])['source_row_ordinal'],1)
        self.assertEqual(self.raw.read_bytes(),before)
        self.assertGreater(self.guards,0)

    def test_gap_is_reported_not_filled_or_accepted(self):
        self.write(self.rows()[:1]+self.rows()[2:])
        result=self.run_capture()
        self.assertEqual(result['counts']['selected_rows'],4)
        self.assertEqual(result['coverage'][SWAP.inst_id]['missing_minutes'],1)
        self.assertEqual(result['coverage'][SWAP.inst_id]['first_gaps'],
                         [[START+MINUTE,START+2*MINUTE]])

    def test_identical_duplicate_deduped_different_value_stops(self):
        rows=self.rows();self.write(rows+[rows[0]])
        result=self.run_capture()
        self.assertEqual(result['counts']['duplicate_rows'],1)
        self.assertEqual(result['counts']['selected_rows'],5)
        other=self.root/'other';self.output=other
        self.write(rows+[rows[0].replace(',2.5,',',2.6,')])
        with self.assertRaisesRegex(QualificationError,'CONFLICTING_DUPLICATE'):
            self.run_capture()
        self.assertFalse((other/'result.json').exists())

    def test_selection_does_not_reencode_accepted_prefix(self):
        self.write()
        result=self.run_capture(selections=[dict(symbol=SWAP.inst_id,inst_type='SWAP',
            start_ms=START+2*MINUTE,end_ms=START+5*MINUTE)])
        self.assertEqual(result['counts']['selected_rows'],3)
        self.assertEqual(result['counts']['unselected_rows'],2)
        self.assertEqual(result['parts'][0]['min_ms'],START+2*MINUTE)

    def test_schema_change_and_unknown_families_are_not_silent_fallbacks(self):
        self.write(header=HEADER.replace('vol_quote','quote_volume'))
        with self.assertRaisesRegex(QualificationError,'SCHEMA_CHANGED'):self.run_capture()
        self.assertFalse((self.output/'result.json').exists())

    def test_exact_precision_overflow_stops_without_receipt(self):
        import pyarrow as pa
        self.write([row.replace(',17,',',1720715375230781,') for row in self.rows()])
        with self.assertRaises(pa.ArrowInvalid):self.run_capture()
        self.assertFalse((self.output/'result.json').exists())
        self.assertTrue(self.raw.exists())

    def test_bad_crc_keeps_source_and_never_commits_cursor_receipt(self):
        self.write();content=self.raw.read_bytes()
        # Only fixture mutation: maintain compressed length, deliberately stale CRC.
        corrupted=content.replace(b',2.5,17,',b',2.6,17,',1)
        # zipfile can produce the corruption without creating project/runtime data.
        with self.raw.open('r+b') as handle:
            handle.write(corrupted)
        with self.assertRaises(zipfile.BadZipFile):self.run_capture()
        self.assertFalse((self.output/'result.json').exists())
        self.assertEqual(self.raw.read_bytes(),corrupted)

    def test_unsafe_zip_member_rejected_no_extraction(self):
        self.write(name='../escape.csv')
        with self.assertRaisesRegex(QualificationError,'SAFE_ZIP'):self.run_capture()
        self.assertFalse((self.root.parent/'escape.csv').exists())

    def test_expanded_read_and_record_caps_are_finite(self):
        self.write()
        with self.assertRaisesRegex(QualificationError,'RECORD_CAP'):
            self.run_capture(limits=replace(CaptureLimits(),records=2))
        self.assertFalse((self.output/'result.json').exists())

    def test_monthly_source_window_is_utc8_and_crosses_utc_day(self):
        self.write()
        item=dict(module='2',inst_type='SWAP',scope='ETH-USDT',aggregation='monthly',
                  bucket_ms=START,logical_file_key='d'*64)
        result=self.run_capture(item=item)
        self.assertEqual(result['archive_timezone'],'UTC+08:00')
        self.assertEqual(result['archive_end_ms']-result['archive_start_ms'],31*DAY)

    def test_fault_before_receipt_preserves_verified_part_but_no_completion(self):
        self.write()
        def fault(point):
            if point=='before_receipt':raise RuntimeError('fixture-crash')
        with self.assertRaisesRegex(RuntimeError,'fixture-crash'):self.run_capture(fault=fault)
        self.assertTrue((self.output/'part.parquet').exists())
        self.assertFalse((self.output/'result.json').exists())
        with self.assertRaisesRegex(QualificationError,'EXCLUSIVE_OUTPUT'):self.run_capture()

    def test_changed_raw_pin_stops_before_output_creation(self):
        self.write()
        with self.assertRaisesRegex(QualificationError,'SOURCE_HASH'):
            self.run_capture(raw_sha256='f'*64)
        self.assertFalse(self.output.exists())

    def test_archive_incomplete_bar_never_normalized_to_closed(self):
        self.write([row[:-1]+'0' for row in self.rows()])
        with self.assertRaisesRegex(QualificationError,'CLOSED_FILE_MINUTE'):self.run_capture()
        self.assertFalse((self.output/'result.json').exists())

    def test_unknown_delivery_ids_are_visible_not_guessed(self):
        identity='ETH-USD-261002'
        rows=[row.replace('ETH-USDT-SWAP',identity) for row in self.rows()]
        self.write(rows)
        selected=Instrument('ETH-USD-261225','FUTURES','ETH','USD',1798185600000)
        item=dict(module='2',inst_type='FUTURES',scope='ETH-USD',aggregation='daily',
                  bucket_ms=START,logical_file_key='d'*64)
        result=self.run_capture(item=item,instruments=[selected],selections=[dict(
            symbol=selected.inst_id,inst_type='FUTURES',start_ms=START,end_ms=START+5*MINUTE)])
        self.assertEqual(result['unresolved_delivery_ids'],[identity])
        self.assertEqual(result['parts'],[])
        self.assertEqual(result['coverage'][selected.inst_id]['missing_minutes'],5)

    def test_each_selected_delivery_gets_three_native_overlap_samples(self):
        import datetime as dt
        first=Instrument('ETH-USD-261225','FUTURES','ETH','USD',1798185600000)
        second=Instrument('ETH-USD-270326','FUTURES','ETH','USD',
            int(dt.datetime(2027,3,26,8,tzinfo=dt.timezone.utc).timestamp())*1000)
        self.write([row.replace(SWAP.inst_id,inst.inst_id)
                    for inst in (first,second) for row in self.rows()])
        item=dict(module='2',inst_type='FUTURES',scope='ETH-USD',aggregation='daily',
                  bucket_ms=START,logical_file_key='d'*64)
        result=self.run_capture(item=item,instruments=[first,second],selections=[dict(
            symbol=inst.inst_id,inst_type='FUTURES',start_ms=START,end_ms=START+5*MINUTE)
            for inst in (first,second)])
        self.assertEqual(result['overlap_sample_counts'],{first.inst_id:3,second.inst_id:3})
        self.assertEqual(result['required_rest_proof_ids'],sorted([first.inst_id,second.inst_id]))
        self.assertEqual(len(result['overlap_samples']),6)
        self.assertEqual({sample['symbol'] for sample in result['overlap_samples']},
                         {first.inst_id,second.inst_id})


if __name__=='__main__':unittest.main()
