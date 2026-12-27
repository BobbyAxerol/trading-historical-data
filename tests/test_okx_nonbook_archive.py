"""Synthetic transport fixtures only: NOT actual OKX schema qualification."""
import csv
from contextlib import nullcontext
from dataclasses import replace
import datetime as dt
from decimal import Decimal
import io
import json
from pathlib import Path
import stat
import sqlite3
import tempfile
import unittest
import zipfile

from collectors.okx.catalog import QualificationError, bucket_ms
from collectors.okx.nonbook_archive import CsvProfile, BoundedSink, encode_zip, verify_completed
from collectors.okx.numeric_archive import sha

STAMP = int(dt.datetime(2026,11,1,tzinfo=dt.timezone.utc).timestamp()*1000)
OBSERVED = STAMP + 10*86400000
TRADE = CsvProfile('SYNTHETIC_ONLY_TRADE', '1',
    ('instId','ts','tradeId','px','sz','side','note'),
    ('instrument','event_ts_ms','trade_id','price','quantity','aggressor_side','raw:note'))
BAR = CsvProfile('SYNTHETIC_ONLY_BAR', '2',
    ('instId','ts','open','high','low','close','vol','confirm'),
    ('instrument','event_ts_ms','open','high','low','close','volume','confirm'))


class NonbookArchiveTests(unittest.TestCase):
    def test_compact_binary_ledger_fits_twelve_thousand_rows_under_same_small_cap(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            rows=[self.trade(trade=str(i+1)) for i in range(12000)]
            result,_,_=self.run_fixture(root,rows,encode_options=dict(output_cap=12*1024**2))
            self.assertEqual(result['selected_rows'],12000)
            self.assertEqual(result['private_ledger_profile'],'SHA256_BLOB32_WITHOUT_ROWID_V2')
            self.assertLessEqual(result['private_ledger_bytes'],result['private_ledger_cap_bytes'])
            with sqlite3.connect(root/'candidate/events.sqlite') as db:
                self.assertEqual(db.execute('SELECT typeof(event_key),length(event_key),typeof(digest),length(digest) FROM events LIMIT 1').fetchone(),('blob',32,'blob',32))
                self.assertIn('WITHOUT ROWID',db.execute("SELECT sql FROM sqlite_master WHERE name='events'").fetchone()[0])

    def test_sqlite_capacity_failure_is_not_misreported_as_zip_crc(self):
        from unittest.mock import patch
        error=sqlite3.OperationalError('database or disk is full');error.sqlite_errorname='SQLITE_FULL'
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path,item=self.source(root,[self.trade()])
            with patch('collectors.okx.nonbook_archive.sqlite3.connect',side_effect=error):
                with self.assertRaisesRegex(QualificationError,'NONBOOK_LEDGER_SQLITE_FULL'):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None)
            self.assertEqual(sha(path),item['content_sha256'])
            self.assertFalse((root/'candidate/candidate.json').exists())

    def source(self, root, rows, *, profile=TRADE, kind='SWAP', scope='ETH-USDT', members=None, bom=False):
        path = root/'source.zip'
        def body(values):
            text = io.StringIO(newline='')
            writer = csv.writer(text, delimiter=profile.delimiter, lineterminator='\n')
            writer.writerow(profile.header); writer.writerows(values)
            return ('\ufeff' if bom else '') + text.getvalue()
        with zipfile.ZipFile(path, 'w', compression=zipfile.ZIP_STORED) as archive:
            for name, values in (members or [('ticks.csv', rows)]):
                archive.writestr(name, body(values))
        item = dict(logical_file_key='a'*64, filename=path.name, module=profile.module,
            inst_type=kind, scope=scope, bucket_ms=int(bucket_ms('2026-11-01',profile.module)),
            content_sha256=sha(path), url='https://static.okx.com/example?DO_NOT_COPY_SIGNED_QUERY')
        return path, item

    def trade(self, *, identity='ETH-USDT-SWAP', stamp=STAMP, trade='1', price='2500.123456789123456789',
              size='0.01', side='buy', note='comma, quote" and 中文'):
        return [identity,str(stamp),trade,price,size,side,note]

    def run_fixture(self, root, rows=None, *, encode_options=None, **options):
        profile = options.get('profile',TRADE)
        path, item = self.source(root, rows or [self.trade()], **options)
        result = encode_zip(path,item,root/'candidate',profile,start_ms=STAMP,end_ms=STAMP+86400000,
            observed_ms=OBSERVED,guard=lambda:None, **(encode_options or {}))
        return result,path,item

    def values(self, root, report):
        import pyarrow.parquet as pq
        values = []
        for ref in report['parts']:
            with pq.ParquetFile(root/'candidate'/ref['path']) as reader:
                values.extend(reader.read(use_threads=False).to_pylist())
        return values

    def test_exact_decimal_quoted_utf8_bom_and_receipt_reuse(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result,path,item = self.run_fixture(root,bom=True)
            row = self.values(root,result)[0]
            self.assertEqual(row['price'], Decimal('2500.123456789123456789'))
            self.assertEqual(row['quantity'],Decimal('0.01'))
            self.assertEqual(row['native_quantity_unit'],'CONTRACTS')
            self.assertEqual(json.loads(row['raw_json'])['note'],'comma, quote" and 中文')
            self.assertEqual(json.loads(row['raw_json'])['__hmd_archive_lineage'],dict(
                member='ticks.csv',member_row_ordinal=1,source_row_ordinal=1,logical_file_key='a'*64))
            self.assertEqual(row['mechanism'],'UNKNOWN_ARCHIVE_EXECUTION_MECHANISM')
            self.assertEqual(result['selected_rows'],1)
            self.assertNotIn('DO_NOT_COPY_SIGNED_QUERY', json.dumps(result))
            self.assertFalse(result['consumer_released'])
            self.assertFalse(result['historical_contract_factors_known'])
            self.assertTrue(result['canonical_reconciliation_required'])
            reused = verify_completed(root/'candidate',path,expected_report_sha256=sha(root/'candidate/candidate.json'),guard=lambda:None)
            self.assertEqual(reused['source_rows'],1)
            self.assertEqual(sha(path),item['content_sha256'])

    def test_same_ms_ids_duplicates_and_revisions_all_preserved(self):
        rows = [self.trade(trade='9007199254740993'),self.trade(trade='9007199254740994'),
                self.trade(trade='9007199254740993',size='0.010'),
                self.trade(trade='9007199254740993',price='2600')]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            report,_,_=self.run_fixture(root,rows,encode_options=dict(group_rows=1))
            self.assertEqual(report['selected_rows'],4)
            self.assertEqual(report['same_value_duplicate_rows'],1)
            self.assertEqual(report['conflicting_revision_rows'],1)
            self.assertEqual([r['trade_id'] for r in self.values(root,report)],[r[2] for r in rows])
            self.assertFalse(report['global_order_qualified'])

    def test_each_native_product_quantity_has_no_coin_conversion(self):
        cases=[('SPOT','BETH-ETH','BETH-ETH','BETH'),('SPOT','ETH-USDT','ETH-USDT','ETH'),
               ('FUTURES','ETH-USD','ETH-USD-261225','CONTRACTS'),
               ('OPTION','ETH-USD','ETH-USD-261225-2500-C','CONTRACTS'),
               ('SWAP','ETH-USD','ETH-USD-SWAP','CONTRACTS')]
        for kind,scope,identity,unit in cases:
            with self.subTest(kind=kind,scope=scope), tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                report,_,_=self.run_fixture(root,[self.trade(identity=identity,size='0.123')],kind=kind,scope=scope)
                row=self.values(root,report)[0]
                self.assertEqual((row['quantity'],row['native_quantity_unit']),(Decimal('0.123'),unit))

    def test_zero_volume_confirmed_dated_bar_close_is_causal(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            rows=[['ETH-USD-261225',str(STAMP),'2500','2502','2499','2501','0','1']]
            report,_,_=self.run_fixture(root,rows,profile=BAR,kind='FUTURES',scope='ETH-USD')
            row=self.values(root,report)[0]
            self.assertEqual(row['known_from_ms'],STAMP+60000)
            self.assertEqual(row['native_quantity_unit'],'CONTRACTS')
            self.assertEqual(row['volume'],0)
            self.assertIsNone(row['volume_ccy'])
            self.assertIsNone(row['volume_quote'])

    def test_utc8_file_day_does_not_shift_unix_record_time(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            report,_,_=self.run_fixture(root,[self.trade(stamp=STAMP-1),self.trade(trade='2',stamp=STAMP)])
            self.assertEqual((report['source_rows'],report['outside_window_rows'],report['selected_rows']),(2,1,1))
            self.assertEqual(self.values(root,report)[0]['event_ts_ms'],STAMP)

    def test_explicit_bilingual_labels_and_header_drift_reject(self):
        profile=replace(TRADE,header=('产品instId','时间ts','成交tradeId','价格px','数量sz','方向side','备注note'))
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            path,item=self.source(root,[self.trade()],profile=profile)
            with self.assertRaisesRegex(QualificationError,'SOURCE_SCHEMA_CHANGED'):
                encode_zip(path,item,root/'wrong',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                           observed_ms=OBSERVED,guard=lambda:None)
            report=encode_zip(path,item,root/'candidate',profile,start_ms=STAMP,end_ms=STAMP+60000,
                             observed_ms=OBSERVED,guard=lambda:None)
            self.assertEqual(report['selected_rows'],1)

    def test_profile_collision_unknown_mapping_and_missing_confirm_fail_closed(self):
        invalid=[replace(TRADE,header=('same',)*7), replace(TRADE,columns=('instrument',)*7),
                 replace(TRADE,columns=TRADE.columns[:-1]+('mystery',)),
                 replace(BAR,header=BAR.header[:-1],columns=BAR.columns[:-1])]
        for profile in invalid:
            with self.subTest(profile=profile), self.assertRaises(QualificationError):
                profile.validate()

    def test_wrong_instrument_time_side_precision_and_nonfinite_reject(self):
        cases=[self.trade(identity='BTC-USDT-SWAP'),self.trade(stamp=STAMP+86400000),
               self.trade(stamp=STAMP*1000),self.trade(side='maker'),self.trade(size='0'),
               self.trade(price='NaN'),self.trade(price='1.1234567890123456789'),
               self.trade(trade='1.1')]
        for index,row in enumerate(cases):
            with self.subTest(case=index), tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                with self.assertRaises(QualificationError):
                    self.run_fixture(root,[row])
                self.assertFalse((root/'candidate/candidate.json').exists())

    def test_crc_corruption_or_truncated_zip_never_commits_file(self):
        for truncated in (False,True):
            with self.subTest(truncated=truncated),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                path,item=self.source(root,[self.trade()])
                raw=path.read_bytes()
                path.write_bytes(raw[:-30] if truncated else raw.replace(b'2500.123',b'2501.123',1))
                item['content_sha256']=sha(path)
                with self.assertRaises(QualificationError):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None)
                self.assertFalse((root/'candidate/candidate.json').exists())

    def test_unsafe_duplicate_or_non_csv_members_reject(self):
        cases=[['../escape.csv'],['/absolute.csv'],['a\\b.csv'],['ticks.json'],['ticks.csv','ticks.csv']]
        for names in cases:
            with self.subTest(names=names),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                with self.assertWarns(UserWarning) if len(names)>1 else nullcontext():
                    path,item=self.source(root,[],members=[(n,[self.trade()]) for n in names])
                with self.assertRaises(QualificationError):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None)

    def test_symlink_member_rejects_without_extraction(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            path,item=self.source(root,[self.trade()])
            with zipfile.ZipFile(path,'w') as archive:
                info=zipfile.ZipInfo('link.csv');info.create_system=3
                info.external_attr=(stat.S_IFLNK|0o777)<<16
                archive.writestr(info,'/etc/passwd')
            item['content_sha256']=sha(path)
            with self.assertRaisesRegex(QualificationError,'UNSAFE_MEMBER'):
                encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                           observed_ms=OBSERVED,guard=lambda:None)
            self.assertFalse((root/'link.csv').exists())

    def test_row_expansion_line_part_and_compressed_caps_preserve_raw(self):
        cases=[dict(max_records=1),dict(max_expanded=32),dict(max_line_bytes=8),
               dict(max_parts=1,group_rows=1),dict(max_compressed=1)]
        for limits in cases:
            with self.subTest(limits=limits),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                path,item=self.source(root,[self.trade(),self.trade(trade='2')])
                with self.assertRaises(QualificationError):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None,**limits)
                self.assertEqual(sha(path),item['content_sha256'])
                self.assertFalse((root/'candidate/candidate.json').exists())

    def test_crash_before_eof_or_file_commit_retains_shards_without_success_cursor(self):
        for point in ('after_part_before_archive_eof','after_eof_before_file_commit'):
            with self.subTest(point=point),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                path,item=self.source(root,[self.trade(),self.trade(trade='2')])
                def fault(actual):
                    if actual==point:
                        raise RuntimeError('simulated crash')
                with self.assertRaisesRegex(RuntimeError,'simulated crash'):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None,group_rows=1,fault=fault)
                self.assertTrue(list((root/'candidate').glob('part-*.parquet')))
                self.assertFalse((root/'candidate/candidate.json').exists())
                with self.assertRaisesRegex(QualificationError,'NEW_DESTINATION'):
                    encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                               observed_ms=OBSERVED,guard=lambda:None)

    def test_completed_receipt_rejects_raw_part_or_receipt_mutation(self):
        for mutation in ('raw','part','receipt','ledger'):
            with self.subTest(mutation=mutation),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                report,path,_=self.run_fixture(root)
                receipt=root/'candidate/candidate.json';pin=sha(receipt)
                target=(path if mutation=='raw' else receipt if mutation=='receipt' else root/'candidate/events.sqlite'
                        if mutation=='ledger' else root/'candidate'/report['parts'][0]['path'])
                target.write_bytes(target.read_bytes()+b'changed')
                with self.assertRaises(QualificationError):
                    verify_completed(root/'candidate',path,expected_report_sha256=pin,guard=lambda:None)

    def test_output_sink_stops_before_crossing_actual_written_bytes(self):
        buffer=io.BytesIO()
        with BoundedSink(buffer,3) as sink:
            sink.write(b'ab')
            with self.assertRaisesRegex(QualificationError,'OUTPUT_CAP'):
                sink.write(b'cd')
            self.assertEqual(buffer.getvalue(),b'ab')

    def test_guard_refuses_before_any_candidate_write(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            path,item=self.source(root,[self.trade()])
            def guard():
                raise QualificationError('guard refused')
            with self.assertRaisesRegex(QualificationError,'guard refused'):
                encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                           observed_ms=OBSERVED,guard=guard)
            self.assertFalse((root/'candidate').exists())

    def test_large_fixture_has_bounded_groups_and_regular_guard_callbacks(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            rows=(self.trade(trade=str(n+1)) for n in range(9000))
            path,item=self.source(root,rows)
            calls=[]
            report=encode_zip(path,item,root/'candidate',TRADE,start_ms=STAMP,end_ms=STAMP+60000,
                observed_ms=OBSERVED,guard=lambda:calls.append(True))
            self.assertEqual(report['selected_rows'],9000)
            self.assertEqual(sum(p['rows'] for p in report['parts']),9000)
            self.assertGreater(len(report['parts']),2)
            self.assertLessEqual(report['peak_group_rows'],4096)
            self.assertLessEqual(report['peak_decoded_group_bytes'],8*1024**2)
            self.assertGreaterEqual(len(calls),9000//256)

    def test_multiple_members_are_fully_drained_and_checked(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            report,_,_=self.run_fixture(root,members=[('a.csv',[self.trade()]),('b.csv',[self.trade(trade='2')])],bom=True)
            self.assertEqual(report['source_rows'],2)
            self.assertEqual(len(report['members']),2)
            self.assertTrue(all(m['crc_eof_checked'] for m in report['members']))
            lineage=[json.loads(r['raw_json'])['__hmd_archive_lineage'] for r in self.values(root,report)]
            self.assertEqual([(r['member'],r['member_row_ordinal'],r['source_row_ordinal']) for r in lineage],
                             [('a.csv',1,1),('b.csv',1,2)])

    def test_unconfirmed_invalid_ohlc_negative_volume_or_wrong_bar_clock_reject(self):
        original=['ETH-USD-261225',str(STAMP),'2500','2502','2499','2501','0','1']
        for field,value in ((7,'0'),(3,'2400'),(6,'-1'),(1,str(STAMP+1))):
            with self.subTest(field=field),tempfile.TemporaryDirectory() as folder:
                rows=list(original);rows[field]=value
                with self.assertRaises(QualificationError):
                    self.run_fixture(Path(folder),[rows],profile=BAR,kind='FUTURES',scope='ETH-USD')


if __name__ == '__main__':
    unittest.main()
