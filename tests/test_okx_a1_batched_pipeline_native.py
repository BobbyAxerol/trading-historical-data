"""Combined native differential fixtures. NOT_RUN until ordinary slot admission."""
from copy import deepcopy
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from tests import test_okx_nonbook_archive as archive_fixture
from tests.test_okx_nonbook_archive import TRADE,BAR,STAMP
from tools.okx_overnight.a1_batched_pipeline import build,Incoming,append_bounded
from tools.okx_overnight.a1_pipeline import build as reference


class BatchedPipelineNativeTests(unittest.TestCase):
    def artifact(self,root,name,*,kind='SWAP',scope='ETH-USDT',instrument='ETH-USDT-SWAP',module='1',rows=None,group_rows=2):
        helper=archive_fixture.NonbookArchiveTests();folder=root/name;folder.mkdir()
        if rows is None:
            rows=([helper.trade(identity=instrument,trade='9007199254740994'),
                   helper.trade(identity=instrument,trade='9'),
                   helper.trade(identity=instrument,trade='9007199254740993'),
                   helper.trade(identity=instrument,trade='9')]
                  if module=='1' else [[instrument,str(STAMP),'2500','2502','2499','2501','1.123456789','1']])
        report,_,_=helper.run_fixture(folder,rows,kind=kind,scope=scope,profile=TRADE if module=='1' else BAR,
            encode_options=dict(numeric_profile=NONBOOK_NUMERIC_PROFILE,group_rows=group_rows))
        return dict(root=folder/'candidate',report_sha256=sha(folder/'candidate/candidate.json')),report

    def values(self,root,result):
        import pyarrow.parquet as pq
        with sqlite3.connect(root/result['index']['path']) as db:
            refs=db.execute('SELECT path,sha,bytes,rows FROM parts ORDER BY series_id,first_ms,first_len,first_trade,first_event').fetchall()
        values=[]
        for relative,pin,length,count in refs:
            path=root/relative
            self.assertEqual((sha(path),path.stat().st_size),(pin,length))
            with pq.ParquetFile(path) as part:
                self.assertEqual(part.metadata.num_rows,count)
                values.extend(part.read(use_threads=False).to_pylist())
        return values

    def test_all_eight_families_all_staging_columns_and_final_values_equal_reference(self):
        import duckdb
        cases=[('SWAP','ETH-USDT','ETH-USDT-SWAP','1'),('SWAP','ETH-USD','ETH-USD-SWAP','1'),
            ('SPOT','BETH-ETH','BETH-ETH','1'),('SPOT','ETH-USDT','ETH-USDT','1'),
            ('FUTURES','ETH-USD','ETH-USD-261127','1'),('OPTION','ETH-USD','ETH-USD-261127-2500-C','1'),
            ('FUTURES','ETH-USD','ETH-USD-261127','2'),('OPTION','ETH-USD','ETH-USD-261127-2500-C','2')]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifacts=[]
            for n,(kind,scope,instrument,module) in enumerate(cases):
                artifact,_=self.artifact(root,str(n),kind=kind,scope=scope,instrument=instrument,module=module)
                artifacts.append(artifact)
            expected=reference(artifacts,root/'original',prefix='r',guard=lambda:None)
            for prepared in (False,True):
                target=root/str(prepared)
                actual=build(artifacts,target,prefix='r',guard=lambda:None,prepared_exact=prepared)
                self.assertEqual(self.values(target,actual),self.values(root/'original',expected))
                for key in ('source_rows','rows','same_value_duplicates','gap_buckets','source_parts','series'):
                    if key in expected:self.assertEqual(actual[key],expected[key])
                with duckdb.connect(str(root/'original/_scratch/reconciliation.duckdb'),read_only=True) as old, \
                        duckdb.connect(str(target/'_scratch/reconciliation.duckdb'),read_only=True) as new:
                    self.assertEqual(old.execute('DESCRIBE events').fetchall(),new.execute('DESCRIBE events').fetchall())
                    self.assertEqual(old.execute('SELECT * FROM events ORDER BY _ingest_ordinal').fetchall(),
                        new.execute('SELECT * FROM events ORDER BY _ingest_ordinal').fetchall())
                self.assertFalse(actual['source_proof_verified']);self.assertFalse(actual['consumer_released'])
                self.assertFalse(actual['benchmark_measured']);self.assertFalse(actual['transaction_checkpoint_is_source_proof'])
                self.assertEqual(actual['transaction_commits'],1)
                self.assertGreater(actual['stage_measurements']['reconciliation_sort']['calls'],1)
                self.assertLessEqual(sum(x['wall_seconds'] for x in actual['stage_measurements'].values()),
                    actual['observed_pipeline_wall_seconds'])

    def test_every_original_row_checked_including_same_value_duplicates(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,_=self.artifact(root,'input');checked=[]
            class Recording(Incoming):
                def __init__(self,*args,**kwargs):
                    super().__init__(*args,**kwargs);original=self.check
                    def check(row):checked.append(row['trade_id']);return original(row)
                    self.check=check
            with patch('tools.okx_overnight.a1_batched_pipeline.Incoming',Recording):
                report=build([artifact],root/'new',prefix='r',guard=lambda:None,prepared_exact=True)
            self.assertEqual(checked,['9007199254740994','9','9007199254740993','9'])
            self.assertEqual((report['source_rows'],report['rows'],report['same_value_duplicates']),(4,3,1))

    def test_conflicting_revision_stops_without_candidate_for_both_checker_modes(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);a,_=self.artifact(root,'one',rows=[archive_fixture.NonbookArchiveTests().trade()])
            b,_=self.artifact(root,'two',rows=[archive_fixture.NonbookArchiveTests().trade(price='2600')])
            for prepared in (False,True):
                target=root/str(prepared)
                with self.assertRaisesRegex(QualificationError,'CONFLICTING_REVISION'):
                    build([a,b],target,prefix='r',guard=lambda:None,prepared_exact=prepared)
                self.assertFalse((target/'r/candidate.json').exists())

    def test_measurement_preserves_complete_part_receipt_and_is_never_candidate(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,receipt=self.artifact(root,'one');before=sha(artifact['root']/'candidate.json')
            ref=receipt['parts'][0]
            actual=build([artifact],root/'new',prefix='r',guard=lambda:None,
                measurement_parts={(artifact['report_sha256'],ref['path'])})
            self.assertEqual(actual['source_rows'],ref['rows'])
            self.assertEqual(actual['status'],'MEASUREMENT_ONLY_NOT_ACCEPTANCE')
            self.assertTrue((root/'new/r/measurement.json').is_file())
            self.assertFalse((root/'new/r/candidate.json').exists())
            self.assertEqual(sha(artifact['root']/'candidate.json'),before)

    def test_missing_reference_minute_remains_missing_with_private_reader(self):
        from tools.okx_overnight.a1_benchmark import PrivateA1Harness
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);instrument='ETH-USD-261127'
            artifact,_=self.artifact(root,'bars',module='2',kind='FUTURES',scope='ETH-USD',instrument=instrument)
            expected=[dict(kind='bars',instrument=instrument,bar='1m',start_ms=STAMP,end_ms=STAMP+120000)]
            actual=build([artifact],root/'new',prefix='r',guard=lambda:None,expected=expected,prepared_exact=True)
            self.assertEqual(actual['gap_buckets'],1);self.assertFalse(actual['expected_intervals_complete'])
            reader=PrivateA1Harness(root/'new','r/candidate.json',sha(root/'new/r/candidate.json'))
            coverage=reader.coverage(kind='bars',instrument=instrument,bar='1m')
            self.assertEqual(coverage['intervals'][0]['missing'],1)
            self.assertFalse(coverage['continuity_certified'])

    def test_rehashed_but_semantically_tampered_source_still_fails_exact_check(self):
        import pyarrow.parquet as pq
        import pyarrow as pa
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,receipt=self.artifact(root,'input')
            ref=receipt['parts'][0];path=artifact['root']/ref['path']
            with pq.ParquetFile(path) as part:table=part.read(use_threads=False)
            rows=table.to_pylist();rows[0]['quantity']+=1
            pq.write_table(pa.Table.from_pylist(rows,schema=table.schema),path,row_group_size=len(rows))
            changed=deepcopy(receipt);changed['parts'][0].update(sha256=sha(path),bytes=path.stat().st_size)
            atomic_json(artifact['root']/'candidate.json',changed)
            artifact=dict(artifact,report_sha256=sha(artifact['root']/'candidate.json'))
            for prepared in (False,True):
                with self.assertRaisesRegex(QualificationError,'EXACT_SOURCE_ROW'):
                    build([artifact],root/str(prepared),prefix='r',guard=lambda:None,prepared_exact=prepared)

    def test_checked_staging_split_keeps_all_values_and_ordinals_under_8mib(self):
        import duckdb
        import pyarrow as pa
        from tools.okx_overnight.a1_transaction_batch import TransactionBatch
        table=pa.table({'ordinal':list(range(150)),'raw':['x'*65536]*150})
        self.assertGreater(table.get_total_buffer_size(),8*1024**2)
        with duckdb.connect(':memory:') as db:
            with TransactionBatch(db,guard=lambda:None) as writer:append_bounded(writer,table)
            self.assertEqual(db.execute('SELECT * FROM events ORDER BY ordinal').fetchall(),
                [tuple(row.values()) for row in table.to_pylist()])

    def test_source_hash_mutation_and_read_budget_fail_without_candidate(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,receipt=self.artifact(root,'input')
            with self.assertRaisesRegex(QualificationError,'READ_CAP'):
                build([artifact],root/'small',prefix='r',guard=lambda:None,read_cap=1)
            part=artifact['root']/receipt['parts'][0]['path'];part.write_bytes(part.read_bytes()+b'x')
            with self.assertRaises(QualificationError):
                build([artifact],root/'bad',prefix='r',guard=lambda:None)
            self.assertFalse((root/'bad/r/candidate.json').exists())

    def test_six_api_s1_projections_and_archive_share_exact_private_contract(self):
        from collectors.okx.core_history import HistoryRequest
        from collectors.okx.history_ingest import HistoryJournal
        from collectors.okx.history_snapshot import project_snapshot
        cases=[('mark','ETH-USDT-SWAP'),('mark','ETH-USD-SWAP'),('bars','BETH-ETH'),
            ('bars','ETH-USDT'),('bars','ETH-USDT-SWAP'),('bars','ETH-USD-SWAP')]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,_=self.artifact(root,'archive');artifacts=[artifact]
            expected=[]
            for number,(kind,instrument) in enumerate(cases):
                request=HistoryRequest(kind,instrument,0,120000)
                with HistoryJournal(root/f'journal-{number}',guard=lambda:None) as journal:
                    binding=journal.window(request)
                    rows=[[str(stamp),'1','2','0.5','1.5','1'] if kind=='mark' else
                        [str(stamp),'1','2','0.5','1.5','1','1','1','1'] for stamp in (60000,0)]
                    journal.ingest(binding,rows,observed_ms=300000)
                destination=root/f'api-{number}'
                project_snapshot(root/f'journal-{number}',destination,request,guard=lambda:None,group_rows=2)
                artifacts.append(dict(root=destination,report_sha256=sha(destination/'candidate.json')))
                expected.append(dict(kind=kind,instrument=instrument,bar='1m',start_ms=0,end_ms=120000))
            want=reference(artifacts,root/'reference',prefix='r',guard=lambda:None,expected=expected)
            for prepared in (False,True):
                target=root/str(prepared)
                actual=build(artifacts,target,prefix='r',guard=lambda:None,expected=expected,prepared_exact=prepared)
                self.assertEqual(self.values(target,actual),self.values(root/'reference',want))
                self.assertEqual((actual['gap_buckets'],actual['expected_intervals']),(0,6))
                self.assertTrue(actual['expected_intervals_complete'])

    def test_combined_candidate_uses_existing_private_benchmark_and_cursor(self):
        from tools.okx_overnight.a1_benchmark import benchmark
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);helper=archive_fixture.NonbookArchiveTests()
            dense,_=self.artifact(root,'dense',rows=[helper.trade(trade=str(i+1)) for i in range(1026)],group_rows=128)
            sparse,_=self.artifact(root,'sparse',kind='OPTION',scope='ETH-USD',
                instrument='ETH-USD-261127-2500-C',rows=[helper.trade(identity='ETH-USD-261127-2500-C',trade=str(i+1))
                    for i in range(2)],group_rows=2)
            target=root/'new';build([dense,sparse],target,prefix='r',guard=lambda:None,prepared_exact=True)
            scratch=root/'query-spill';scratch.mkdir()
            actual=benchmark(target,'r/candidate.json',sha(target/'r/candidate.json'),scratch=scratch,
                guard=lambda:None,charge=lambda n:None)
            self.assertEqual(len(actual['queries']),6)
            self.assertTrue(all(q['exact_rows_compared']==1024 and q['cursor_resume_tested']
                for q in actual['queries'] if q['series_density']=='dense'))
            self.assertTrue(all(q['owned_bytes_peak']<=1024**2 for q in actual['queries']))
            self.assertFalse(actual['consumer_released']);self.assertFalse(actual['accepted_manifest_fabricated'])
