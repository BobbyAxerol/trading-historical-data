"""Generated terminal/catalogue/index metadata; NOT real worker publication."""
from copy import deepcopy
import datetime as dt
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from loaders.okx_venue import CORE5
from tests.test_okx_finish_f2_runtime import fixture as runtime_fixture
from tools.okx_overnight import f_finish_budget as f,f_finish_f2_release as p
from tools.okx_overnight.night_n2_release_data import create_index


def fixture():
    reg,actual=runtime_fixture();now=f.ACTIVATED+1000
    reg.update(worker_started_epoch=f.ACTIVATED+100,worker_deadline_epoch=f.ACTIVATED+900,
        publication_deadline_epoch=f.ACTIVATED+5000,f_deadline_epoch=f.DEADLINE,native_test_count=167,
        old_ohlcv_reference=dict(path='old/release.json',sha256='d'*64))
    actual['State'].update(Running=False,Status='exited',Pid=0,ExitCode=0,
        StartedAt=dt.datetime.fromtimestamp(f.ACTIVATED+101,dt.timezone.utc).isoformat(),
        FinishedAt=dt.datetime.fromtimestamp(f.ACTIVATED+800,dt.timezone.utc).isoformat())
    queries=[dict(binding=f'{i:064x}',symbol=sorted(p.stage.q.CORE)[i%4],count=12349668//289,
        private_query_pass=True,installed_reader_tested=False) for i in range(289)]
    queries[-1]['count']+=12349668-sum(value['count'] for value in queries)
    series=[]
    for symbol in CORE5:
        overlap=0 if symbol=='SOL-USDT-SWAP' else 1000
        series.append(dict(symbol=symbol,rows=sum(value['count'] for value in queries if value['symbol']==symbol)+54720-overlap,
            prior=dict(old_rows=54720,overlap_rows=overlap,retained_old_rows=54720-overlap,
                old_product_preserved=True,economic_causal_fields_exact=True)))
    original=dict(p.ORIGINAL,current_events_reconciled=True,global_current_cardinality_verified=True,
        global_revision_table_empty=True,requested_window_grid_counting_enabled=True,
        global_counts=dict(windows=1159,pages=115811,current_events=34593470,pending=3,revisions=0,capture_scopes=0))
    result=dict(status='F2_ORIGINAL_COMPLETE_WINDOW_CANONICAL_PRIVATE_NOT_RELEASE',
        registration_sha256=reg['registration_sha256'],original_global_source_checked=True,
        old_public_overlap_checked=True,installed_reader_tested=False,real_user_queries_tested=False,
        data_accepted=False,consumer_released=False,provider_gets=0,raw_deleted=0,
        native_tests=dict(passed=True,tests_run=167,skipped=0,failures=0,errors=0),
        charged_resources=dict(cpu_seconds_charged=1000.,read_bytes_charged=123456,temp_bytes=0,output_bytes=1),
        original=dict(status='PRIVATE_MINUTE_CANDIDATE_ORIGINAL_AUDIT_NOT_RELEASE',original=original,
            candidate=dict(windows=289,rows=12349668,series=4),pending_series_retained=['SOL-USDT-SWAP']),
        private_queries=queries,old_preserving_public_layout=dict(
            status='F2_PRIVATE_PUBLIC_LAYOUT_OLD_PRESERVING_CANDIDATE_NOT_RELEASE',old_products_preserved=5,
            old_rows_preserved=273600,old_reference=reg['old_ohlcv_reference'],old_public_overlap_checked=True,
            consumer_released=False,series=series))
    return reg,result,actual,now


def small_index(path):
    db=create_index(path);expected=[]
    for sid,symbol in enumerate(CORE5,1):
        db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (sid,'SWAP',symbol,'bars','1m',3,0,180000,symbol.split('-')[0],'USDT',None,0,'FIXTURE_NOT_FULL_HISTORY'))
        for ordinal,start,end,count in ((0,0,60000,2),(1,180000,180000,1)):
            db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',(sid,
                p.PREFIX+f'/fixture-{sid}/part-{ordinal:08d}.parquet','a'*64,1234,count,start,end))
        db.executemany('INSERT INTO coverage VALUES(?,?,?,?,?,?)',[(sid,0,120000,2,2,0),(sid,180000,240000,1,1,0)])
        expected.append(dict(symbol=symbol,rows=3,first_ms=0,last_ms=180000))
    db.commit();return db,expected


class F2ReleaseTests(unittest.TestCase):
    def checked(self,values):
        reg,result,actual,now=values
        return p.settled_result(reg,result,actual,cid='c'*64,now=now)

    def test_exact_supplied_clean_chain_requires_later_reader_and_users(self):
        result=self.checked(fixture())
        self.assertFalse(result['consumer_released']);self.assertEqual(result['old_public_rows_preserved'],273600)
        self.assertFalse(result['source_history_complete'])

    def test_running_nonzero_oom_wrong_id_or_timeline_refuses(self):
        for change in (lambda v:v.update(Id='f'*64),lambda v:v.update(RestartCount=1),
                       lambda v:v['State'].update(Running=True,Status='running',Pid=123),
                       lambda v:v['State'].update(ExitCode=1),lambda v:v['State'].update(OOMKilled=True),
                       lambda v:v['State'].update(FinishedAt='2099-01-01T00:00:00+00:00')):
            values=fixture();change(values[2])
            with self.subTest(change=change),self.assertRaises(QualificationError):self.checked(values)

    def test_full_native_original_pending_and_all_window_queries_are_mandatory(self):
        changes=(lambda v:v['native_tests'].update(skipped=1),lambda v:v['native_tests'].update(errors=1),
            lambda v:v['native_tests'].update(tests_run=166),lambda v:v['original']['original'].update(written_rows=1),
            lambda v:v['original']['original']['global_counts'].update(pending=0),
            lambda v:v['private_queries'].pop(),lambda v:v['private_queries'][0].update(private_query_pass=False),
            lambda v:v.update(consumer_released=True),lambda v:v.update(registration_sha256='f'*64))
        for change in changes:
            values=fixture();change(values[1])
            with self.subTest(change=change),self.assertRaises(QualificationError):self.checked(values)

    def test_old_product_tail_overlap_causality_and_whole_cost_cannot_disappear(self):
        for change in (lambda v:v['old_preserving_public_layout']['series'].pop(),
                       lambda v:v['old_preserving_public_layout']['series'][0]['prior'].update(overlap_rows=999),
                       lambda v:v['old_preserving_public_layout']['series'][0]['prior'].update(economic_causal_fields_exact=False),
                       lambda v:v['charged_resources'].update(cpu_seconds_charged=float('nan')),
                       lambda v:v['charged_resources'].update(read_bytes_charged=701*f.GIB)):
            values=fixture();change(values[1])
            with self.subTest(change=change),self.assertRaises(QualificationError):self.checked(values)
        values=fixture();values[0]['f_deadline_epoch']+=1000
        with self.assertRaises(QualificationError):self.checked(values)

    def test_public_index_conservation_and_six_disjoint_historical_tail_cases(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'index.sqlite';db,expected=small_index(path);db.close()
            report=p.verify_index(path,expected,guard=lambda:None)
            self.assertEqual((report['series'],report['rows'],report['parts']),(5,15,10))
            cases=p.cases(path,guard=lambda:None)
            self.assertEqual(len(cases),6);self.assertEqual(cases[-1]['start_ms'],180000)
            self.assertEqual(cases[-1]['expected_rows'],1)
            self.assertEqual({c['symbol'] for c in cases},set(CORE5))

    def test_index_orphan_private_table_duplicate_path_and_coverage_drift_refuse(self):
        for statement in ('CREATE TABLE f_private(secret TEXT)',
                "UPDATE parts SET path=(SELECT path FROM parts LIMIT 1)",
                'UPDATE coverage SET missing=1', 'UPDATE series SET rows=rows+1',
                "INSERT INTO parts VALUES(99,'ignored','a',1,1,0,0)"):
            with self.subTest(statement=statement),tempfile.TemporaryDirectory() as directory:
                path=Path(directory)/'index.sqlite';db,expected=small_index(path)
                db.execute(statement);db.commit();db.close()
                with self.assertRaises(QualificationError):p.verify_index(path,expected,guard=lambda:None)

    def test_coverage_same_total_min_max_cannot_move_a_gap(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'index.sqlite';db,expected=small_index(path)
            db.execute('UPDATE coverage SET end_ms=60000,expected=1,observed=1 WHERE start_ms=0')
            db.execute('UPDATE coverage SET start_ms=120000,expected=2,observed=2 WHERE start_ms=180000')
            db.commit();db.close()
            with self.assertRaises(QualificationError):p.verify_index(path,expected,guard=lambda:None)


if __name__=='__main__':unittest.main()
