"""Generated exact nomination/registration; never native qualification."""
from copy import deepcopy
from dataclasses import asdict
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument,MINUTE
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_page_acceptance import request_binding
from collectors.okx.venue_window_acceptance import _DescendingGrid
from tools.okx_overnight import f_finish_budget as f,f_finish_f2_qualification as q

START=1793491200000


def fixture():
    tasks=[];summaries=[];reports=[]
    for coin in ('BTC','ETH','BNB','DOGE'):
        inst=asdict(Instrument(coin+'-USDT-SWAP','SWAP',coin,'USDT',listed_ms=START-MINUTE))
        for lo,hi in ((0,2),(2,7)):
            req=MinuteRequest('minute',inst,START+lo*MINUTE,START+hi*MINUTE)
            binding=request_binding(req)[0];series=encoded(['minute',inst['inst_id']]).decode()
            tasks.append(dict(symbol=inst['inst_id'],start_ms=req.start_ms,end_ms=req.end_ms,request=asdict(req)))
            cursor=str(req.start_ms);count=hi-lo;grid=_DescendingGrid(req)
            grid.feed([dict(time=t) for t in range(req.start_ms,req.end_ms,MINUTE)])
            summaries.append(dict(binding=binding,series=series,pages=1,rows=count,revisions=0,
                unchanged=0,cursor=cursor,status='REQUEST_BOUNDARY_REACHED'))
            reports.append(dict(binding=binding,series=series,kind='minute',
                status='WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE',pages_audited=1,
                selected_source_rows=count,written_rows=count,unchanged_rows=0,revision_rows=0,
                final_cursor=cursor,source_disposition='REQUEST_BOUNDARY_REACHED',cursor_chain_verified=True,
                request_boundary_reached=True,revision_blocks_clean_candidate=False,
                source_history_complete=False,data_accepted=False,consumer_released=False,
                grid_coverage=grid.finish('REQUEST_BOUNDARY_REACHED')))
    plan=dict(minute=dict(tasks=tasks),metrics=dict(tasks=[]))
    capture=dict(status='CAPTURE_WINDOWS_STOPPED_REQUIRES_ACCEPTANCE',tasks_total=len(tasks),
        consumer_released=False,source_history_complete=False,quarantines={},
        journal_summaries=dict(minute=summaries,metrics=[]))
    audit=dict(status='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE',
        planned_tasks=8,initialized_windows=8,uninitialized_tasks=0,uninitialized_bindings=[],pages_audited=8,
        unresolved_pending_rows=0,data_accepted=False,consumer_released=False,source_history_complete=False,
        compaction_performed=False,reader_benchmark_performed=False,journals={})
    for kind in ('minute','metrics'):
        rows=[r for r in reports if r['kind']==kind]
        count=sum(r['written_rows'] for r in rows)
        audit['journals'][kind]=dict(global_current_cardinality_verified=True,current_events_reconciled=True,
            global_revision_table_empty=True,windows=len(rows),pages=len(rows),written_rows=count,
            selected_source_rows=count,revision_rows=0,requested_window_unique_grid_points=count,
            requested_window_missing_grid_points=0)
    return plan,capture,audit,reports


def registration():
    return dict(schema='HMD_OKX_FINISH_F2_QUALIFICATION_V1',caps=deepcopy(q.CAPS),tests=list(q.TESTS),
        f_binding='a'*64,activation_binding='a'*64,f_policy_sha256=f.policy_sha(),stage='F2',kind='WORKER',
        starts_consumed=1,provider_gets=0,consumer_released=False,bulk_authorized=False,
        worker_started_epoch=f.ACTIVATED+100,worker_deadline_epoch=f.ACTIVATED+7300,
        source_zip_sha256='b'*64,manifest_sha256='c'*64,identity_sha256='d'*64,policy_sha256='e'*64,
        f_reservation_token='f'*64,source_sha256={'tools/okx_overnight/f_finish_f2_qualification.py':'1'*64},
        input_sha256={p:'2'*64 for p in q.INPUT_PATHS},
        database_pin=dict(identity=[2048,123,1024,100,100],sha256='3'*64))


class F2QualificationTests(unittest.TestCase):
    def test_largest_whole_window_each_product_and_all_remaining_rows(self):
        values=fixture();before=deepcopy(values);result=q.qualification_plan(*values)
        self.assertEqual((result['eligible_windows'],result['eligible_rows'],result['selected_pilot_rows']),(8,28,20))
        self.assertEqual({r.instrument['inst_id'] for r in result['pilots'].values()},q.CORE)
        self.assertTrue(all(r.end_ms-r.start_ms==5*MINUTE for r in result['pilots'].values()))
        self.assertFalse(result['data_accepted']);self.assertEqual(values,before)

    def test_streamed_reports_and_retained_quarantine_not_waived(self):
        plan,capture,audit,reports=fixture();seen=[]
        def rows():
            for row in reports:seen.append(row['binding']);yield row
        q.qualification_plan(plan,capture,audit,rows());self.assertEqual(len(seen),8)
        row=next(r for r in reports if 'ETH-USDT-SWAP' in r['series'])
        capture['quarantines']={'symbol:ETH-USDT-SWAP':dict(binding=row['binding'],symbol='ETH-USDT-SWAP',
            journal='minute',reason='OKX_PRE_LISTING_ROW')}
        with self.assertRaisesRegex(QualificationError,'ALL_FOUR'):q.qualification_plan(plan,capture,audit,reports)

    def test_registration_exact_limits_and_fixed_goal_clock(self):
        value=registration();self.assertIs(q.validate_registration(value,now=f.ACTIVATED+101),value)
        for key,changed in (('starts_consumed',True),('starts_consumed',4),('provider_gets',False),
                ('provider_gets',1),('bulk_authorized',True),('stage','A1'),('f_policy_sha256','0'*64),
                ('worker_started_epoch',float('nan')),('worker_deadline_epoch',f.DEADLINE+1)):
            value=registration();value[key]=changed
            with self.subTest(key=key),self.assertRaises(QualificationError):
                q.validate_registration(value,now=f.ACTIVATED+101)
        value=registration();value['caps']['cpu_seconds']=2000.0
        with self.assertRaises(QualificationError):q.validate_registration(value,now=f.ACTIVATED+101)

    def test_no_arbitrary_source_path_hash_or_database_identity(self):
        for change in (lambda v:v['input_sha256'].update({'/etc/shadow':'a'*64}),
                lambda v:v['source_sha256'].update({'../outside':'a'*64}),
                lambda v:v['database_pin']['identity'].__setitem__(2,True),
                lambda v:v.update(source_zip_sha256='X'*64)):
            value=registration();change(value)
            with self.assertRaises(QualificationError):q.validate_registration(value,now=f.ACTIVATED+101)


if __name__=='__main__':unittest.main()
