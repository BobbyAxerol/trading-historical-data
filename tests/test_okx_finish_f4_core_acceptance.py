"""Generated raw/current/typed-value and real SQLite controls; NO codecs/GET.

These models do not exercise physical native readback, actual profile/users,
original provider capture or full commissioning. Native cases stay separate.
"""
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest,normalize
from collectors.okx.history_ingest import encoded,fingerprint,MAX_PAGE_BYTES
from collectors.okx.history_operations import CycleLimits
from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE,numeric_row
from tools.okx_overnight import f_finish_f4_core_acceptance as a
from tools.okx_overnight.n04_plan import REST_SCOPE
from tests.test_okx_finish_f4_acceptance import CYCLE,START
from tests.test_okx_finish_f4_core_bridge import fixture


def source(kind,identity,stamp):
    if kind=='funding':return dict(instId=identity,fundingTime=str(stamp),realizedRate='1e-24',fundingRate='0.0002')
    if kind=='borrow':return dict(ccy=identity,ts=str(stamp),rate='1e-24',lendingRate='0.001')
    result=[str(stamp),'3000','3002','2999','3001']
    if kind=='bars':result+=['0.0060349999999999996','0.0060349999999999996','0.01']
    return result+['1']


def model(kind='index',identity='ETH-USD'):
    request=HistoryRequest(kind,identity,START,START+8*60000)
    request_sha=hashlib.sha256(encoded(asdict(request))).hexdigest()
    binding=hashlib.sha256(encoded([request_sha,CYCLE])).hexdigest()
    minute=kind in {'bars','mark','index'};series=encoded([kind,identity,'1m' if minute else None]).decode()
    stamps=list(range(START,request.end_ms,60000)) if minute else [START,START+3*60000]
    data=[source(kind,identity,v) for v in reversed(stamps)]
    doc=dict(binding=binding,cursor=None,observed_at_ms=START+30*60000,data=data);raw=encoded(doc)
    source_sha=hashlib.sha256(encoded(data)).hexdigest()
    rows=sorted((normalize(v,request,observed_ms=doc['observed_at_ms'],source_sha256=source_sha) for v in data),
        key=lambda v:v['event_ts_ms'])
    page=dict(binding=binding,ordinal=0,raw_path=binding+'/page-000000.json',raw_sha=hashlib.sha256(raw).hexdigest(),
        part_path=binding+'/page-000000.parquet',part_sha='d'*64,selected=len(rows),written=len(rows),unchanged=0,
        revisions=0,min_ms=min(stamps),max_ms=max(stamps))
    state=dict(binding=binding,request=encoded(asdict(request)).decode(),series=series,cursor=str(min(stamps)),
        pages=1,status='REQUEST_BOUNDARY_REACHED')
    scope=dict(binding=binding,capture_id=CYCLE,request_sha=request_sha)
    current=[dict(series=series,event_key=v['event_key'],digest=fingerprint(v),binding=binding,page=0,row_no=i)
        for i,v in enumerate(rows)]
    kwargs=dict(cycle=CYCLE,state=state,scope=scope,records=[dict(page=page,raw=raw)],current=current,guard=lambda:None)
    return request,kwargs,rows


def rewrite(kwargs,doc):
    raw=encoded(doc);kwargs['records'][0]['raw']=raw
    kwargs['records'][0]['page']['raw_sha']=hashlib.sha256(raw).hexdigest()


class CoreAcceptanceTests(unittest.TestCase):
    def test_all_eleven_exact_raw_current_and_typed_profiles_without_native_claim(self):
        for kind,identity in REST_SCOPE:
            with self.subTest(kind=kind,identity=identity):
                request,kwargs,rows=model(kind,identity);result=a.reconcile(request,**kwargs)
                profile=NONBOOK_NUMERIC_PROFILE if kind in {'bars','mark'} else LEGACY_NUMERIC_PROFILE
                self.assertEqual(a.check_typed(request,[numeric_row(v,numeric_profile=profile) for v in rows],rows),profile)
                self.assertEqual(result['rows'],rows);self.assertTrue(result['report']['physical_native_audit_required'])
                self.assertTrue(result['report']['actual_wire_receipt_join_required'])
                self.assertFalse(result['report']['consumer_released'])

    def test_changed_typed_observation_is_rejected_even_when_normalization_using_it_would_agree(self):
        request,kwargs,rows=model();typed=[numeric_row(v) for v in rows];typed[0]['observed_at_ms']+=1000
        original=json.loads(typed[0]['raw_json'])
        old_style=numeric_row(normalize(original,request,observed_ms=typed[0]['observed_at_ms'],
            source_sha256=typed[0]['source_sha256']))
        self.assertEqual(typed[0],old_style)  # Regression: row must NOT attest its own observation.
        with self.assertRaisesRegex(QualificationError,'ORIGINAL_RAW_OBSERVATION'):a.check_typed(request,typed,rows)

    def test_typed_numeric_float_bool_extra_field_or_economic_change_cannot_pass(self):
        request,kwargs,rows=model()
        for field,value in (('close',3001.0),('close',Decimal('3001.01')),('capacity_observed',0),('extra','x')):
            with self.subTest(field=field,value=value):
                typed=[numeric_row(v) for v in rows];typed[0][field]=value
                with self.assertRaises(QualificationError):a.check_typed(request,typed,rows)

    def test_current_pointer_digest_missing_or_extra_key_is_not_a_raw_source_pass(self):
        request,kwargs,rows=model()
        for fault in ('digest','pointer','missing','duplicate'):
            changed=deepcopy(kwargs)
            if fault=='digest':changed['current'][0]['digest']='e'*64
            if fault=='pointer':changed['current'][0]['row_no']+=1
            if fault=='missing':changed['current'].pop()
            if fault=='duplicate':changed['current'].append(deepcopy(changed['current'][0]))
            with self.subTest(fault=fault),self.assertRaises(QualificationError):a.reconcile(request,**changed)

    def test_min_max_alone_cannot_fill_an_internal_minute_gap(self):
        request,kwargs,rows=model();doc=json.loads(kwargs['records'][0]['raw']);doc['data'].pop(3);rewrite(kwargs,doc)
        page=kwargs['records'][0]['page'];page['selected']=page['written']=7
        changed=[v for v in rows if v['event_ts_ms']!=START+4*60000]
        kwargs['current']=[dict(series=kwargs['state']['series'],event_key=v['event_key'],digest=fingerprint(v),
            binding=kwargs['state']['binding'],page=0,row_no=i) for i,v in enumerate(changed)]
        # Raw source hash is provenance, so economic fingerprints are unchanged.
        with self.assertRaisesRegex(QualificationError,'EXACT_CLOSED_MINUTE_GRID'):a.reconcile(request,**kwargs)

    def test_funding_and_borrow_are_sparse_events_not_a_synthetic_calendar_grid(self):
        for kind,identity in (('funding','ETH-USDT-SWAP'),('borrow','ETH')):
            request,kwargs,rows=model(kind,identity);result=a.reconcile(request,**kwargs)
            self.assertEqual(len(result['rows']),2)
            self.assertEqual(result['report']['continuity'],'EVENT_HISTORY_NOT_MINUTE_GRID')
            self.assertFalse(result['report']['source_history_complete'])

    def test_empty_unknown_cursor_capture_revision_or_nonexclusive_page_stops(self):
        request,kwargs,rows=model()
        for fault in ('empty','cursor','capture','revision','exclusive','hash'):
            changed=deepcopy(kwargs);doc=json.loads(changed['records'][0]['raw'])
            if fault=='empty':doc['data']=[];rewrite(changed,doc)
            if fault=='cursor':changed['state']['cursor']=str(START+60000)
            if fault=='capture':changed['scope']['capture_id']='different'
            if fault=='revision':changed['records'][0]['page']['revisions']=1
            if fault=='exclusive':doc['data'][0][0]=str(request.end_ms);rewrite(changed,doc)
            if fault=='hash':changed['records'][0]['page']['raw_sha']='0'*64
            with self.subTest(fault=fault),self.assertRaises(QualificationError):a.reconcile(request,**changed)

    def test_original_operation_policy_budget_and_local_pause_tables_are_checked(self):
        for kind,identity in (('index','ETH-USD'),('funding','ETH-USDT-SWAP')):
            with fixture(kind,identity) as (model,wire,journal,request,bridge,binding,get):
                limits=CycleLimits(3,3*MAX_PAGE_BYTES,model.now+60000)
                minute=kind=='index';table='operation_cycles' if minute else 'n04_event_cycles'
                cycle_column='cycle_id' if minute else 'cycle'
                policy=hashlib.sha256(encoded([asdict(request),asdict(limits)])).hexdigest()
                journal.db.execute('CREATE TABLE n04_paused_series(series TEXT PRIMARY KEY,cycle TEXT,reason TEXT,observed_ms INTEGER)')
                journal.db.execute('CREATE TABLE '+table+'('+cycle_column+' TEXT PRIMARY KEY,binding TEXT,policy TEXT,attempts INTEGER,reserved INTEGER,retry_ms INTEGER)')
                journal.db.execute('INSERT INTO '+table+' VALUES(?,?,?,1,?,0)',(CYCLE,binding,policy,MAX_PAGE_BYTES));journal.db.commit()
                result=a._controls(journal,request,CYCLE,binding,limits);self.assertEqual(result['attempts'],1)
                # SQL LIKE '_' is a wildcard: do not hide non-internal objects
                # merely because their name begins with 'sqlitex'.
                journal.db.execute('CREATE TABLE sqlitex_hidden(value TEXT)');journal.db.commit()
                with self.assertRaisesRegex(QualificationError,'OPERATION_TABLES'):a._controls(journal,request,CYCLE,binding,limits)
                journal.db.execute('DROP TABLE sqlitex_hidden');journal.db.commit()
                journal.db.execute('UPDATE '+table+' SET reserved=0');journal.db.commit()
                with self.assertRaisesRegex(QualificationError,'POLICY_COUNTERS'):a._controls(journal,request,CYCLE,binding,limits)
                journal.db.execute('UPDATE '+table+' SET reserved=?',(MAX_PAGE_BYTES,))
                journal.db.execute('INSERT INTO n04_paused_series VALUES(?,?,?,?)',('paused',CYCLE,'revision',model.now));journal.db.commit()
                with self.assertRaises(QualificationError):a._controls(journal,request,CYCLE,binding,limits)

    def test_unscoped_or_oversized_request_never_becomes_a_core_source_candidate(self):
        request,kwargs,rows=model()
        for changed in (HistoryRequest('index','BTC-USD',START,START+8*60000),
                HistoryRequest('trades','ETH-USDT',START,START+8*60000),
                HistoryRequest('index','ETH-USD',START,START+301*60000)):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):a.reconcile(changed,**kwargs)


if __name__=='__main__':unittest.main()
