"""Generated raw/current/grid source cases; no actual native or release claim."""
from copy import deepcopy
from dataclasses import asdict
import hashlib
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY,MINUTE,Instrument,RATIO_FIELDS
from collectors.okx.venue_journal import encoded,digest
from tools.okx_overnight import f_finish_f4_acceptance as a
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.f_finish_f4_venue import Frontier,next_window

START=1791158400000
CYCLE='c'*64


def original(kind,stamp):
    if kind=='open_interest':return [str(stamp),'10','.1','300']
    if kind not in {'minute','daily'}:return [str(stamp),'1.05']
    return [str(stamp),'3000','3002','2999','3001','10','.1','300.1','1']


def fixture(kind='minute',*,split=False,count=8,closed_steps=20):
    step=DAY if kind=='daily' else MINUTE if kind=='minute' else 5*MINUTE
    inst=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT',listed_ms=START-30*DAY)
    frontier=Frontier(kind,inst,START,START+5*step,'a'*64,'b'*64)
    assert type(closed_steps) is int and 20<=closed_steps<=1000
    window=next_window(frontier,now_ms=START+closed_steps*step,count=count)
    request=window.request();binding=hashlib.sha256(encoded(asdict(request))).hexdigest()
    series=encoded([kind,inst.inst_id]).decode()
    stamps=list(reversed(range(window.start_ms,window.end_ms,step)))
    cut=min(4,len(stamps))
    groups=[stamps] if not split or len(stamps)<=4 else [stamps[:cut],stamps[cut-1:]]
    records=[];current={};cursor=None
    for ordinal,group in enumerate(groups):
        data=[original(kind,stamp) for stamp in group]
        response=encoded(dict(code='0',data=data));source=hashlib.sha256(response).hexdigest()
        received=finite.ACTIVATED*1000+120000+ordinal*1010
        raw=encoded(dict(binding=binding,cursor=cursor,observed_at_ms=received,response=response.decode()))
        selected={}
        for value in data:
            row=request.normalize(value,observed_ms=received,source_sha256=source)
            if row is not None and request.start_ms<=row['time']<request.end_ms:selected[row['time']]=row
        written=repeat=0
        for stamp,row in sorted(selected.items()):
            key=str(stamp)
            if key in current:repeat+=1;continue
            current[key]=dict(series=series,event_key=key,digest=digest(row),binding=binding,page=ordinal,row_no=written)
            written+=1
        prefix=binding+f'/page-{ordinal:06d}'
        page=dict(binding=binding,ordinal=ordinal,raw_path=prefix+'.json',raw_sha=hashlib.sha256(raw).hexdigest(),
            part_path=prefix+'.parquet' if written else None,part_sha='d'*64 if written else None,
            selected=len(selected),written=written,unchanged=repeat,revisions=0,min_ms=min(group),max_ms=max(group))
        records.append(dict(page=page,raw=raw));cursor=str(min(group))
    state=dict(binding=binding,request=encoded(asdict(request)).decode(),series=series,cursor=cursor,
        pages=len(records),status='REQUEST_BOUNDARY_REACHED')
    return window,state,records,list(current.values())


class AcceptanceTests(unittest.TestCase):
    def run_case(self,values):return a.reconcile(*values,guard=lambda:None)

    def test_full_raw_current_grid_for_minute_daily_and_every_native_metric(self):
        for kind in ('minute','daily','open_interest',*RATIO_FIELDS):
            with self.subTest(kind=kind):
                window,state,records,current=fixture(kind)
                result=self.run_case((window,state,records,current));report=result['report']
                self.assertEqual(report['unique_rows'],len(current));self.assertTrue(report['original_native_value_audit_required'])
                self.assertTrue(report['actual_wire_receipt_join_required'])
                self.assertFalse(report['consumer_released']);self.assertFalse(report['accepted_frontier_advanced'])
                self.assertEqual([r['time'] for r in result['rows']],sorted(int(r['event_key']) for r in current))

    def test_adjacent_native_page_overlap_retains_first_lineage_and_exact_original_locator(self):
        for kind in ('minute','daily','open_interest'):
            with self.subTest(kind=kind):
                values=fixture(kind,split=True);result=self.run_case(values)
                self.assertEqual(result['report']['unchanged_source_rows'],1)
                self.assertEqual(result['report']['native_rows'],len(result['rows'])+1)

    def test_page_raw_hash_binding_path_or_count_tampering(self):
        for key,value in (('raw_sha','0'*64),('binding','0'*64),('raw_path','../escape'),
                ('part_path','/tmp/part.parquet'),('ordinal',True),('selected',True),
                ('written',0),('revisions',1),('min_ms',START+MINUTE)):
            with self.subTest(key=key):
                values=list(fixture());values[2][0]['page'][key]=value
                with self.assertRaises(QualificationError):self.run_case(values)

    def test_cursor_or_observation_tampering_even_with_rehashed_raw_refuses(self):
        for key,value in (('cursor','1'),('binding','0'*64),('observed_at_ms',True),('observed_at_ms',-1)):
            values=list(fixture());doc=a.strict_json(values[2][0]['raw']);doc[key]=value
            raw=encoded(doc);values[2][0]['raw']=raw;values[2][0]['page']['raw_sha']=hashlib.sha256(raw).hexdigest()
            with self.subTest(key=key,value=value),self.assertRaises(QualificationError):self.run_case(values)

    def test_every_current_field_or_extra_or_missing_key_refuses(self):
        for key,value in (('digest','0'*64),('series','wrong'),('binding','0'*64),('page',1),
                ('row_no',True),('event_key','001')):
            values=list(fixture());values[3][0][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.run_case(values)
        for fault in ('missing','extra','duplicate','column'):
            values=list(fixture())
            if fault=='missing':values[3].pop()
            if fault=='extra':values[3].append(dict(values[3][0],event_key=str(START-1)))
            if fault=='duplicate':values[3].append(dict(values[3][0]))
            if fault=='column':values[3][0]['extra']=1
            with self.subTest(fault=fault),self.assertRaises(QualificationError):self.run_case(values)

    def test_incomplete_empty_page_cap_or_max_observed_is_not_coverage(self):
        for fault in ('status','cursor','extra-page','zero-pages'):
            values=list(fixture())
            if fault=='status':values[1]['status']='SOURCE_EMPTY_UNRESOLVED'
            if fault=='cursor':values[1]['cursor']=str(START+MINUTE)
            if fault=='extra-page':values[2].append(deepcopy(values[2][0]))
            if fault=='zero-pages':values[1]['pages']=0
            with self.subTest(fault=fault),self.assertRaises(QualificationError):self.run_case(values)

    def test_boundary_reached_without_every_interior_grid_point_is_not_pass(self):
        values=list(fixture());doc=a.strict_json(values[2][0]['raw']);body=a.strict_json(doc['response'])
        removed=body['data'].pop(3);doc['response']=encoded(body).decode()
        raw=encoded(doc);page=values[2][0]['page'];page['raw_sha']=hashlib.sha256(raw).hexdigest()
        page['selected']-=1;page['written']-=1;values[2][0]['raw']=raw
        values[3]=[row for row in values[3] if row['event_key']!=removed[0]]
        # Rebuild the source digests/locators of the modified raw; only the
        # missing interior minute remains wrong, not a trivial stale hash.
        request=values[0].request();source=hashlib.sha256(doc['response'].encode()).hexdigest()
        rows=sorted((request.normalize(r,observed_ms=doc['observed_at_ms'],source_sha256=source) for r in body['data']),key=lambda r:r['time'])
        for pointer,row in zip(sorted(values[3],key=lambda r:int(r['event_key'])),rows):
            pointer['digest']=digest(row);pointer['row_no']=rows.index(row)
        with self.assertRaisesRegex(QualificationError,'FULL_REQUESTED_GRID'):self.run_case(values)

    def test_native_wrapper_rejects_generated_journal_instead_of_accepting_a_green_callback(self):
        window,*_=fixture()
        with self.assertRaisesRegex(QualificationError,'ORIGINAL_EXACT_NATIVE_JOURNAL'):
            a.audit_venue(object(),window,cycle=CYCLE,deadline_ms=START+100*DAY,max_pages=3,
                guard=lambda:None,charge=lambda kind,size:None)

    def test_overlapping_native_revision_cannot_hide_as_unchanged_acquisition(self):
        values=list(fixture(split=True));doc=a.strict_json(values[2][1]['raw']);body=a.strict_json(doc['response'])
        body['data'][0][4]='3000.5';doc['response']=encoded(body).decode()
        raw=encoded(doc);values[2][1]['raw']=raw;values[2][1]['page']['raw_sha']=hashlib.sha256(raw).hexdigest()
        with self.assertRaisesRegex(QualificationError,'SOURCE_VALUE_OR_CAUSAL_REVISION'):self.run_case(values)


if __name__=='__main__':unittest.main()
