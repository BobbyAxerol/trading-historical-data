"""Generated journal/transport fixtures; no real Parquet/network/release claim."""
from dataclasses import asdict,replace
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import MINUTE,Instrument
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest
from tools.okx_overnight import f_finish_f4_stage as s
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_venue import Frontier,VenueWire,next_window
from tools.okx_overnight.n04_budget import DailyLedger

START=1791158400000
CYCLE='c'*64


class JournalFixture:
    """Only orchestration model. This is deliberately NOT a codec qualification."""
    REQUEST_TYPE=MinuteRequest
    def __init__(self,root):
        self.root=root;self.db=sqlite3.connect(root/'journal.sqlite');self.db.row_factory=sqlite3.Row
        self.db.execute('CREATE TABLE windows(binding TEXT PRIMARY KEY,cursor TEXT,pages INTEGER,status TEXT)')
        self.db.execute('CREATE TABLE revisions(series TEXT)');self.db.commit()
        self.observed=[];self.revision=False;self.recoveries=0

    def window(self,request):
        self.request=request;binding=hashlib.sha256(encoded(asdict(request))).hexdigest()
        self.db.execute("INSERT OR IGNORE INTO windows VALUES(?,NULL,0,'IN_PROGRESS')",(binding,));self.db.commit()
        return binding

    def state(self,binding):return dict(self.db.execute('SELECT * FROM windows WHERE binding=?',(binding,)).fetchone())
    def pending_path(self,binding):return self.root/(binding+'-'+str(self.state(binding)['pages'])+'.pending')
    def next_params(self,binding):
        state=self.state(binding)
        return None if state['status'] in {'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'} else self.request.params(state['cursor'])

    def ingest(self,binding,raw,*,observed_ms):
        state=self.state(binding);self.observed.append(observed_ms);rows=json.loads(raw)['data']
        cursor=str(min(int(row[0]) for row in rows)) if rows else state['cursor']
        status='SOURCE_EMPTY_UNRESOLVED' if not rows else 'REQUEST_BOUNDARY_REACHED' if int(cursor)<=self.request.start_ms else 'PAGE_COMMITTED_NOT_COMPLETE'
        with self.db:
            self.db.execute('UPDATE windows SET pages=pages+1,cursor=?,status=? WHERE binding=?',(cursor,status,binding))
            if self.revision:self.db.execute('INSERT INTO revisions VALUES(?)',(encoded(['minute',self.request.instrument['inst_id']]).decode(),))

    def recover(self,binding):
        raw=self.pending_path(binding).read_bytes();self.recoveries+=1
        self.ingest(binding,raw,observed_ms=START+100*MINUTE)


class StageTests(unittest.TestCase):
    def fixture(self,folder):
        root=Path(folder);self.now=START+100*MINUTE
        self.frontier=Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
            START,START+30*MINUTE,'a'*64,'b'*64)
        self.window=next_window(self.frontier,now_ms=self.now,count=20)
        self.journal=JournalFixture(root);self.addCleanup(self.journal.db.close)
        self.shared=DailyLedger(root/'shared.sqlite',binding=dual.binding('a'*64,'b'*64),
            policy_digest=dual.policy('b'*64),now_ms=self.now)
        self.addCleanup(self.shared.__exit__,None,None,None)
        self.pauses=Registry(self.shared,activation='a'*64,scope='b'*64)
        (root/'wire').mkdir();self.calls=[];self.messages=[];self.slept=[]
        self.data=[[str(self.window.start_ms),'1','1','1','1','2','3','4','1']]
        self.transport_error=None;self.status=200
        def transport(*args):
            self.calls.append(args)
            if self.transport_error:raise self.transport_error
            return encoded({'code':'0','data':self.data}),dict(http_status=self.status,retry_after=3)
        self.wire=VenueWire(venue_windows=(self.window,),pauses=self.pauses,ledger=self.shared,root=root/'wire',
            cycle=CYCLE,clock_ms=lambda:self.now,guard=lambda n:None,growth=lambda:4096,transport=transport)

    def run_stage(self,**changes):
        def sleep(seconds):self.slept.append(seconds);self.now+=round(seconds*1000)
        kwargs=dict(cycle=CYCLE,wire=self.wire,pauses=self.pauses,deadline_ms=START+200*MINUTE,max_pages=3,
            guard=lambda:None,emit=self.messages.append,now_ms=lambda:self.now,sleep=sleep)
        kwargs.update(changes)
        return s.stage(self.journal,self.window,**kwargs)

    def test_actual_wire_receipt_time_enters_journal_without_new_frontier(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);result=self.run_stage()
            self.assertEqual(result['status'],'F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT')
            self.assertEqual(self.journal.observed,[self.now]);self.assertEqual(len(self.calls),1)
            self.assertFalse(result['consumer_released']);self.assertFalse(result['public_frontier_advanced'])
            self.assertEqual(self.shared.report(now_ms=self.now)['charged']['requests'],1)

    def test_journal_pending_page_is_recovered_before_any_get(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);binding=self.journal.window(self.window.request())
            self.journal.pending_path(binding).write_bytes(encoded(dict(code='0',data=self.data)))
            result=self.run_stage()
            self.assertEqual(self.journal.recoveries,1);self.assertEqual(self.calls,[])
            self.assertEqual(result['status'],'F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT')

    def test_wire_durable_before_journal_crash_reuses_original_response_not_get(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);req=self.window.request();self.wire.get(req.path,req.params())
            first=self.now;self.now+=10*MINUTE;self.run_stage()
            self.assertEqual(len(self.calls),1);self.assertEqual(self.journal.observed,[first])

    def test_revision_is_durable_and_blocks_reentry_without_get(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.journal.revision=True
            with self.assertRaises(s.SeriesPaused):self.run_stage()
            self.journal.revision=False
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):self.run_stage()
            self.assertEqual(len(self.calls),1)

    def test_revision_blocks_new_journal_cycle_and_next_day_before_recovery_or_get(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.journal.revision=True
            with self.assertRaises(s.SeriesPaused):self.run_stage()
            next_root=Path(folder)/'next';next_root.mkdir()
            self.journal=JournalFixture(next_root);self.addCleanup(self.journal.db.close)
            self.now+=24*60*MINUTE
            self.wire.cycle='e'*64
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                self.run_stage(cycle='e'*64,deadline_ms=self.now+100*MINUTE)
            self.assertEqual(self.journal.db.execute('SELECT count(*) FROM windows').fetchone()[0],0)
            self.assertEqual(self.journal.recoveries,0);self.assertEqual(len(self.calls),1)

    def test_local_revision_crash_gap_recovers_same_stop_evidence_before_get(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.journal.revision=True
            with patch.object(self.pauses,'pause',side_effect=RuntimeError('GENERATED_CRASH_BEFORE_SHARED_STOP')):
                with self.assertRaisesRegex(RuntimeError,'GENERATED_CRASH'):self.run_stage()
            path=next(Path(folder).glob('f4-revision-stop-*.json'));original=path.read_bytes()
            self.now+=MINUTE;self.journal.revision=False
            with self.assertRaises(s.SeriesPaused):self.run_stage()
            self.assertEqual(path.read_bytes(),original);self.assertEqual(len(self.calls),1)
            self.assertEqual(self.pauses.first(s.venue_series(self.window),now_ms=self.now)['observed_ms'],START+100*MINUTE)

    def test_local_stop_evidence_change_is_not_overwritten_or_rearmed(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.journal.revision=True
            with patch.object(self.pauses,'pause',side_effect=RuntimeError('GENERATED_CRASH')):
                with self.assertRaises(RuntimeError):self.run_stage()
            path=next(Path(folder).glob('f4-revision-stop-*.json'));path.write_bytes(b'GENERATED_CHANGED_STOP_EVIDENCE')
            with self.assertRaisesRegex(QualificationError,'EVIDENCE_CANNOT_CHANGE'):self.run_stage()
            self.assertEqual(path.read_bytes(),b'GENERATED_CHANGED_STOP_EVIDENCE');self.assertEqual(len(self.calls),1)

    def test_other_registry_cannot_replace_shared_stop_state(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder)
            other=DailyLedger(Path(folder)/'other.sqlite',binding=dual.binding('a'*64,'b'*64),
                policy_digest=dual.policy('b'*64),now_ms=self.now)
            self.addCleanup(other.__exit__,None,None,None)
            registry=Registry(other,activation='a'*64,scope='b'*64)
            with self.assertRaisesRegex(QualificationError,'SHARED_PAUSE_PROFILE'):self.run_stage(pauses=registry)
            self.assertEqual(self.calls,[])
            self.assertEqual(self.journal.db.execute('SELECT count(*) FROM windows').fetchone()[0],0)

    def test_cycle_deadline_and_page_allowance_cannot_reset_on_resume(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.run_stage()
            for changes in (dict(cycle='e'*64),dict(deadline_ms=START+201*MINUTE),dict(max_pages=2)):
                with self.subTest(changes=changes),self.assertRaises(QualificationError):self.run_stage(**changes)
            self.assertEqual(len(self.calls),1)

    def test_empty_response_retained_not_eof_and_rerun_does_not_refetch(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.data=[]
            result=self.run_stage();self.run_stage()
            self.assertEqual(result['status'],'F4_SOURCE_EMPTY_UNRESOLVED_NOT_EOF')
            self.assertFalse(result['source_empty_is_eof']);self.assertEqual(len(self.calls),1)

    def test_page_limit_retains_cursor_without_claiming_continuity(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.data=[[str(self.window.end_ms-MINUTE)]]
            result=self.run_stage(max_pages=1);self.run_stage(max_pages=1)
            self.assertEqual(result['status'],'F4_PAGE_CAP_RETAINED_NOT_EOF');self.assertEqual(len(self.calls),1)

    def test_unknown_transport_stops_with_pending_network_reservation(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.transport_error=TimeoutError('UNKNOWN_GENERATED_TRANSPORT')
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE'):self.run_stage()
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE'):self.run_stage()
            self.assertEqual(len(self.calls),1)
            self.assertEqual(self.shared.report(now_ms=self.now)['pending_reservations'],1)

    def test_known_429_reuses_original_cooldown_and_never_rearms_on_reentry(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder);self.status=429;first=self.now
            result=self.run_stage();self.now+=1000;again=self.run_stage()
            self.assertEqual(result['status'],'F4_KNOWN_CHARGED_SOURCE_ERROR_DEFERRED')
            self.assertEqual(result['retry_at_ms'],first+3000);self.assertEqual(again['retry_at_ms'],first+3000)
            self.assertEqual(len(self.calls),1)

    def test_global_spacing_before_next_new_get_is_one_bounded_sleep(self):
        with tempfile.TemporaryDirectory() as folder:
            self.fixture(folder)
            token=self.shared.reserve(kind='get',cycle='e'*64,item='f'*64,
                limits=dict(requests=1,response_bytes=10),now_ms=self.now)['token']
            self.shared.settle(token,actual=dict(requests=1,response_bytes=1),growth_bytes=0,now_ms=self.now)
            self.run_stage();self.assertEqual(self.slept,[1.01]);self.assertEqual(len(self.calls),1)


class BoundaryTests(unittest.TestCase):
    def fixture(self):
        f=Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
            START,START+10*MINUTE,'a'*64,'b'*64)
        self.window=next_window(f,now_ms=START+20*MINUTE,count=10)
        def row(stamp,source):
            return dict(time=stamp,symbol=f.instrument.inst_id,venue='OKX',market='SWAP',
                base_currency='ETH',quote_currency='USDT',expiry_ms=None,source=source,
                source_sha256=('c' if source=='new' else 'd')*64,ingested_at=START+30*MINUTE,
                known_from_ms=stamp+MINUTE,volume=Decimal('3'),quote_volume=Decimal('9'),
                volume_native=Decimal('2'),quality_flags=['NATIVE'],interval='1m')
        self.candidate=[row(t,'new') for t in range(self.window.start_ms,self.window.end_ms,MINUTE)]
        self.public=[row(t,'old') for t in range(self.window.start_ms,f.certified_end_ms,MINUTE)]

    def check(self,**changes):
        args=dict(candidate=self.candidate,public=self.public,validate=lambda row:None,guard=lambda:None)
        args.update(changes);return s.reconcile_projected(self.window,**args)

    def test_exact_every_field_overlap_retains_dual_acquisition_digest_not_release(self):
        self.fixture();value=self.check()
        self.assertEqual((value['rows'],value['overlap_rows'],value['new_rows']),(10,5,5))
        self.assertEqual(len(value['overlap_acquisition_sha256']),64)
        self.assertFalse(value['accepted_frontier_advanced']);self.assertFalse(value['consumer_released'])

    def test_economic_quote_volume_units_quality_and_causal_changes_are_revisions(self):
        for key,value in (('quote_volume',Decimal('10')),('volume_native',Decimal('4')),
                ('quality_flags',['RELAXED']),('known_from_ms',START)):
            with self.subTest(key=key):
                self.fixture();self.candidate[0][key]=value
                with self.assertRaisesRegex(QualificationError,'REVISION'):self.check()

    def test_missing_old_new_duplicate_float_and_wrong_product_never_repair_silently(self):
        for kind in ('old','new','duplicate','float','product','field','order'):
            with self.subTest(kind=kind):
                self.fixture()
                if kind=='old':self.public.pop()
                elif kind=='new':self.candidate.pop()
                elif kind=='duplicate':self.candidate[-1]=self.candidate[0]
                elif kind=='float':self.candidate[0]['volume']=3.0
                elif kind=='product':self.candidate[0]['symbol']='BTC-USDT-SWAP'
                elif kind=='field':self.candidate[0]['extra_field']='DRIFT'
                else:self.candidate[0],self.candidate[1]=self.candidate[1],self.candidate[0]
                with self.assertRaises(QualificationError):self.check()

    def test_input_and_injected_validator_caps_are_not_waived(self):
        self.fixture()
        with self.assertRaises(QualificationError):self.check(candidate=iter(self.candidate*31))
        def reject(row):raise QualificationError('GENERATED_VALIDATOR_REFUSAL')
        with self.assertRaisesRegex(QualificationError,'VALIDATOR_REFUSAL'):self.check(validate=reject)


if __name__=='__main__':unittest.main()
