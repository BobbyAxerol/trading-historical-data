from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY,Instrument
from collectors.okx.venue_journal import Request,VenueJournal,digest,schema
from tools.okx_venue_v02_worker import Transport,CAPS,tasks

STAMP=1794441600000
INST=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')


def request(kind='daily',start=STAMP-10*DAY,end=STAMP+DAY):
    return Request(kind,asdict(INST),start,end)


def candle(stamp=STAMP,close='3001'):
    return [str(stamp),'3000','3010','2990',close,'12','0.12','360','1']


def envelope(rows):return json.dumps(dict(code='0',data=rows),separators=(',',':')).encode()


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def journal(self,**kwargs):return VenueJournal(self.root/'journal',guard=lambda:None,**kwargs)

    def test_daily_exact_roundtrip_audit_duckdb(self):
        import duckdb
        with self.journal() as journal:
            binding=journal.window(request());result=journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            self.assertEqual(result['written'],1);self.assertEqual(journal.audit(binding)['rows'],1)
            part=next((self.root/'journal').rglob('*.parquet'))
            with duckdb.connect() as db:
                actual=db.execute('SELECT volume,quote_volume,close FROM read_parquet(?)',[str(part)]).fetchone()
            self.assertEqual(actual,(Decimal('0.12'),Decimal('360'),Decimal('3001')))
            self.assertEqual(journal.summary()[0]['rows'],1)

    def test_crash_after_raw_recover_without_get(self):
        def fault(point):
            if point=='after_raw_fsync':raise RuntimeError('crash')
        with self.journal(fault=fault) as journal:
            binding=journal.window(request())
            with self.assertRaises(RuntimeError):journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            self.assertEqual(journal.state(binding)['pages'],0)
            with self.assertRaises(QualificationError):journal.next_params(binding)
        with self.journal() as journal:
            journal.recover(binding);self.assertEqual(journal.state(binding)['pages'],1)

    def test_crash_after_part_adopts_exact_part(self):
        def fault(point):
            if point=='after_part_fsync':raise RuntimeError('crash')
        with self.journal(fault=fault) as journal:
            binding=journal.window(request())
            with self.assertRaises(RuntimeError):journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
        with self.journal() as journal:
            self.assertEqual(journal.recover(binding)['written'],1)
            self.assertEqual(len(list((self.root/'journal').rglob('*.parquet'))),1)

    def test_rollback_cursor_transaction(self):
        def fault(point):
            if point=='before_cursor_commit':raise RuntimeError('crash')
        with self.journal(fault=fault) as journal:
            binding=journal.window(request())
            with self.assertRaises(RuntimeError):journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            self.assertEqual(journal.state(binding)['pages'],0)
        with self.journal() as journal:self.assertEqual(journal.recover(binding)['written'],1)

    def test_empty_not_eof(self):
        with self.journal() as journal:
            binding=journal.window(request());result=journal.ingest(binding,envelope([]),observed_ms=STAMP+DAY)
            self.assertEqual(result['status'],'SOURCE_EMPTY_UNRESOLVED');self.assertIsNone(journal.next_params(binding))

    def test_unconfirmed_not_written(self):
        row=candle();row[-1]='0'
        with self.journal() as journal:
            binding=journal.window(request());result=journal.ingest(binding,envelope([row]),observed_ms=STAMP+DAY)
            self.assertEqual(result['written'],0)

    def test_overlap_dedupe_revision_and_strict_progress(self):
        with self.journal() as journal:
            binding=journal.window(request())
            journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            result=journal.ingest(binding,envelope([candle(),candle(STAMP-DAY)]),observed_ms=STAMP+DAY+1)
            self.assertEqual(result['unchanged'],1);self.assertEqual(result['written'],1)
            result=journal.ingest(binding,envelope([candle(STAMP-DAY,'3002'),candle(STAMP-2*DAY)]),observed_ms=STAMP+DAY+2)
            self.assertEqual(result['revisions'],1);self.assertEqual(journal.audit(binding)['rows'],4)
            with self.assertRaises(QualificationError):
                journal.ingest(binding,envelope([candle(STAMP-2*DAY)]),observed_ms=STAMP+DAY+3)

    def test_duplicate_page_stops_before_cursor(self):
        with self.journal() as journal:
            binding=journal.window(request())
            with self.assertRaises(QualificationError):journal.ingest(binding,envelope([candle(),candle()]),observed_ms=STAMP+DAY)
            self.assertEqual(journal.state(binding)['pages'],0)

    def test_source_mutation_detected(self):
        with self.journal() as journal:
            binding=journal.window(request());journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            raw=next((self.root/'journal'/binding).glob('*.json'));raw.write_bytes(b'{}')
            with self.assertRaises(QualificationError):journal.audit(binding)

    def test_unrepresentable_precision_never_rounds(self):
        import pyarrow as pa
        row=candle();row[7]='360.0000000000000000000000001'
        with self.journal() as journal:
            binding=journal.window(request())
            with self.assertRaises(pa.ArrowInvalid):journal.ingest(binding,envelope([row]),observed_ms=STAMP+DAY)
            self.assertEqual(journal.state(binding)['pages'],0)

    def test_metric_native_units_and_ratios(self):
        with self.journal() as journal:
            for kind,rows in [('open_interest',[[str(STAMP),'10','0.1','300']]),
                              ('account_long_short',[[str(STAMP),'1.2345678901234567']])]:
                binding=journal.window(request(kind));result=journal.ingest(binding,envelope(rows),observed_ms=STAMP+DAY)
                self.assertEqual(result['written'],1);self.assertEqual(journal.audit(binding)['rows'],1)

    def test_funding_settlement_not_prediction(self):
        req=request('funding');row=dict(instId=INST.inst_id,fundingTime=str(STAMP),realizedRate='-0.00001',fundingRate='0.00002')
        normal=req.normalize(row,observed_ms=STAMP+DAY,source_sha256='0'*64)
        self.assertEqual(normal['native_rate'],Decimal('-0.00001'));self.assertEqual(normal['source_rate_field'],'realizedRate')
        row['realizedRate']=''
        with self.assertRaises(QualificationError):req.normalize(row,observed_ms=STAMP+DAY,source_sha256='0'*64)

    def test_boundary_and_exclusive_params(self):
        req=request(start=STAMP)
        self.assertEqual(req.params()['after'],str(STAMP+DAY))
        self.assertEqual(request('open_interest').params(STAMP)['end'],str(STAMP))
        with self.journal() as journal:
            binding=journal.window(req);result=journal.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            self.assertEqual(result['status'],'REQUEST_BOUNDARY_REACHED')

    def test_delivery_requires_expiry(self):
        with self.assertRaises(QualificationError):Request('daily',asdict(Instrument('ETH-USD-261225','FUTURES','ETH','USD')),0,STAMP).params()

    def test_future_data_and_ohlc_rejected(self):
        for row in [candle(STAMP+DAY),candle(close='99999')]:
            with self.assertRaises(QualificationError):request().normalize(row,observed_ms=STAMP+DAY,source_sha256='0'*64)


class TransportTests(unittest.TestCase):
    def test_worker_launch_limits_and_no_mutable_checkout(self):
        from tools.run_okx_venue_v02_20261113 import docker_argv,IMAGE,ROOTS
        self.assertIn('tests/__init__.py',ROOTS)
        argv=docker_argv()
        for flag,expected in [('--cpus','1'),('--memory','1g'),('--memory-swap','1g'),
                              ('--restart','no'),('--pull','never'),('--user','1000:1000')]:
            self.assertEqual(argv[argv.index(flag)+1],expected)
        self.assertIn('--read-only',argv);self.assertIn(IMAGE,argv)
        self.assertFalse(any('src=/srv/primus/src' in arg for arg in argv))

    def test_arbitrary_route_and_task_not_allowed(self):
        with tempfile.TemporaryDirectory() as tmp:
            transport=Transport(Path(tmp),lambda:None)
            for path,params in [('/api/v5/account/balance',{}),('/api/v5/public/instruments',dict(instType='OPTION'))]:
                with self.assertRaises(QualificationError):transport.fetch(path,params)
            self.assertEqual(transport.state['attempts'],0)

    def test_reservation_before_get_and_actual_charge(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def get(url,timeout,limit):
                stored=json.loads((root/'budget.json').read_text())
                self.assertEqual(stored['attempts'],1);self.assertEqual(stored['unknown_reserved_bytes'],2*1024**2)
                self.assertTrue(url.startswith('https://www.okx.com/api/v5/public/instruments?'))
                return envelope([]),dict(http_status=200)
            transport=Transport(root,lambda:None,get=get,sleep=lambda _:None)
            transport.fetch('/api/v5/public/instruments',dict(instType='SWAP'))
            self.assertEqual(transport.state['unknown_reserved_bytes'],0)
            self.assertEqual(transport.state['response_bytes'],len(envelope([])))

    def test_failure_keeps_reserved_quota_and_no_automatic_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls=[]
            def get(*args):calls.append(args);raise TimeoutError()
            transport=Transport(Path(tmp),lambda:None,get=get,sleep=lambda _:None)
            with self.assertRaises(TimeoutError):transport.fetch('/api/v5/public/instruments',dict(instType='SWAP'))
            self.assertEqual(len(calls),1);self.assertEqual(transport.state['unknown_reserved_bytes'],2*1024**2)
            with self.assertRaises(QualificationError):Transport(Path(tmp),lambda:None)

    def test_spacing_and_response_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            clock=[0.];waits=[]
            def sleep(seconds):waits.append(seconds);clock[0]+=seconds
            transport=Transport(Path(tmp),lambda:None,get=lambda *a:(envelope([]),dict(http_status=200)),
                sleep=sleep,clock=lambda:clock[0])
            for _ in range(2):transport.fetch('/api/v5/public/instruments',dict(instType='SWAP'))
            self.assertGreaterEqual(waits[-1],1.01)
            transport.state['response_bytes']=CAPS['response_bytes']
            with self.assertRaises(QualificationError):transport.fetch('/api/v5/public/instruments',dict(instType='SWAP'))

    def test_business_error_retained(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            transport=Transport(root,lambda:None,get=lambda *a:(b'{"code":"50011","data":[]}',dict(http_status=200)),sleep=lambda _:None)
            with self.assertRaises(QualificationError):transport.fetch('/api/v5/public/instruments',dict(instType='SWAP'))
            self.assertTrue((root/'responses/00001.body.json').exists())

    def test_plan_metrics_before_daily_and_native_ids(self):
        scopes={kind:dict(instruments=[]) for kind in ('SPOT','SWAP','FUTURES')}
        scopes['SWAP']['instruments']=[Instrument(base+'-USDT-SWAP','SWAP',base,'USDT') for base in ('BTC','ETH','SOL','BNB','DOGE')]
        plan=tasks(scopes,end_ms=STAMP)
        self.assertEqual(len(plan),30);self.assertTrue(all(r.kind!='daily' for r in plan[:25]))
        self.assertTrue(all(r.kind=='daily' for r in plan[25:]))


if __name__=='__main__':unittest.main()
