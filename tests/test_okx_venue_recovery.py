from dataclasses import asdict,replace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY,Instrument
from collectors.okx.venue_journal import Request,VenueJournal,encoded
from collectors.okx.venue_recovery import (DEADLINE,NEW_PREP_CPU,OLD_BUDGET,PRIOR_CPU,
    ResumeTransport,inventory_bindings,quarantine_listing,retained_or_ingest)
from tests.test_okx_venue_journal import STAMP,candle,envelope


def request():
    inst=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT',listed_ms=STAMP)
    return Request('daily',asdict(inst),STAMP-10*DAY,STAMP+DAY)


class QuarantineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.journal=VenueJournal(self.root/'journal',guard=lambda:None)
        self.request=request();self.binding=self.journal.window(self.request)
        self.output=self.root/'quarantine'
    def tearDown(self):self.journal.close();self.tmp.cleanup()
    def retain(self,rows):
        return retained_or_ingest(self.journal,self.binding,self.output,
            raw=envelope(rows),observed_ms=STAMP+DAY)
    def test_conflict_entire_page_retained_no_part_no_cursor_commit(self):
        before=self.journal.state(self.binding)
        result,blocked=self.retain([candle(STAMP),candle(STAMP-2*DAY)])
        self.assertIsNone(result);self.assertEqual(blocked['source_rows'],2)
        self.assertEqual(blocked['conflicting_rows'],1)
        self.assertEqual(self.journal.state(self.binding),before)
        self.assertEqual(self.journal.db.execute('SELECT COUNT(*) FROM pending').fetchone()[0],1)
        self.assertFalse(list((self.root/'journal').rglob('*.parquet')))
        raw=self.journal.pending_path(self.binding).read_bytes()
        self.assertEqual(json.loads(raw)['response'].encode(),envelope([candle(STAMP),candle(STAMP-2*DAY)]))
        self.assertFalse(blocked['consumer_released']);self.assertFalse(blocked['cursor_advanced'])
    def test_recovery_is_idempotent_and_no_get(self):
        self.retain([candle(STAMP-2*DAY)])
        first=(self.output/(self.binding+'.json')).read_bytes()
        _,again=retained_or_ingest(self.journal,self.binding,self.output)
        self.assertEqual(first,encoded(again));self.assertEqual(self.journal.state(self.binding)['pages'],0)
    def test_same_listing_day_commits_normally(self):
        result,blocked=self.retain([candle(STAMP)])
        self.assertIsNone(blocked);self.assertEqual(result['written'],1)
        self.assertFalse(self.output.exists())
    def test_negative_volume_after_conflict_still_fatal(self):
        bad=candle();bad[5]='-1'
        with self.assertRaisesRegex(QualificationError,'OKX_NEGATIVE_VOLUME'):
            self.retain([candle(STAMP-2*DAY),bad])
        self.assertFalse(self.output.exists())
    def test_invalid_ohlc_after_conflict_still_fatal(self):
        with self.assertRaisesRegex(QualificationError,'OKX_INVALID_OHLC'):
            self.retain([candle(STAMP-2*DAY),candle(close='99999')])
    def test_precision_on_other_or_conflicting_row_is_fatal(self):
        import pyarrow as pa
        for stamp in (STAMP,STAMP-3*DAY):
            bad=candle(stamp);bad[7]='0.0000000000000000000000001'
            with self.subTest(stamp=stamp),tempfile.TemporaryDirectory() as tmp:
                with VenueJournal(Path(tmp)/'journal',guard=lambda:None) as journal:
                    binding=journal.window(request())
                    with self.assertRaises(pa.ArrowInvalid):retained_or_ingest(journal,binding,Path(tmp)/'q',
                        raw=envelope([candle(STAMP-2*DAY),bad]),observed_ms=STAMP+DAY)
                    self.assertFalse((Path(tmp)/'q').exists())
    def test_schema_error_not_isolated(self):
        with self.assertRaises(QualificationError):self.retain([candle(STAMP-2*DAY),['bad']])
        self.assertFalse(self.output.exists())
    def test_duplicate_page_stamps_not_isolated(self):
        with self.assertRaisesRegex(QualificationError,'VENUE_DUPLICATE_WITHIN_PAGE'):
            self.retain([candle(STAMP-2*DAY),candle(STAMP-2*DAY)])
    def test_expiry_hidden_by_listing_error_still_fatal(self):
        inst=Instrument('ETH-USD-261225','FUTURES','ETH','USD',expiry_ms=STAMP-3*DAY,listed_ms=STAMP)
        req=replace(request(),instrument=asdict(inst));binding=self.journal.window(req)
        with self.assertRaisesRegex(QualificationError,'OKX_POST_EXPIRY_ROW'):
            retained_or_ingest(self.journal,binding,self.output,raw=envelope([candle(STAMP-2*DAY)]),observed_ms=STAMP+DAY)
    def test_pending_hash_mutation_is_fatal(self):
        self.retain([candle(STAMP-2*DAY)])
        self.journal.pending_path(self.binding).write_bytes(b'{}')
        with self.assertRaisesRegex(QualificationError,'V02R_PENDING_AUTHORITY'):
            quarantine_listing(self.journal,self.binding,self.output)
    def test_unknown_error_not_swallowed(self):
        with patch.object(self.journal,'ingest',side_effect=QualificationError('OTHER')):
            with self.assertRaisesRegex(QualificationError,'OTHER'):self.retain([candle()])
    def test_other_series_continues_and_terminal_has_no_next_get(self):
        self.retain([candle(STAMP-2*DAY)])
        other=replace(request(),start_ms=STAMP,instrument=asdict(Instrument('BTC-USDT','SPOT','BTC','USDT')))
        binding=self.journal.window(other)
        result,blocked=retained_or_ingest(self.journal,binding,self.output,raw=envelope([candle()]),observed_ms=STAMP+DAY)
        self.assertIsNone(blocked);self.assertEqual(result['written'],1)
        self.assertIsNone(self.journal.next_params(binding))
        self.assertEqual(self.journal.state(self.binding)['pages'],0)
    def test_inventory_reuses_windows_and_refuses_missing_or_extra(self):
        original=self.journal.state(self.binding)
        self.assertEqual(inventory_bindings(dict(requests=[asdict(self.request)]),self.journal)[0][1],self.binding)
        self.assertEqual(self.journal.state(self.binding),original)
        with self.assertRaises(QualificationError):inventory_bindings(dict(requests=[]),self.journal)
        other=replace(request(),end_ms=STAMP+2*DAY)
        with self.assertRaises(QualificationError):inventory_bindings(dict(requests=[asdict(other)]),self.journal)


class TransportTests(unittest.TestCase):
    def test_inherits_costs_reserves_before_get_and_first_spacing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);waits=[];clock=[0.]
            def sleep(seconds):waits.append(seconds);clock[0]+=seconds
            def get(*args):
                state=json.loads((root/'budget.json').read_bytes())
                self.assertEqual(state['attempts'],337);self.assertEqual(state['response_bytes'],3968850)
                self.assertEqual(state['unknown_reserved_bytes'],2*1024**2)
                return envelope([]),dict(http_status=200)
            t=ResumeTransport(root,lambda:None,prior=OLD_BUDGET,get=get,sleep=sleep,clock=lambda:clock[0])
            req=request();t.allowed={(req.path,req.instrument['inst_id']):req};t.fetch(req.path,req.params())
            self.assertGreaterEqual(waits[0],1.01);self.assertEqual(t.state['attempts'],337)
            self.assertEqual(t.state['response_bytes'],3968850+len(envelope([])))
            self.assertEqual(OLD_BUDGET['attempts'],336)
    def test_no_registry_refresh_or_unknown_task(self):
        with tempfile.TemporaryDirectory() as tmp:
            t=ResumeTransport(Path(tmp),lambda:None,prior=OLD_BUDGET)
            for path,params in [('/api/v5/public/instruments',dict(instType='SPOT')),('/api/v5/account/balance',{})]:
                with self.assertRaises(QualificationError):t.fetch(path,params)
            self.assertEqual(t.state,OLD_BUDGET)
    def test_no_debit_reset_or_second_transport(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with self.assertRaises(QualificationError):ResumeTransport(root,lambda:None,prior=dict(attempts=0))
            ResumeTransport(root,lambda:None,prior=OLD_BUDGET)
            with self.assertRaises(QualificationError):ResumeTransport(root,lambda:None,prior=OLD_BUDGET)
    def test_failed_get_reserved_and_never_retried(self):
        with tempfile.TemporaryDirectory() as tmp:
            get=unittest.mock.Mock(side_effect=TimeoutError())
            t=ResumeTransport(Path(tmp),lambda:None,prior=OLD_BUDGET,get=get,sleep=lambda _:None)
            req=request();t.allowed={(req.path,req.instrument['inst_id']):req}
            with self.assertRaises(TimeoutError):t.fetch(req.path,req.params())
            self.assertEqual(get.call_count,1);self.assertEqual(t.state['attempts'],337)
            self.assertEqual(t.state['unknown_reserved_bytes'],2*1024**2)
    def test_deadline_cpu_caps_and_frozen_mounts(self):
        from tools.run_okx_venue_v02r_20261113 import docker_argv,ROOTS,TESTS
        self.assertEqual(DEADLINE,1794573820.7070596);self.assertEqual(PRIOR_CPU+NEW_PREP_CPU+1620,1800)
        self.assertIn('tests/__init__.py',ROOTS);self.assertIn('tests.test_okx_venue_recovery',TESTS)
        argv=docker_argv()
        for flag,value in [('--cpus','1'),('--memory','1g'),('--memory-swap','1g'),('--restart','no'),('--pull','never')]:
            self.assertEqual(argv[argv.index(flag)+1],value)
        self.assertIn('recovery-r/source.zip',argv[-1]);self.assertFalse(any('src=/srv/primus/src' in a for a in argv))


if __name__=='__main__':unittest.main()
