"""Real temp original EMPTY journals + generated dual wire, no native codec.

Empty never proves EOF/coverage. Nonempty full native/current/public/reader
and actual kernel/user/scheduled commissioning gates are NOT exercised.
"""
from contextlib import contextmanager
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError,strict_json
from collectors.okx.core_history import HistoryRequest,PATHS
from collectors.okx.history_ingest import HistoryJournal,encoded
from collectors.okx.incremental_journal import IncrementalNonbookJournal
from collectors.okx.history_operations import CycleLimits
from tools.okx_overnight import f_finish_f4_core_bridge as b,n04_cycle
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_plan import REST_SCOPE
from tests.test_okx_finish_f4_provenance import captured
from tests.test_okx_finish_f4_acceptance import CYCLE,START


@contextmanager
def fixture(kind='index',identity='ETH-USD',*,fault=lambda point:None,span_minutes=8):
    with captured() as model:
        model.body=b'{"code":"0","data":[]}'
        wire=VenueWire(venue_windows=(),pauses=model.wire.pauses,ledger=model.meter,root=model.wire.root,
            cycle=CYCLE,clock_ms=lambda:model.now,guard=lambda n:None,growth=lambda:4096,transport=model.wire.transport)
        cls=IncrementalNonbookJournal if kind in {'bars','mark'} else HistoryJournal
        with cls(wire.root.parent/'core',guard=lambda:None,fault=fault) as journal:
            request=HistoryRequest(kind,identity,START,START+span_minutes*60000)
            bridge=b.Bridge(journal,request,wire=wire,cycle=CYCLE,guard=lambda:None,charge=lambda *a:None)
            binding=bridge.journal.window(request,capture_id=CYCLE)
            def get():return bridge.wire.get(PATHS[kind],request.params())
            yield model,wire,journal,request,bridge,binding,get


class CoreBridgeTests(unittest.TestCase):
    def test_all_original_eleven_scope_empty_journals_preserve_original_observation_not_new_ingest_clock(self):
        for kind,identity in REST_SCOPE:
            with self.subTest(kind=kind,identity=identity),fixture(kind,identity) as (model,wire,journal,request,bridge,binding,get):
                value=get();observed=value['receipt']['observed_at_ms'];model.now+=2000
                result=bridge.journal.ingest(binding,value['rows'],observed_ms=model.now)
                raw=next((journal.root/binding).glob('page-*.json'));doc=strict_json(raw.read_bytes())
                self.assertEqual(doc['observed_at_ms'],observed);self.assertLess(observed,model.now)
                self.assertEqual(result['status'],'SOURCE_EMPTY_UNRESOLVED')
                self.assertEqual(list(journal.root.rglob('*.parquet')),[]);self.assertEqual(len(model.calls),3)

    def test_repeated_get_before_ingest_reuses_first_durable_body_and_both_settlements(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            first=get();charges=model.shared.totals(model.now//86400000);model.now+=2000
            second=get();self.assertEqual(first['receipt'],second['receipt']);self.assertEqual(first['token'],second['token'])
            self.assertEqual(model.shared.totals(model.now//86400000),charges);self.assertEqual(len(model.calls),3)

    def test_crash_after_raw_fsync_recovers_from_same_first_wire_without_new_get(self):
        def fault(point):
            if point=='after_raw_fsync':raise RuntimeError('GENERATED_CRASH_AFTER_RAW')
        with fixture(fault=fault) as (model,wire,journal,request,bridge,binding,get):
            value=get()
            with self.assertRaisesRegex(RuntimeError,'GENERATED_CRASH'):
                bridge.journal.ingest(binding,value['rows'],observed_ms=model.now+2000)
            before=model.shared.totals(model.now//86400000);model.now+=2000
            again=b.Bridge(journal,request,wire=wire,cycle=CYCLE,guard=lambda:None,charge=lambda *a:None)
            same=again.journal.window(request,capture_id=CYCLE);again.journal.recover(same)
            self.assertEqual(same,binding);self.assertEqual(len(model.calls),3)
            self.assertEqual(model.shared.totals(model.now//86400000),before)
            self.assertEqual(journal.db.execute('SELECT count(*) FROM pending').fetchone()[0],0)
            raw=(journal.root/binding/'page-000000.json').read_bytes()
            self.assertEqual(strict_json(raw)['observed_at_ms'],value['receipt']['observed_at_ms'])

    def test_rehashed_raw_pending_new_observation_is_not_original_provenance(self):
        def fault(point):
            if point=='after_raw_fsync':raise RuntimeError('GENERATED_CRASH')
        with fixture(fault=fault) as (model,wire,journal,request,bridge,binding,get):
            value=get()
            with self.assertRaises(RuntimeError):bridge.journal.ingest(binding,value['rows'],observed_ms=model.now)
            path=journal.pending_path(binding);doc=strict_json(path.read_bytes());doc['observed_at_ms']+=1
            raw=encoded(doc);path.write_bytes(raw)
            with journal.db:journal.db.execute('UPDATE pending SET raw_sha=?',(hashlib.sha256(raw).hexdigest(),))
            with self.assertRaisesRegex(QualificationError,'PENDING_ROWS_AND_FIRST_ORIGINAL'):
                bridge.journal.recover(binding)
            self.assertEqual(len(model.calls),3);self.assertEqual(journal.state(binding)['pages'],0)
            self.assertEqual(journal.db.execute('SELECT count(*) FROM pending').fetchone()[0],1)

    def test_unknown_transport_or_missing_original_receipt_never_reissues_request(self):
        for fault in ('transport','receipt'):
            with self.subTest(fault=fault),fixture() as (model,wire,journal,request,bridge,binding,get):
                if fault=='transport':
                    def transport(*args):model.calls.append(args);raise TimeoutError('GENERATED_UNKNOWN')
                    wire.transport=transport
                    with self.assertRaises(TimeoutError):get()
                else:
                    first=get();(wire.root/first['token']/'received.json').unlink()
                before=len(model.calls);model.now+=2000
                with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE_RESPONSE'):get()
                self.assertEqual(len(model.calls),before)

    def test_original_n04_stage_uses_adapter_but_empty_remains_unresolved_not_coverage(self):
        for kind,identity in (('index','ETH-USD'),('funding','ETH-USDT-SWAP'),('borrow','ETH')):
            with self.subTest(kind=kind),fixture(kind,identity) as (model,wire,journal,request,bridge,binding,get):
                result=n04_cycle.stage(bridge.journal,request,cycle_id=CYCLE,
                    limits=CycleLimits(3,6*1024**2,model.now+60000),wire=bridge.wire,
                    guard=lambda:None,emit=lambda value:None,now_ms=lambda:model.now,sleep=lambda seconds:None)
                self.assertFalse(result['public_frontier_advanced']);self.assertTrue(result['canonical_overlap_comparison_required'])
                self.assertEqual(len(model.calls),3)
                self.assertIn('EMPTY',result['status'])

    def test_wrong_profile_or_widened_request_cannot_start_a_bridge_or_get(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            for changed in (HistoryRequest('bars','ETH-USDT',START,START+60000),
                    HistoryRequest('index','ETH-USD',START,START+301*60000),
                    HistoryRequest('borrow','BTC',START,START+60000)):
                with self.subTest(changed=changed),self.assertRaises(QualificationError):
                    b.Bridge(journal,changed,wire=wire,cycle=CYCLE,guard=lambda:None,charge=lambda *a:None)
            self.assertEqual(len(model.calls),2)

    def test_instance_green_journal_method_is_not_a_capture_or_recovery_shortcut(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            for method in ('recover','ingest','audit','_part'):
                with patch.object(journal,method,return_value=dict(status='GREEN')):
                    with self.assertRaisesRegex(QualificationError,'NO_INSTANCE_GREEN'):get()
            self.assertEqual(len(model.calls),2)

    def test_closed_or_replaced_actual_writer_lock_prevents_transport(self):
        for fault in ('closed','replaced'):
            with self.subTest(fault=fault),fixture() as (model,wire,journal,request,bridge,binding,get):
                if fault=='closed':journal.lock.close()
                else:
                    lock=journal.root/'writer.lock';lock.rename(journal.root/'original-retained.lock');lock.touch()
                with self.assertRaisesRegex(QualificationError,'WRITER_LOCK'):get()
                self.assertEqual(len(model.calls),2)


if __name__=='__main__':unittest.main()
