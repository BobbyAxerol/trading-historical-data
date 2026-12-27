"""Generated original temporary ledgers/wire; NEVER host commissioning proof.

All response bytes are fixtures from an injected in-process transport. No
provider/network/runtime/container/timer/canonical storage is accessed here.
"""
from dataclasses import replace
import hashlib
import unittest
from unittest.mock import Mock

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest,PATHS
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_provenance as provenance
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge as CoreBridge
from tools.okx_overnight.f_finish_f4_trades import TradesBridge
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_budget import costs
from tests.test_okx_finish_f4_ongoing import (
    fixture, admission, pin, SERIES, NOW, CYCLE, WORK_LIMITS, GET_LIMITS)


def setup(shared, registry, frozen, auth, *, at=NOW+2000, cycle=CYCLE):
    value = admission(shared, registry, frozen, auth)
    now = [at]
    work = value.reserve_work(cycle=cycle, limits=WORK_LIMITS, now_ms=now[0])
    ledger = ongoing.CycleLedger(value, work, clock_ms=lambda: now[0])
    return value, work, ledger, now


def bind(ledger, series=SERIES[0], suffix='1'):
    path, params = '/api/v5/fixture-only', dict(cursor=suffix)
    ledger.bind_request(path, params, series=series)
    return hashlib.sha256(encoded([path, params])).hexdigest()


class DispatchTests(unittest.TestCase):
    def test_ongoing_native_narrow_response_reserves_original_day_and_keeps_unknown(self):
        from tools.okx_overnight.f_finish_f4_venue import NATIVE_RESPONSE_BYTES
        with fixture() as (root,shared,registry,frozen,auth):
            value,work,ledger,now=setup(shared,registry,frozen,auth)
            wire_root=root/'narrow-wire';wire_root.mkdir();seen=[]
            end=NOW//60000*60000-3600000
            request=HistoryRequest('borrow','ETH',end-3600000,end)
            def transport(url,timeout,maximum):
                seen.append(maximum)
                row=shared.db.execute("SELECT reserved FROM reservations WHERE kind='get' AND cycle=?",(CYCLE,)).fetchone()
                self.assertEqual(__import__('json').loads(row[0])['response_bytes'],NATIVE_RESPONSE_BYTES+1)
                return b'x'*(maximum+1),dict(http_status=200)
            wire=VenueWire(venue_windows=(),core_windows=(request,),pauses=registry,
                ledger=ledger,root=wire_root,cycle=CYCLE,clock_ms=lambda:now[0],
                guard=lambda reserve:ledger.guard(now[0]),growth=lambda:17,transport=transport)
            with self.assertRaisesRegex(QualificationError,'BOUNDED_NATIVE_RESPONSE'):
                wire.get(PATHS['borrow'],request.params())
            self.assertEqual(seen,[NATIVE_RESPONSE_BYTES])
            self.assertEqual(shared.db.execute("SELECT state FROM reservations WHERE kind='get' AND cycle=?",(CYCLE,)).fetchone()[0],'PENDING')
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0],1)
            self.assertEqual(len(list(wire_root.glob('*/failure.json'))),1)
            self.assertFalse(list(wire_root.glob('*/received.json')))

    def test_exact_original_host_reserved_work_attachment_without_new_reservation(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            changes = shared.db.total_changes
            attached = ongoing.Admission(shared, registry, frozen=frozen,
                authenticate=auth, now_ms=now[0], work=work)
            self.assertEqual(shared.db.total_changes, changes)
            self.assertEqual(ongoing.CycleLedger(attached, work, clock_ms=lambda: now[0]).work, work)
            with self.assertRaises(QualificationError):
                ongoing.Admission(shared, registry, frozen=frozen, authenticate=auth, now_ms=now[0])
            for bad in (replace(work, token='9'*64), replace(work, source_sha256='9'*64), True):
                with self.subTest(bad=bad), self.assertRaises(QualificationError):
                    ongoing.Admission(shared, registry, frozen=frozen,
                        authenticate=auth, now_ms=now[0], work=bad)

    def test_pending_own_get_guard_allowed_but_no_other_page_or_item(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            item = bind(ledger)
            attempt = ledger.reserve(kind='get', cycle=CYCLE, item=item, limits=GET_LIMITS, now_ms=now[0])
            ledger.guard(now[0]+1)
            with self.assertRaisesRegex(QualificationError, 'CANNOT_BE_REBOUND'):
                bind(ledger, suffix='2')
            with self.assertRaises(QualificationError):
                ledger.reserve(kind='get', cycle=CYCLE, item='9'*64, limits=GET_LIMITS, now_ms=now[0]+1010)
            ledger.settle(attempt['token'], actual=costs(requests=1,response_bytes=128),
                growth_bytes=17, now_ms=now[0]+1)
            self.assertEqual(ledger.response_proof(attempt['token'], response_bytes=128), dict(
                original_accounting_mode='ongoing', original_shared_state='SETTLED',
                original_work_token=work.token, commissioning_certificate_sha256=frozen.sha256))
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0], 1)
            self.assertFalse(hasattr(ledger, '_link')); self.assertFalse(hasattr(ledger, 'fdb'))

    def test_unbound_foreign_unqualified_and_wrong_receipt_are_refused(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            with self.assertRaises(QualificationError):
                ledger.reserve(kind='get', cycle=CYCLE, item='9'*64, limits=GET_LIMITS, now_ms=now[0])
            with self.assertRaises(QualificationError): bind(ledger, replace(SERIES[0], identity='BTC'))
            item = bind(ledger)
            attempt = ledger.reserve(kind='get', cycle=CYCLE, item=item, limits=GET_LIMITS, now_ms=now[0])
            with self.assertRaises(QualificationError): ledger.response_proof(attempt['token'], response_bytes=128)
            ledger.settle(attempt['token'], actual=costs(requests=1,response_bytes=128),
                growth_bytes=17, now_ms=now[0]+1)
            with self.assertRaises(QualificationError): ledger.response_proof(attempt['token'], response_bytes=129)
            initial = shared.db.execute('SELECT token FROM f4_finite_links').fetchone()[0]
            with self.assertRaises(QualificationError): ledger.response_proof(initial, response_bytes=128)
            shared.db.execute("UPDATE reservations SET state='PENDING' WHERE id=?", (initial,))
            with self.assertRaises(QualificationError): ledger.guard(now[0]+1)

    def test_all_qualified_series_share_original_work_and_no_fake_finite_links(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            for number, series in enumerate(SERIES):
                now[0] = NOW+2000+number*1010
                item = bind(ledger, series, str(number+1))
                attempt = ledger.reserve(kind='get', cycle=CYCLE, item=item, limits=GET_LIMITS, now_ms=now[0])
                ledger.guard(now[0]+1)
                ledger.settle(attempt['token'], actual=costs(requests=1,response_bytes=10),
                    growth_bytes=17, now_ms=now[0]+1)
            self.assertEqual(shared.totals(work.day)['requests'], 7)
            self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE kind='work'").fetchone()[0], 1)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0], 1)

    def test_original_wire_fsync_replay_binds_exact_request_and_explicit_ongoing_proof(self):
        with fixture() as (root, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            wire_root = root/'wire'; wire_root.mkdir()
            page = NativePage('rfq_packages', 'ETH', NOW-7200000, NOW-3600000)
            transport = Mock(return_value=(b'{"code":"0","data":[]}', dict(http_status=200)))
            wire = VenueWire(venue_windows=(), native_pages=(page,), pauses=registry,
                ledger=ledger, root=wire_root, cycle=CYCLE, clock_ms=lambda: now[0],
                guard=lambda reserved: ledger.guard(now[0]), growth=lambda:17, transport=transport)
            path, params = page.request()
            result = wire.get(path, params)
            proof = provenance.response_settlement(wire,result['token'],response_bytes=len(result['raw']))
            self.assertEqual(proof['original_accounting_mode'], 'ongoing')
            self.assertNotIn('original_finite_link_state', proof); self.assertNotIn('finite_token', proof)
            self.assertEqual(provenance.wire_identity(wire,cycle=CYCLE)[0], 'ongoing')
            original = wire.retained(path, params)
            self.assertEqual(original['receipt'], result['receipt']); transport.assert_called_once()
            provenance.check_attempt(wire, proof)
            with self.assertRaises(QualificationError):
                provenance.check_attempt(wire, dict(proof, finite_token='9'*64,
                    original_finite_link_state='RESPONSE_DEBITED'))
            with self.assertRaises(QualificationError):
                wire.get(path, dict(params,endId='123'))
            self.assertEqual(transport.call_count, 1)

    def test_actual_authenticator_failure_blocks_ongoing_before_generated_transport(self):
        with fixture() as (_, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            auth.side_effect = QualificationError('ACTUAL_PROFILE_DRIFT')
            with self.assertRaisesRegex(QualificationError, 'ACTUAL_PROFILE_DRIFT'): bind(ledger)
            self.assertEqual(shared.totals(work.day)['requests'], 1)

    def test_original_multi_page_venue_join_has_only_actual_ongoing_shared_evidence(self):
        from tests.test_okx_finish_f4_acceptance import fixture as venue_fixture
        from collectors.okx.catalog import strict_json
        window, state, records, current = venue_fixture('minute',split=True)
        docs = [strict_json(item['raw']) for item in records]
        with fixture() as (root, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth,at=docs[0]['observed_at_ms'])
            wire_root = root/'wire';wire_root.mkdir();response = [None]
            transport = Mock(side_effect=lambda *args:(response[0],dict(http_status=200)))
            wire = VenueWire(venue_windows=(window,),pauses=registry,ledger=ledger,root=wire_root,
                cycle=CYCLE,clock_ms=lambda:now[0],guard=lambda reserved:ledger.guard(now[0]),
                growth=lambda:17,transport=transport)
            for doc in docs:
                now[0] = doc['observed_at_ms'];response[0] = doc['response'].encode()
                wire.get(window.request().path,window.request().params(doc['cursor']))
            report = provenance.join_venue_receipts(window,records,wire=wire,cycle=CYCLE)
            self.assertIn('QUALIFIED_ONGOING',report['status'])
            self.assertEqual(report['pages'],2);self.assertEqual(transport.call_count,2)
            for attempt in report['attempts']:
                self.assertEqual(attempt['original_accounting_mode'],'ongoing')
                self.assertEqual(attempt['original_work_token'],work.token)
                self.assertNotIn('finite_token',attempt);self.assertNotIn('original_finite_link_state',attempt)
                provenance.check_attempt(wire,attempt)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0],1)

    def test_original_core_journal_bridge_ongoing_without_finite_lease_or_new_observation(self):
        with fixture() as (root, shared, registry, frozen, auth):
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            wire_root = root/'wire'; wire_root.mkdir()
            end = NOW//60000*60000-3600000
            request = HistoryRequest('borrow','ETH',end-3600000,end)
            transport = Mock(return_value=(b'{"code":"0","data":[]}',dict(http_status=200)))
            wire = VenueWire(venue_windows=(),core_windows=(request,),pauses=registry,
                ledger=ledger,root=wire_root,cycle=CYCLE,clock_ms=lambda:now[0],
                guard=lambda reserved:ledger.guard(now[0]),growth=lambda:17,transport=transport)
            with HistoryJournal(root/'core',guard=lambda:ledger.guard(now[0])) as journal:
                bridge = CoreBridge(journal,request,wire=wire,cycle=CYCLE,
                    guard=lambda:ledger.guard(now[0]),charge=lambda *args:None)
                binding = bridge.journal.window(request,capture_id=CYCLE)
                response = bridge.wire.get(PATHS['borrow'],request.params())
                now[0] += 1
                report = bridge.journal.ingest(binding,response['rows'],observed_ms=now[0])
                self.assertEqual(report['status'],'SOURCE_EMPTY_UNRESOLVED')
                self.assertEqual(journal.state(binding)['pages'],1)
                self.assertEqual(bridge.proof(response),response['receipt']['observed_at_ms'])
                transport.assert_called_once()

    def test_original_strict_trades_bridge_accepts_only_explicit_ongoing_series(self):
        with fixture() as (root, shared, registry, frozen, auth):
            body = frozen.document()
            body['series'].append(['core','okx_core_history_v1','trades','ETH-USDT'])
            frozen = pin(body)
            value, work, ledger, now = setup(shared, registry, frozen, auth)
            wire_root = root/'wire';wire_root.mkdir();box = {}
            request = HistoryRequest('trades','ETH-USDT',NOW-8*60000,NOW-2*60000)
            transport = Mock(return_value=(b'{"code":"0","data":[]}',dict(http_status=200)))
            def factory(page):
                return VenueWire(venue_windows=(),native_pages=(page,),native_authenticate=box['bridge'].authenticate_page,
                    pauses=registry,ledger=ledger,root=wire_root,cycle=CYCLE,clock_ms=lambda:now[0],
                    guard=lambda reserved:ledger.guard(now[0]),growth=lambda:17,transport=transport)
            with HistoryJournal(root/'trades',guard=lambda:ledger.guard(now[0]),strict_trade_boundary=True) as journal:
                bridge = TradesBridge(journal,request,cycle=CYCLE,wire_factory=factory,
                    guard=lambda:ledger.guard(now[0]),charge=lambda *args:None,max_pages=3)
                box['bridge'] = bridge
                report = bridge.step()
                self.assertEqual(report['status'],'SOURCE_EMPTY_UNRESOLVED')
                self.assertFalse(report['consumer_released']);transport.assert_called_once()
                self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0],1)

    def test_original_nitro_and_rfq_financial_bridges_keep_ongoing_receipt_and_cursor(self):
        from tests.test_okx_finish_f4_nitro import generated as nitro_generated
        from tests.test_okx_finish_f4_rfq import generated as rfq_generated
        for generated in (nitro_generated, rfq_generated):
            with self.subTest(route=generated.__name__), generated() as model, \
                    fixture() as (_, shared, registry, frozen, auth):
                body = frozen.document()
                series = model.window.series()
                member = [series.family,series.dataset,series.kind,series.identity]
                if member not in body['series']:body['series'].append(member)
                frozen = pin(body)
                value, work, ledger, now = setup(shared,registry,frozen,auth,
                    at=model.now,cycle=model.bridge.cycle)
                wire_root = model.root/'ongoing-wire';wire_root.mkdir()
                calls = [];wires = []
                def transport(*args):
                    calls.append(args);return model.body,dict(http_status=200)
                def factory(page):
                    wire = VenueWire(venue_windows=(),native_pages=(page,),
                        native_authenticate=model.bridge.authenticate_page,pauses=registry,
                        ledger=ledger,root=wire_root,cycle=work.cycle,
                        spreads=() if page.kind=='rfq_packages' else (page.identity,),
                        clock_ms=lambda:now[0],guard=lambda reserved:ledger.guard(now[0]),
                        growth=lambda:17,transport=transport)
                    wires.append(wire);return wire
                model.bridge.wire_factory = factory
                model.bridge.guard = lambda:ledger.guard(now[0])
                report = model.bridge.capture(model.window)
                self.assertEqual(report['status'],'REQUEST_BOUNDARY_REACHED')
                self.assertFalse(report['consumer_released']);self.assertEqual(len(calls),1)
                rows = model.store.db.execute('SELECT id,payload FROM records ORDER BY id').fetchall()
                self.assertGreater(len(rows),0)
                now[0] += 1010
                model.bridge.recover(model.window)
                self.assertEqual(model.store.db.execute('SELECT id,payload FROM records ORDER BY id').fetchall(),rows)
                self.assertEqual(len(calls),1)
                self.assertFalse(model.bridge.audit_source(native=False)['source_qualified_for_this_window'])
                self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0],1)


if __name__ == '__main__': unittest.main()
