"""Generated native bodies + real temporary SQLite/fsynced wire; NO network/Arrow.

These tests are not host source qualification, release or commissioning proof.
"""
from contextlib import contextmanager, closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot.liquidity import Store, Stop, encoded
from collectors.okx.venue_bars import DAY
from tools.okx_overnight import f_finish_budget as f, f_finish_f4_meter as m
from tools.okx_overnight import f_finish_f4_liquidity_union as u
from tools.okx_overnight import f_finish_f4_nitro as n
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_budget import DailyLedger
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

ACT='a'*64; SCOPE='b'*64; TOKEN='7'*64; CYCLE='8'*64
SPREAD='ETH-USDT_ETH-USDT-SWAP'; START=(f.ACTIVATED*1000//DAY-1)*DAY


def body(*stamps, confirm='1'):
    return encoded(dict(code='0',data=[[str(stamp),'-1.000000000000000001','0','-2',
        '-0.000000000000000001','1.000000000000000001',confirm] for stamp in stamps]))


@contextmanager
def generated(*, max_pages=3, bar='1Dutc', get_budget=8):
    """Own temp ledgers/Store/locator only; transport cannot touch the network."""
    assert type(get_budget) is int and 1 <= get_budget <= 64
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve(); index=root/'original.sqlite'
        with sqlite3.connect(index) as db:
            db.executescript(u.SCHEMA)
            db.execute('INSERT INTO parts VALUES(3,?,?,100,1)',
                ('crypto/okx/liquidity/snapshot=generated/part.parquet','b'*64))
            db.execute('INSERT INTO series VALUES(5,?,?,?,?,?,?)',
                ('nitro_candle',SPREAD,'1m',1,START,START))
            db.execute('INSERT INTO events VALUES(9,5,?,3,64,?)',(START,b'x'*32))
        raw=index.read_bytes(); sha=hashlib.sha256(raw).hexdigest()
        descriptor=encoded(dict(status='ACCEPTED_PUBLIC_SNAPSHOT',contract=u.CONTRACT,
            index=dict(path='crypto/okx/liquidity/generated/original.sqlite',sha256=sha,bytes=len(raw)),
            watermarks=[27,3]))
        pin=u.LocatorPin(index,sha,len(raw),hashlib.sha256(descriptor).hexdigest(),descriptor)
        step=60000 if bar=='1m' else DAY
        start=(f.ACTIVATED*1000//60000+1)*60000 if bar=='1m' else START
        end=start+(8 if bar=='1m' else 2)*step
        window=NativePage('candles_'+bar,SPREAD,start,end)
        model=SimpleNamespace(root=root,window=window,now=window.end_ms+180000,calls=[],wires=[],charges=[],
            body=body(*reversed(range(start-step,end,step))),fault=None)
        def guard():pass
        def charge(key,amount):model.charges.append((key,amount))
        with closing(sqlite3.connect(root/'finite.sqlite',isolation_level=None)) as finite:
            f.create(finite,binding=ACT,now_ms=model.now)
            f.reserve(finite,binding=ACT,token=TOKEN,stage='F4',kind='WORKER',source_sha='d'*64,
                budget=f.costs(cpu_millis=1000000,read_bytes=1024**3,output_bytes=16*1024**2,
                    requests=get_budget,response_bytes=get_budget*1024**2),now_ms=model.now)
            with DailyLedger(root/'daily.sqlite',binding=m.binding(ACT,SCOPE),
                    policy_digest=m.policy(SCOPE),now_ms=model.now) as shared:
                meter=m.CommissionLedger(shared,finite,activation=ACT,token=TOKEN,scope=SCOPE,now_ms=model.now)
                pauses=Registry(shared,activation=ACT,scope=SCOPE)
                wire_root=root/'wire';wire_root.mkdir()
                store=IncrementalLiquidityStore(root/'private-store',dict(generated='native-daily'))
                base=u.prepare_allocator(store,pin,guard=guard,charge=charge)
                def transport(*args):model.calls.append(args);return model.body,dict(http_status=200)
                def wire_factory(page):
                    wire=VenueWire(venue_windows=(),native_pages=(page,),native_authenticate=model.bridge.authenticate_page,
                        pauses=pauses,ledger=meter,root=wire_root,cycle=CYCLE,spreads=(SPREAD,),
                        clock_ms=lambda:model.now,guard=lambda size:None,growth=lambda:4096,transport=transport)
                    model.wires.append(wire);return wire
                def fault(point):
                    if model.fault==point:model.fault=None;raise RuntimeError('generated crash '+point)
                def reopen():
                    model.bridge=n.Bridge(store,window,base=base,cycle=CYCLE,wire_factory=wire_factory,
                        guard=guard,charge=charge,max_pages=max_pages,fault=fault)
                    return model.bridge
                model.store=store;model.base=base;model.reopen=reopen;model.meter=meter;model.shared=shared
                model.finite=finite;model.wire_factory=wire_factory;model.charge=charge;model.guard=guard
                reopen()
                try:yield model
                finally:model.bridge.close();store.db.close()


class NitroBridgeTests(unittest.TestCase):
    def test_signed_daily_native_units_original_receipt_range_and_monotonic_ids(self):
        with generated() as model:
            report=model.bridge.capture(model.window)
            self.assertEqual(report['status'],'REQUEST_BOUNDARY_REACHED')
            self.assertFalse(report['full_history_certified']);self.assertFalse(report['consumer_released'])
            rows=model.store.db.execute('SELECT id,payload FROM records ORDER BY id').fetchall()
            self.assertEqual([row[0] for row in rows],[28,29])
            values=[json.loads(row[1]) for row in rows]
            self.assertEqual([row['source_row'] for row in values],[0,1])
            for row in values:
                self.assertEqual(row['open'],'-1.000000000000000001')
                self.assertEqual(row['volume'],'1.000000000000000001')
                self.assertEqual(row['quantity_unit'],'NATIVE_SPRD_VOLUME_NOT_ASSUMED_ETH')
                self.assertEqual(row['price_unit'],'VENUE_SIGNED_SPREAD_PRICE')
                self.assertEqual(row['received_ts_ms'],model.now)
                self.assertEqual(row['modeled_available_ts_ms'],row['event_ts_ms']+DAY)
            audit=model.bridge.audit_source(native=False)
            self.assertEqual(audit['rows'],2);self.assertFalse(audit['source_qualified_for_this_window'])
            self.assertEqual(len(model.calls),1);self.assertEqual(model.store.db.execute('SELECT count(*) FROM requests').fetchone()[0],0)

    def test_original_retained_recovery_no_get_no_second_debit_no_new_observation(self):
        with generated() as model:
            model.bridge.capture(model.window);before=model.meter._finite(model.now)
            original=model.store.db.execute('SELECT payload FROM records ORDER BY id').fetchall()
            model.now+=1010;report=model.bridge.recover(model.window)
            self.assertTrue(report['original_response_reused']);self.assertEqual(len(model.calls),1)
            self.assertEqual(model.meter._finite(model.now),before)
            self.assertEqual(model.store.db.execute('SELECT payload FROM records ORDER BY id').fetchall(),original)
            model.bridge.audit_source(native=False)

    def test_committed_direct_wire_refetch_denied_but_retained_audit_context_resets(self):
        with generated() as model:
            model.bridge.capture(model.window);model.now+=1010
            with self.assertRaisesRegex(QualificationError,'NEXT_CURSOR_OR_COMMITTED_REPLAY'):
                model.wires[0].get(*model.window.request())
            with self.assertRaises(QualificationError):model.bridge.capture(model.window)
            model.bridge.audit_source(native=False);model.bridge.recover(model.window)
            with self.assertRaises(QualificationError):model.bridge.authenticate_page(model.window)
            self.assertEqual(len(model.calls),1)

    def test_next_cursor_factory_is_immutable_and_does_not_add_one(self):
        with generated() as model:
            model.body=body(START+DAY);model.bridge.capture(model.window)
            page=model.bridge.next_page();self.assertEqual(page.cursor,START+DAY)
            self.assertEqual(model.wires[0].native_pages,(model.window,))
            with self.assertRaises(QualificationError):model.bridge.authenticate_page(replace(page,cursor=page.cursor+1))
            model.body=body(START,START-DAY);model.now+=1010;model.bridge.capture(page)
            self.assertEqual(model.wires[-1].native_pages,(page,));self.assertIsNone(model.bridge.next_page())
            self.assertEqual(model.bridge.audit_source(native=False)['pages'],2)

    def test_crash_raw_before_cursor_and_after_atomic_commit_recovers_once(self):
        for fault in ('after_raw_fsync','before_records_commit','after_records_commit'):
            with self.subTest(fault=fault),generated() as model:
                model.fault=fault
                with self.assertRaisesRegex(RuntimeError,'generated crash'):model.bridge.capture(model.window)
                model.bridge.close();model.reopen();model.now+=1010
                model.bridge.recover(model.window)
                self.assertEqual(len(model.calls),1)
                self.assertEqual(model.store.db.execute('SELECT id FROM records ORDER BY id').fetchall(),[(28,),(29,)])
                self.assertEqual(model.store.db.execute('SELECT count(*) FROM raw').fetchone()[0],1)
                self.assertEqual(model.bridge.audit_source(native=False)['rows'],2)

    def test_empty_and_page_cap_are_unresolved_not_eof_or_source_qualification(self):
        for empty in (True,False):
            with self.subTest(empty=empty),generated(max_pages=1) as model:
                model.body=body() if empty else body(START+DAY)
                report=model.bridge.capture(model.window)
                self.assertEqual(report['status'],'SOURCE_EMPTY_UNRESOLVED' if empty else 'PAGE_CAP_UNRESOLVED')
                self.assertFalse(report['source_empty_is_eof']);self.assertIsNone(model.bridge.next_page())
                with self.assertRaisesRegex(QualificationError,'NOT_SOURCE_BOUNDARY'):model.bridge.audit_source(native=False)

    def test_all_native_rows_checked_before_filter_and_bad_order_refused_without_cursor(self):
        for bad in ('excluded','order','upper'):
            with self.subTest(bad=bad),generated() as model:
                doc=json.loads(model.body)
                if bad=='excluded':doc['data'][-1][5]='-1'
                if bad=='order':doc['data'].reverse()
                if bad=='upper':doc['data'][0][0]=str(model.window.end_ms)
                model.body=encoded(doc)
                with self.assertRaises((QualificationError,ValueError,Stop)):model.bridge.capture(model.window)
                self.assertEqual(model.bridge.next_page(),model.window)
                self.assertEqual(model.store.db.execute('SELECT count(*) FROM records').fetchone()[0],0)
                self.assertEqual(model.store.db.execute('SELECT count(*) FROM raw').fetchone()[0],1)

    def test_unconfirmed_daily_source_is_not_a_complete_grid(self):
        with generated() as model:
            model.body=body(START+DAY,START,confirm='0');model.bridge.capture(model.window)
            with self.assertRaisesRegex(QualificationError,'EXACT_REQUESTED_UTC_DAILY_GRID'):
                model.bridge.audit_source(native=False)

    def test_missing_original_response_never_refetches_or_refunds(self):
        with generated() as model:
            with self.assertRaisesRegex(QualificationError,'NO_GET_FALLBACK'):model.bridge.recover(model.window)
            self.assertEqual(len(model.calls),0)
            model.fault='after_raw_fsync'
            with self.assertRaises(RuntimeError):model.bridge.capture(model.window)
            token=model.shared.db.execute("SELECT id FROM reservations WHERE kind='get'").fetchone()[0]
            (model.root/'wire'/token/'received.json').unlink();before=model.meter._finite(model.now)
            with self.assertRaises(QualificationError):model.bridge.recover(model.window)
            self.assertEqual(len(model.calls),1);self.assertEqual(model.meter._finite(model.now),before)

    def test_actual_store_provenance_mutation_fails_no_audit_writes_or_native_claim(self):
        with generated() as model:
            model.bridge.capture(model.window)
            with self.assertRaisesRegex(QualificationError,'NATIVE_MATERIALIZATION_REQUIRED'):model.bridge.audit_source()
            row_id,payload=model.store.db.execute('SELECT id,payload FROM records ORDER BY id LIMIT 1').fetchone()
            row=json.loads(payload);row['received_ts_ms']+=1
            with model.store.db:model.store.db.execute('UPDATE records SET payload=? WHERE id=?',(encoded(row),row_id))
            changes=model.store.db.total_changes
            with self.assertRaisesRegex(QualificationError,'FIRST_OBSERVATION'):model.bridge.audit_source(native=False)
            self.assertEqual(model.store.db.total_changes,changes)
            with self.assertRaises(QualificationError):model.bridge.authenticate_page(model.window)

    def test_preexisting_exact_repeat_keeps_older_provenance_explicit(self):
        with generated() as model:
            receipt=dict(http_status=200,bytes=len(model.body),response_sha256=hashlib.sha256(model.body).hexdigest(),observed_at_ms=model.now-1000)
            rows=n.normalize(model.window,model.body,receipt,ingested_ms=model.now-500)['rows']
            u.append_records(model.store,model.base,rows,guard=model.guard)
            report=model.bridge.capture(model.window)
            self.assertEqual(report['prior_source_rows_requiring_independent_audit'],2)
            audit=model.bridge.audit_source(native=False)
            self.assertFalse(audit['original_first_observations_preserved']);self.assertFalse(audit['source_qualified_for_this_window'])
            self.assertEqual(model.store.db.execute('SELECT count(*) FROM records').fetchone()[0],2)

    def test_financial_revision_raw_retained_global_pause_and_crash_pause_recovery(self):
        for crash in (False,True):
            with self.subTest(crash=crash),generated() as model:
                receipt=dict(http_status=200,bytes=len(model.body),response_sha256=hashlib.sha256(model.body).hexdigest(),observed_at_ms=model.now-1000)
                rows=n.normalize(model.window,model.body,receipt,ingested_ms=model.now-500)['rows'];rows[0]['volume']='2'
                u.append_records(model.store,model.base,rows,guard=model.guard)
                if crash:model.fault='before_revision_pause'
                with self.assertRaises((QualificationError,RuntimeError)):model.bridge.capture(model.window)
                self.assertEqual(Store.get(model.store,model.bridge.key)['status'],'REVISION_STOP')
                with self.assertRaises(QualificationError):model.bridge.recover(model.window)
                self.assertEqual(model.shared.db.execute('SELECT count(*) FROM f4_series_pauses').fetchone()[0],1)
                self.assertEqual(model.store.db.execute('SELECT count(*) FROM raw').fetchone()[0],1)
                self.assertEqual(model.store.db.execute('SELECT count(*) FROM records').fetchone()[0],2)
                self.assertEqual(len(model.calls),1)

    def test_lease_closed_replaced_or_second_writer_is_refused(self):
        with generated() as model:
            with self.assertRaises((BlockingIOError,QualificationError)):model.reopen()
            model.bridge.close()
            with self.assertRaises(QualificationError):model.bridge.next_page()

    def test_revision_pause_recovery_requires_live_original_writer_before_wire_factory(self):
        with generated() as model:
            receipt=dict(http_status=200,bytes=len(model.body),response_sha256=hashlib.sha256(model.body).hexdigest(),observed_at_ms=model.now-1000)
            rows=n.normalize(model.window,model.body,receipt,ingested_ms=model.now-500)['rows']
            rows[0]['volume']='2';u.append_records(model.store,model.base,rows,guard=model.guard)
            with self.assertRaises(QualificationError):model.bridge.capture(model.window)
            before=len(model.wires);model.bridge.close()
            with self.assertRaisesRegex(QualificationError,'LIVE_OWN_WRITER_LEASE'):
                model.bridge.recover(model.window)
            self.assertEqual(len(model.wires),before)


if __name__=='__main__':unittest.main()
