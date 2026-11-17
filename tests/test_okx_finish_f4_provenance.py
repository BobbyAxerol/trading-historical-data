"""Generated transport + REAL temp ledgers/files; no actual provider/native IO."""
from contextlib import contextmanager,closing
from copy import deepcopy
import hashlib
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_budget as f,f_finish_f4_meter as m
from tools.okx_overnight import f_finish_f4_provenance as p
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_budget import DailyLedger
from tests.test_okx_finish_f4_acceptance import fixture,CYCLE

ACT='a'*64;SCOPE='b'*64;TOKEN='7'*64


@contextmanager
def captured(kind='minute',*,count=8,closed_steps=20):
    """Each fixture gets its OWN temporary budget, never the host F ledger."""
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve();window,state,records,current=fixture(kind,split=True,
            count=count,closed_steps=closed_steps)
        docs=[p.strict_json(record['raw']) for record in records]
        model=SimpleNamespace(window=window,records=records,docs=docs,now=docs[0]['observed_at_ms'],calls=[],body=None)
        with closing(sqlite3.connect(root/'finite.sqlite',isolation_level=None)) as finite:
            f.create(finite,binding=ACT,now_ms=model.now)
            f.reserve(finite,binding=ACT,token=TOKEN,stage='F4',kind='WORKER',source_sha='d'*64,
                budget=f.costs(cpu_millis=1000000,read_bytes=1024**3,output_bytes=16*1024**2,
                    requests=8,response_bytes=8*1024**2),now_ms=model.now)
            with DailyLedger(root/'daily.sqlite',binding=m.binding(ACT,SCOPE),
                    policy_digest=m.policy(SCOPE),now_ms=model.now) as shared:
                meter=m.CommissionLedger(shared,finite,activation=ACT,token=TOKEN,scope=SCOPE,now_ms=model.now)
                pauses=Registry(shared,activation=ACT,scope=SCOPE)
                wire_root=root/'wire';wire_root.mkdir()
                def transport(*args):model.calls.append(args);return model.body,dict(http_status=200)
                wire=VenueWire(venue_windows=(window,),pauses=pauses,ledger=meter,root=wire_root,cycle=CYCLE,
                    clock_ms=lambda:model.now,guard=lambda n:None,growth=lambda:4096,transport=transport)
                attempts=[]
                for doc in docs:
                    model.now=doc['observed_at_ms'];model.body=doc['response'].encode()
                    attempts.append(wire.get(window.request().path,window.request().params(doc['cursor'])))
                model.now+=1010;model.wire=wire;model.meter=meter;model.shared=shared;model.finite=finite;model.attempts=attempts
                yield model


def join(model,**changes):
    kwargs=dict(wire=model.wire,cycle=CYCLE);kwargs.update(changes)
    return p.join_venue_receipts(model.window,model.records,**kwargs)


class ProvenanceTests(unittest.TestCase):
    def test_exact_original_request_body_observation_and_both_settlements_join_without_get(self):
        for kind in ('minute','daily','open_interest'):
            with self.subTest(kind=kind),captured(kind) as model:
                before=model.meter._finite(model.now);calls=len(model.calls);proof=join(model)
                self.assertEqual(proof['pages'],2);self.assertEqual(proof['provider_requests_performed_by_join'],0)
                self.assertTrue(proof['native_value_current_grid_audit_still_required'])
                self.assertFalse(proof['consumer_released']);self.assertFalse(proof['updater_commissioned'])
                self.assertEqual([r['received_ms'] for r in proof['attempts']],
                    [doc['observed_at_ms'] for doc in model.docs])
                self.assertEqual(model.meter._finite(model.now),before);self.assertEqual(len(model.calls),calls)

    def test_repeat_join_has_no_second_debit_or_new_work_reservation(self):
        with captured() as model:
            first=join(model);charges=model.shared.totals(model.now//86400000);second=join(model)
            self.assertEqual(first,second);self.assertEqual(model.shared.totals(model.now//86400000),charges)
            self.assertEqual(model.finite.execute('SELECT state FROM reservations WHERE token=?',(TOKEN,)).fetchone()[0],'PENDING')
            self.assertEqual(model.finite.execute('SELECT count(*) FROM reservations').fetchone()[0],1)

    def test_rehashed_journal_equivalent_response_or_new_observation_is_not_original_provenance(self):
        for fault in ('bytes','observation'):
            with self.subTest(fault=fault),captured() as model:
                doc=deepcopy(model.docs[0])
                if fault=='bytes':doc['response']+='\n'
                else:doc['observed_at_ms']+=1
                raw=encoded(doc);model.records[0]['raw']=raw
                model.records[0]['page']['raw_sha']=hashlib.sha256(raw).hexdigest();before=len(model.calls)
                with self.assertRaisesRegex(QualificationError,'EXACT_RESPONSE_BYTES_AND_FIRST'):join(model)
                self.assertEqual(len(model.calls),before)

    def test_missing_original_attempt_never_uses_get_fallback(self):
        with captured() as model:
            model.shared.db.execute('UPDATE reservations SET item=? WHERE id=?',
                ('0'*64,model.attempts[0]['token']));before=len(model.calls)
            with self.assertRaisesRegex(QualificationError,'MISSING_ORIGINAL_ATTEMPT_NO_GET_FALLBACK'):join(model)
            self.assertEqual(len(model.calls),before)

    def test_missing_received_evidence_keeps_costs_and_never_retries(self):
        with captured() as model:
            token=model.attempts[0]['token'];(model.wire.root/token/'received.json').unlink()
            before=model.meter._finite(model.now)
            with self.assertRaisesRegex(QualificationError,'UNKNOWN_WIRE_RESPONSE'):join(model)
            self.assertEqual(model.meter._finite(model.now),before);self.assertEqual(len(model.calls),2)

    def test_wrong_finite_link_or_pending_shared_state_cannot_claim_both_settlements(self):
        for fault in ('link','pending','finite'):
            with self.subTest(fault=fault),captured() as model:
                if fault=='link':model.shared.db.execute('UPDATE f4_finite_links SET finite_token=?',('0'*64,))
                if fault=='pending':model.shared.db.execute("UPDATE reservations SET state='PENDING'")
                if fault=='finite':model.finite.execute("UPDATE reservations SET state='PASS'")
                with self.assertRaises(QualificationError):join(model)
                self.assertEqual(len(model.calls),2)

    def test_wrong_cycle_wire_type_or_old_single_ledger_is_refused_before_lookup(self):
        with captured() as model:
            for change in (dict(cycle='0'*64),dict(wire=object())):
                with self.subTest(change=change),self.assertRaises(QualificationError):join(model,**change)
            model.wire.ledger=model.shared
            with self.assertRaisesRegex(QualificationError,'DUAL_LEDGER'):join(model)
            self.assertEqual(len(model.calls),2)

    def test_duplicate_success_keeps_first_actual_observation_not_latest(self):
        with captured() as model:
            model.body=model.docs[0]['response'].encode()
            model.wire.get(model.window.request().path,model.window.request().params())
            proof=join(model)
            self.assertEqual(proof['attempts'][0]['token'],model.attempts[0]['token'])
            self.assertEqual(proof['attempts'][0]['received_ms'],model.docs[0]['observed_at_ms'])
            self.assertEqual(len(model.calls),3)

    def test_changed_successful_wire_response_is_revision_not_normalized_equivalence(self):
        with captured() as model:
            model.body=model.docs[0]['response'].encode()+b'\n'
            model.wire.get(model.window.request().path,model.window.request().params())
            with self.assertRaisesRegex(QualificationError,'SOURCE_REVISION'):join(model)
            self.assertEqual(len(model.calls),3)

    def test_acceptance_wrapper_can_join_actual_temp_dual_ledger_while_codec_is_explicitly_modeled(self):
        from tests.test_okx_finish_f4_acceptance_model import modeled
        with captured() as model,modeled() as (_,window,records,run,footer,native,charges):
            value=run(wire=model.wire);report=value['report']
            self.assertFalse(report['actual_wire_receipt_join_required'])
            self.assertEqual(report['wire_journal']['pages'],2);self.assertEqual(len(model.calls),2)
            self.assertFalse(report['consumer_released']);self.assertTrue(footer.called and native.called)


if __name__=='__main__':unittest.main()
