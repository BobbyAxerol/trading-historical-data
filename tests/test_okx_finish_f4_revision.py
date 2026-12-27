"""Real TEMP original ledger/fsync, generated transport; no native/network."""
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_revision as r
from tools.okx_overnight.f_finish_f4_pauses import venue_series
from tests.test_okx_finish_f4_provenance import captured,join,CYCLE


def changed(model):
    model.body=model.docs[0]['response'].encode()+b'\n'
    model.wire.get(model.window.request().path,model.window.request().params())
    model.now+=1010


class RevisionTests(unittest.TestCase):
    def test_original_changed_wire_stops_new_cycle_without_third_get_or_refund(self):
        with captured() as model:
            changed(model);before=model.meter._finite(model.now)
            with self.assertRaisesRegex(QualificationError,r.CHANGED):join(model)
            stop=model.wire.pauses.first(venue_series(model.window),now_ms=model.now)
            path=next(model.wire.root.glob('f4-wire-revision-*.json'))
            self.assertEqual(stop['cycle'],CYCLE);self.assertEqual(stop['evidence_sha256'],hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(model.meter._finite(model.now),before)
            model.wire.cycle='e'*64
            with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                model.wire.get_or_replay(model.window.request().path,model.window.request().params())
            self.assertEqual(len(model.calls),3)

    def test_crash_before_shared_pause_recovers_same_wire_evidence_not_new_observation(self):
        with captured() as model:
            changed(model)
            with patch.object(model.wire.pauses,'pause',side_effect=RuntimeError('GENERATED_STOP_COMMIT_CRASH')):
                with self.assertRaisesRegex(RuntimeError,'COMMIT_CRASH'):join(model)
            path=next(model.wire.root.glob('f4-wire-revision-*.json'));first=path.read_bytes()
            model.now+=1010
            with self.assertRaisesRegex(QualificationError,r.CHANGED):join(model)
            self.assertEqual(path.read_bytes(),first);self.assertEqual(len(model.calls),3)
            self.assertIsNotNone(model.wire.pauses.first(venue_series(model.window),now_ms=model.now))

    def test_changed_stop_file_is_not_overwritten_or_given_a_new_evidence_hash(self):
        with captured() as model:
            changed(model)
            with patch.object(model.wire.pauses,'pause',side_effect=RuntimeError('GENERATED_CRASH')):
                with self.assertRaises(RuntimeError):join(model)
            path=next(model.wire.root.glob('f4-wire-revision-*.json'));path.write_bytes(b'GENERATED_TAMPER')
            with self.assertRaisesRegex(QualificationError,'STOP_EVIDENCE_CANNOT_CHANGE'):join(model)
            self.assertEqual(path.read_bytes(),b'GENERATED_TAMPER');self.assertEqual(len(model.calls),3)
            self.assertIsNone(model.wire.pauses.first(venue_series(model.window),now_ms=model.now))

    def test_unknown_or_tampered_wire_is_not_reclassified_as_exchange_revision(self):
        for fault in ('unknown','raw'):
            with self.subTest(fault=fault),captured() as model:
                folder=model.wire.root/model.attempts[0]['token']
                if fault=='unknown':(folder/'received.json').unlink()
                else:(folder/'response.bin').write_bytes(b'GENERATED_TAMPER')
                before=model.meter._finite(model.now)
                with self.assertRaises(QualificationError):join(model)
                self.assertIsNone(model.wire.pauses.first(venue_series(model.window),now_ms=model.now))
                self.assertEqual(list(model.wire.root.glob('f4-wire-revision-*.json')),[])
                self.assertEqual(model.meter._finite(model.now),before);self.assertEqual(len(model.calls),2)

    def test_two_identical_successes_remain_open_and_preserve_first_observation(self):
        with captured() as model:
            model.body=model.docs[0]['response'].encode()
            model.wire.get(model.window.request().path,model.window.request().params());model.now+=1010
            proof=join(model)
            self.assertEqual(proof['attempts'][0]['received_ms'],model.docs[0]['observed_at_ms'])
            self.assertIsNone(model.wire.pauses.first(venue_series(model.window),now_ms=model.now))
            self.assertEqual(len(model.calls),3)


if __name__=='__main__':unittest.main()
