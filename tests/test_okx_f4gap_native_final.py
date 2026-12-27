"""Generated count-only fixtures; no runtime paths, starts or requests."""
import copy
import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4gap as fixture
from tools.okx_overnight import f4gap_native_final as n, f4gap_authority as a
from tools.okx_overnight import f4r_context as c, f_finish_budget as f


def evidence():return {key:'a'*64 for key in n.EVIDENCE}


def probe_pass(db):
    db.execute("UPDATE reservations SET state='PASS',actual=reserved,gets=60,response=171803 WHERE token=?",
        (a.PROBE_TOKEN,))


def install(db):
    probe_pass(db)
    with patch.object(n,'sha',return_value=n.PROPOSAL):
        return n.install(db,proposal_raw=b'generated fixture',source_sha256='b'*64,
            previous_evidence=evidence(),now_ms=fixture.NOW)


class FinalNativeCountTests(unittest.TestCase):
    def test_exact_pair_and_unchanged_original_clocks_budgets_tokens(self):
        value=n.expected('c'*64)
        self.assertEqual(value['additional_native_pair'],[58,59])
        self.assertEqual(value['max_native_starts'],6);self.assertEqual(value['max_matching_starts'],4)
        self.assertEqual(value['prep_caps'],a.PREP);self.assertEqual(value['prep_token'],a.TOKEN)
        self.assertEqual(value['prep_end_epoch'],a.PREP_END);self.assertEqual(value['deadline_epoch'],a.DEADLINE)
        self.assertEqual(a.expected()['allowed_native_pairs'],[[54,55],[56,57]])

    def test_record_append_preserves_original_authority_and_every_financial_row(self):
        with fixture.ledger() as (meter,_):
            db=meter.fdb;probe_pass(db)
            old=list(db.execute('SELECT * FROM reservations'));base=a.authority(db)
            installed=install(db);value,pin=n.authority(db)
            self.assertEqual(value,installed['authority']);self.assertEqual(pin,installed['sha256'])
            self.assertEqual(list(db.execute('SELECT * FROM reservations')),old)
            self.assertEqual(a.authority(db),base)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+n.TABLE)

    def test_second_count_append_and_missing_original_probe_refuse(self):
        with fixture.ledger() as (meter,_):
            with self.assertRaises(f.Refused):a.pending(meter.fdb,now_ms=fixture.NOW)
            install(meter.fdb)
            with self.assertRaises(f.Refused):install(meter.fdb)

    def test_proposal_tamper_and_expired_original_clock_refuse(self):
        with fixture.ledger() as (meter,_):
            probe_pass(meter.fdb)
            with self.assertRaises(f.Refused):
                n.install(meter.fdb,proposal_raw=b'wrong',source_sha256='b'*64,
                    previous_evidence=evidence(),now_ms=fixture.NOW)
            with patch.object(n,'sha',return_value=n.PROPOSAL),self.assertRaises(f.Refused):
                n.install(meter.fdb,proposal_raw=b'fixture',source_sha256='b'*64,
                    previous_evidence=evidence(),now_ms=a.PREP_END*1000)

    def test_no_boolean_caps_extra_retries_or_fewer_receipts(self):
        value=dict(n.expected('c'*64),source_sha256='b'*64,previous_evidence=evidence())
        n.validate(value,'c'*64)
        for changes in (dict(max_native_starts=8),dict(max_matching_starts=6),dict(old_costs_reset=True),
                dict(prep_caps=dict(a.PREP,cpu_millis=8000000)),dict(deadline_epoch=a.DEADLINE+1),
                dict(market_authority_changed=True),dict(additional_native_pair=[60,61]),
                dict(previous_evidence={'native-54-2g':'a'*64}),dict(extra=True)):
            with self.subTest(changes=changes),self.assertRaises(f.Refused):n.validate(dict(value,**changes),'c'*64)

    def test_fixed_final_context_never_selects_older_pair(self):
        with patch.dict('os.environ',{c.KEY:c.GAP_PIN_NAME}):
            value=c.context()
            self.assertEqual(value['native_pair'],('native-58-2g','native-59-1g'))
            self.assertEqual(value['manifest'],a.MANIFEST)
            self.assertEqual(value['prep_end'],a.PREP_END)
            self.assertIn(c.GAP_PIN_NAME,c.GAP_CONTEXTS)

    def test_final_context_refuses_without_separate_original_db_record(self):
        with fixture.ledger() as (meter,_):
            probe_pass(meter.fdb)
            with patch.dict('os.environ',{c.KEY:c.GAP_PIN_NAME}),self.assertRaises(f.Refused):
                a.pending(meter.fdb,now_ms=fixture.NOW)
            install(meter.fdb)
            with patch.dict('os.environ',{c.KEY:c.GAP_PIN_NAME}):
                a.pending(meter.fdb,now_ms=fixture.NOW)

    def test_all_six_native_four_matching_fit_same_prep_no_financial_extension(self):
        self.assertLessEqual(6*315000+4*330000+650000+10000,a.PREP['cpu_millis'])
        self.assertLessEqual((6*2+4*12+8)*f.GIB,a.PREP['read_bytes'])
        self.assertLessEqual((6*8+4*392+32)*1024**2,a.PREP['output_bytes'])


if __name__=='__main__':unittest.main()
