"""Generated fixtures only; no original DB, payload, container or network."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from tools.okx_overnight import f4commission_preflight as preflight


class CommissionPreflightTests(unittest.TestCase):
    def test_consumed_failed_token_stops_even_with_zero_gets(self):
        row=dict(state='FAILED',gets=0,response=0,
            fault='OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED')
        value=preflight.original_token_gate(row)
        self.assertEqual(value['status'],'STOP_RETAINED')
        self.assertEqual(value['reason'],preflight.FAILURE)
        self.assertIs(value['original_row'],row)
        self.assertFalse(value['market_authorized'])

    def test_any_used_token_including_blocked_or_pending_is_not_reusable(self):
        for state in ('PASS','FAILED','BLOCKED','PENDING'):
            with self.subTest(state=state):
                value=preflight.original_token_gate(dict(state=state))
                self.assertEqual(value['status'],'STOP_RETAINED')
                self.assertTrue(value['used'])

    def test_unused_token_alone_does_not_authorize_market(self):
        value=preflight.original_token_gate(None)
        self.assertEqual(value['status'],'UNUSED_TOKEN_ONLY_NOT_ADMISSION')
        self.assertFalse(value['used']);self.assertFalse(value['market_authorized'])

    def test_fixed_first_clock_and_hard_end_not_restarted(self):
        from datetime import datetime,timezone
        self.assertEqual(datetime.fromtimestamp(preflight.FIRST,timezone.utc).isoformat(),
            '2026-11-22T07:17:31+00:00')
        self.assertEqual(preflight.PREP_END-preflight.FIRST,10800)
        self.assertEqual(datetime.fromtimestamp(preflight.DEADLINE,timezone.utc).isoformat(),
            '2026-11-23T07:00:00+00:00')

    def test_conservative_full_prep_is_not_zero_cost_when_admission_refused(self):
        self.assertEqual(preflight.PREP_OBLIGATION,dict(cpu_millis=4500000,
            read_bytes=64*1024**3,output_bytes=2*1024**3,requests=0,response_bytes=0))
        self.assertEqual(preflight.BASELINE['requests'],91)
        self.assertEqual(preflight.BASELINE['response_bytes'],462893)

    def test_readonly_sqlite_refuses_writes_and_preserves_original_bytes(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'fixture.sqlite'
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE fixture(value TEXT)')
                db.execute('INSERT INTO fixture VALUES(?)',('retained',))
            before=path.read_bytes();db=preflight.readonly(path)
            try:
                self.assertEqual(db.execute('SELECT * FROM fixture').fetchall(),[('retained',)])
                with self.assertRaises(sqlite3.OperationalError):db.execute('DELETE FROM fixture')
            finally:db.close()
            self.assertEqual(path.read_bytes(),before)

    def test_metadata_reader_bounded_and_refuses_symlink(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'receipt.json';path.write_text(json.dumps(dict(status='fixture')))
            self.assertEqual(json.loads(preflight.read(path))['status'],'fixture')
            with self.assertRaises(Exception):preflight.read(path,1)
            alias=Path(temp)/'alias';alias.symlink_to(path)
            with self.assertRaises(Exception):preflight.read(alias)

    def test_missing_ledger_cannot_be_created_by_diagnostic(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'missing.sqlite'
            with self.assertRaises(sqlite3.OperationalError):preflight.readonly(path)
            self.assertFalse(path.exists())


if __name__=='__main__':unittest.main()
