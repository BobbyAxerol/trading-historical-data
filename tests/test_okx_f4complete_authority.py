"""Generated append-only ledgers only, not runtime/market qualification."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4finish_authority as predecessor
from tools.okx_overnight import f4complete_authority as a,f4finish_authority as parent
from tools.okx_overnight import f_finish_budget as finite


class CompleteAuthority(unittest.TestCase):
    def setUp(self):
        self.fixture=predecessor.Authority();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db;self.fixture.install()
        finite.reserve(self.db,binding=a.BINDING,token=parent.TOKEN,stage='F4',kind='PREP',
            source_sha='c'*64,budget=parent.PREP,now_ms=self.fixture.now+3)
        finite.settle(self.db,binding=a.BINDING,token=parent.TOKEN,actual=parent.PREP,
            outcome='BLOCKED',fault='FINISH_FIXED_RESERVATION_CAP_MISMATCH',now_ms=self.fixture.now+4)
        self.raw=b'generated COMPLETE card';self.now=a.FIRST*1000+1000
        task=patch.object(a,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());task.start();self.addCleanup(task.stop)

    def install(self):
        return a.install(self.db,proposal_raw=self.raw,source_sha256='d'*64,
            preflight_sha256='e'*64,now_ms=self.now)

    def test_only_stage_cap_changes_not_meta_reservations_starts_or_old_costs(self):
        meta=tuple(self.db.execute('SELECT binding,policy FROM meta').fetchone())
        before=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        value=self.install()['authority'];after=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        self.assertEqual(meta,tuple(self.db.execute('SELECT binding,policy FROM meta').fetchone()))
        for key in ('charged','per_stage','pending','new_worker_starts'):self.assertEqual(before[key],after[key])
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        self.assertEqual(value['retained_predecessor_debit'],a.RETAINED)
        self.assertEqual(value['allowed_native_pairs'],[[18,19],[20,21]])
        self.assertEqual(value['profiles']['transaction_wall_seconds'],6000)
        self.assertEqual(value['new_caps']['cpu_millis'],10000000)
        self.assertEqual(value['inclusive_caps']['cpu_millis'],15200000)

    def test_original_prep_clock_never_renews_to_packet_deadline(self):
        self.install()
        with self.assertRaises(finite.Refused):a.pending(self.db,now_ms=self.now+1)
        finite.reserve(self.db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha='d'*64,budget=a.PREP,now_ms=self.now+1)
        self.assertEqual(a.pending(self.db,now_ms=self.now+2)[0]['prep_end_epoch'],a.FIRST+5400)
        for stamp in ((a.PREP_END-60)*1000,a.DEADLINE*1000):
            with self.subTest(stamp=stamp),self.assertRaises(finite.Refused):a.pending(self.db,now_ms=stamp)

    def test_wrong_card_parent_fault_or_duplicate_install_refused(self):
        with self.assertRaises(finite.Refused):a.install(self.db,proposal_raw=b'wrong',source_sha256='d'*64,
            preflight_sha256='e'*64,now_ms=self.now)
        self.install()
        with self.assertRaises(finite.Refused):self.install()
        self.db.execute('UPDATE reservations SET fault=? WHERE token=?',('wrong',parent.TOKEN))
        with self.assertRaises(finite.Refused):a.authority(self.db)

    def test_no_second_market_token_no_pending_takeover(self):
        finite.reserve(self.db,binding=a.BINDING,token='9'*64,stage='F4',kind='PREP',
            source_sha='d'*64,budget=finite.costs(cpu_millis=1),now_ms=self.now)
        with self.assertRaises(finite.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_immutable_authority_and_exact_fixed_end(self):
        self.install()
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        self.assertEqual(a.DEADLINE,1795230000);self.assertEqual(a.WORKER_TOKEN,parent.WORKER_TOKEN)
        self.assertTrue(all(a.NEW[k]+a.RETAINED[k]<=a.CAPS[k] for k in a.NEW))


if __name__=='__main__':unittest.main()
