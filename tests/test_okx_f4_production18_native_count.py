"""Generated SQLite only; no original ledger, daemon, provider or native IO."""
from contextlib import ExitStack
import hashlib
import sqlite3
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4_production18_native_count as c


class NativeCountTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(self.db.close)
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.old=b'generated-original';self.raw=b'generated-count';self.binding='a'*64
        self.stack.enter_context(patch.object(c.original,'PROPOSAL_SHA256',hashlib.sha256(self.old).hexdigest()))
        self.stack.enter_context(patch.object(c,'PROPOSAL_SHA256',hashlib.sha256(self.raw).hexdigest()))
        c.finite.create(self.db,binding=self.binding,now_ms=c.original.FIRST*1000)
        c.original.install(self.db,binding=self.binding,source_sha256='b'*64,
            proposal_raw=self.old,now_ms=c.original.FIRST*1000+1)
        c.finite.reserve(self.db,binding=self.binding,token=c.packet.TOKEN,stage='F4',kind='PREP',
            source_sha='c'*64,budget=c.original.PREP,now_ms=c.original.FIRST*1000+2)

    def install(self,**changes):
        return c.install(self.db,**dict(dict(binding=self.binding,source_sha256='d'*64,
            proposal_raw=self.raw,previous_results_sha256=['e'*64,'f'*64],
            now_ms=c.original.FIRST*1000+3),**changes))

    def test_absence_preserves_three_and_record_allows_exact_four(self):
        self.assertEqual(c.effective_max(self.db),3)
        self.install();self.assertEqual(c.effective_max(self.db),4)

    def test_original_approval_policy_costs_pending_and_market_counter_unchanged(self):
        before=c.finite.status(self.db,binding=self.binding,now_ms=c.original.FIRST*1000+3)
        old=self.db.execute('SELECT * FROM '+c.original.TABLE).fetchall()
        self.install()
        self.assertEqual(self.db.execute('SELECT * FROM '+c.original.TABLE).fetchall(),old)
        self.assertEqual(c.finite.status(self.db,binding=self.binding,now_ms=c.original.FIRST*1000+4),before)

    def test_exact_card_clock_and_binding_fail_closed(self):
        for changes in (dict(proposal_raw=b'wrong'),dict(now_ms=c.original.DEADLINE*1000),
                dict(binding='0'*64),dict(previous_results_sha256=['e'*64])):
            with self.subTest(changes=changes),self.assertRaises(c.finite.Refused):self.install(**changes)
        self.assertEqual(c.effective_max(self.db),3)

    def test_no_second_install_or_mutation(self):
        self.install()
        with self.assertRaises(c.finite.Refused):self.install()
        for sql in ('UPDATE '+c.TABLE+' SET body=body','DELETE FROM '+c.TABLE):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_missing_original_pending_prep_is_not_new_authority(self):
        c.finite.settle(self.db,binding=self.binding,token=c.packet.TOKEN,actual=c.original.PREP,
            outcome='PASS',now_ms=c.original.FIRST*1000+3)
        with self.assertRaises(c.finite.Refused):self.install()


if __name__=='__main__':unittest.main()
