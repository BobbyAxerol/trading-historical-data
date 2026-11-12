"""Synthetic exact SQLite amendment/cap fixtures; never scan runtime market data."""
import copy
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_deadline import amendment_sha, effective_deadline
from collectors.okx.nonbook_precision_resume import continue_r4_verified_prefix
from collectors.okx.numeric_archive import sha
from collectors.okx import nonbook_r4 as r4
from tests import test_okx_nonbook_r4 as previous
from tests import test_okx_nonbook_archive as archive
from tests import test_okx_nonbook_precision_resume as prefix

MIB = 1024**2


class SqliteAmendmentTests(unittest.TestCase):
    def setUp(self):
        self.review = dict(previous.review_fixture(), failure_reason=r4.SQLITE_REASON,
            completed_files=158, final_pins=r4.SQLITE_FINAL_PINS.copy(),
            terminal_cpu_seconds=r4.SQLITE_CPU, prior_cpu_seconds_charged=4298,
            terminal_finished_epoch=r4.SQLITE_FINISHED, network=r4.SQLITE_NETWORK.copy())
        self.now = 1794492000
        self.document = r4.amendment(self.now, self.review)

    def check(self, document=None):
        return effective_deadline(1794468479.2531164, document or self.document,
            packet_sha256=r4.R3_PINS['registration.json'], inventory_sha256=r4.INVENTORY, now=self.now)

    def test_exact_caps_and_old_costs_are_not_reset(self):
        self.assertEqual(self.check(), self.now+18000)
        self.assertEqual(self.document['per_file_ledger_cap_bytes'], 512*MIB)
        self.assertEqual(self.document['per_file_output_cap_bytes'], 1536*MIB)
        self.assertEqual(self.document['total_cpu_seconds']-self.document['prior_cpu_seconds_charged'], 15702)
        self.assertTrue(self.document['sqlite_repair'])
        self.assertFalse(self.document['old_budgets_reset'])
        legacy = r4.amendment(self.now, previous.review_fixture())
        self.assertNotIn('sqlite_repair', legacy)
        self.assertNotIn('per_file_ledger_cap_bytes', legacy)

    def test_wrong_pins_failure_cpu_network_or_completion_count_rejected(self):
        for field, value in (('final_pins', {n:'a'*64 for n in r4.FINAL_NAMES}),
            ('failure_reason','NONBOOK_LEDGER_SQLITE_CORRUPT; preserve partials'),
            ('terminal_cpu_seconds',4296), ('completed_files',159),
            ('terminal_finished_epoch',r4.SQLITE_FINISHED+1), ('network',dict(r4.SQLITE_NETWORK,attempts=168))):
            with self.subTest(field=field), self.assertRaises(QualificationError):
                r4.amendment(self.now, dict(self.review, **{field:value}))

    def test_repair_flags_caps_or_approval_cannot_be_stripped_or_enlarged(self):
        for field,value in (('sqlite_repair',False), ('per_file_ledger_cap_bytes',513*MIB),
            ('per_file_output_cap_bytes',1537*MIB), ('repair_approval','OTHER'),
            ('total_cpu_seconds',20001), ('deadline_epoch',self.now+18001)):
            with self.subTest(field=field), self.assertRaises(QualificationError):
                self.check(dict(self.document, **{field:value}))

    def test_registration_requires_explicit_matching_repair_mode(self):
        original = dict(deadline_epoch=1794468479.2531164)
        reg = dict(status='OWNER_APPROVED_ONE_RETRY_T1_R4', review=self.review,
            deadline_amendment=self.document, deadline_amendment_sha256=amendment_sha(self.document),
            prior_cpu_seconds_charged=4298, deadline_epoch=self.document['deadline_epoch'],
            original_deadline_epoch=original['deadline_epoch'], old_budgets_reset=False,
            raw_deleted=0, sqlite_repair=True)
        r4.require_authority(reg, original, now=self.now)
        del reg['sqlite_repair']
        with self.assertRaisesRegex(QualificationError,'SQLITE_REGISTRATION_MODE'):
            r4.require_authority(reg, original, now=self.now)


class SqliteMetadataTests(unittest.TestCase):
    def setUp(self):
        self.fixture = f = previous.R4MetadataTests()
        f.setUp();self.addCleanup(f.doCleanups)
        checkpoint = json.loads((f.root/'recovery-r3-checkpoint.json').read_bytes())
        checkpoint['files'] += [dict(logical_file_key=k,rows=1,parts=1,duplicates=0,
            conflicting_revisions=0,reused=False) for k in f.keys[120:158]]
        f.write('recovery-r3-checkpoint.json',checkpoint)
        failure = json.loads((f.root/'recovery-r3-failure.json').read_bytes())
        failure.update(reason=r4.SQLITE_REASON,completed_files=158,total_cpu_seconds_charged=r4.SQLITE_CPU)
        f.write('recovery-r3-failure.json',failure)
        progress = json.loads((f.root/'recovery-r3-progress.json').read_bytes())
        progress['total_cpu_seconds_charged']=r4.SQLITE_CPU-0.1
        f.write('recovery-r3-progress.json',progress)
        f.observed['finished_at']=dt.datetime.fromtimestamp(r4.SQLITE_FINISHED,dt.timezone.utc).isoformat()
        with sqlite3.connect(f.ledger) as db:
            db.executemany('UPDATE tasks SET state=? WHERE k=?',
                [('CAPTURED' if n<159 else 'PENDING',k) for n,k in enumerate(f.keys)])
            db.execute('DELETE FROM attempts')
            db.executemany('INSERT INTO attempts VALUES (?,?)',[
                ('rest_crosscheck' if n<8 else 'archive',163310143 if n==0 else 1) for n in range(167)])
        for name,value in (('SQLITE_FINAL_PINS',{n:sha(f.root/n) for n in r4.FINAL_NAMES}),
            ('SQLITE_NEXT_KEY',f.keys[158])):
            mocked=patch.object(r4,name,value);mocked.start();self.addCleanup(mocked.stop)
        self.before={p:p.read_bytes() for p in f.root.rglob('*') if p.is_file()}

    def test_exact_amendment_accepts_early_sqlite_stop_read_only(self):
        result=self.fixture.review(sqlite_repair=True)
        self.assertEqual(result['completed_files'],158)
        self.assertEqual(result['prior_cpu_seconds_charged'],4298)
        self.assertEqual(result['network'],r4.SQLITE_NETWORK)
        self.assertEqual(self.before,{p:p.read_bytes() for p in self.fixture.root.rglob('*') if p.is_file()})

    def test_original_cpu_time_grant_does_not_accept_sqlite_failure(self):
        with self.assertRaisesRegex(QualificationError,'ONLY_CPU_TIME_STOP'):self.fixture.review()

    def test_wrong_final_pin_or_next_task_is_not_implicitly_repinned(self):
        with patch.object(r4,'SQLITE_NEXT_KEY','f'*64), self.assertRaisesRegex(QualificationError,'SQLITE_EXACT_PINNED_INPUTS'):
            self.fixture.review(sqlite_repair=True)
        self.fixture.write('recovery-r3-failure.json',dict(reason=r4.SQLITE_REASON))
        with self.assertRaisesRegex(QualificationError,'SQLITE_EXACT_PINNED_INPUTS'):
            self.fixture.review(sqlite_repair=True)


class SqliteEncoderTests(unittest.TestCase):
    def test_explicit_512_cap_keeps_exact_amount24_and_small_physical_ledger(self):
        helper=archive.NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            result,_,_=helper.run_fixture(root,[helper.trade(size='0.0060349999999999996')],
                encode_options=dict(output_cap=1536*MIB,ledger_cap_bytes=512*MIB,
                                    numeric_profile=NONBOOK_NUMERIC_PROFILE))
            self.assertEqual(result['private_ledger_cap_bytes'],512*MIB)
            self.assertLess(result['private_ledger_bytes'],MIB)
            self.assertEqual(helper.values(root,result)[0]['quantity'],Decimal('0.0060349999999999996'))
            self.assertLess(sum(p.stat().st_size for p in (root/'candidate').iterdir()),1536*MIB)

    def test_default_cap_remains_192_for_same_recovery_output_budget(self):
        helper=archive.NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            result,_,_=helper.run_fixture(Path(folder),encode_options=dict(output_cap=1536*MIB))
            self.assertEqual(result['private_ledger_cap_bytes'],192*MIB)

    def test_invalid_cap_or_insufficient_journal_reserve_refuses_before_destination(self):
        helper=archive.NonbookArchiveTests()
        for cap,budget in ((True,1536*MIB),(512*MIB+4096,1536*MIB),(16385,1536*MIB),
            (512*MIB,1024*MIB)):
            with self.subTest(cap=cap,budget=budget), tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                with self.assertRaises(QualificationError):
                    helper.run_fixture(root,encode_options=dict(output_cap=budget,ledger_cap_bytes=cap))
                self.assertFalse((root/'candidate').exists())

    def test_prefix_transmits_explicit_cap_only_to_new_files_and_preserves_old_bytes(self):
        helper=previous.R4PrefixTests();helper.setUp();self.addCleanup(helper.doCleanups)
        seen=[]
        def encode(*args,**options):
            seen.append(options['ledger_cap_bytes'])
            return prefix.PrecisionResumeTests.encode(helper,*args,**options)
        reviewed=helper.review()
        refs=continue_r4_verified_prefix(helper.root,helper.plan,reviewed,helper.ledger,
            {k:k for k in helper.keys},opener=object(),guard=lambda *a:None,encoder=encode,
            now=lambda:1,emit=lambda v:None,ledger_cap_bytes=512*MIB)
        self.assertEqual(len(refs),248)
        self.assertEqual(seen,[512*MIB]*161)
        self.assertEqual(helper.captures,helper.keys[87:])
        self.assertEqual({p:p.read_bytes() for p in helper.original},helper.original)


if __name__=='__main__':unittest.main()
