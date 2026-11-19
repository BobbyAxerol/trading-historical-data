"""Generated FINISH-NOW accounting/admission fixtures, not market proof."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4now_authority as a,f4now_day as day
from tools.okx_overnight import f_finish_budget as f,n04_budget as daily,f4r_context as c

class NowAuthority(unittest.TestCase):
    def setUp(self):
        from tests.test_okx_f4complete_m5 import PrecreateSuccessor
        self.old=PrecreateSuccessor();self.old.setUp();self.addCleanup(self.old.doCleanups)
        self.old.close();self.old.install();self.db=self.old.db;self.now=self.old.now+10
        f.reserve(self.db,binding=a.BINDING,token=a.OLD_FINITE,stage='F4',kind='WORKER',
            source_sha=a.OLD_SOURCE,budget=a.OLD_BUDGET,now_ms=self.now)
        self.card=b'generated exact FINISH-NOW approved card'
        _,pin=a.parent.authority(self.db)
        for key,value in (('PARENT_SHA',pin),('PROPOSAL',hashlib.sha256(self.card).hexdigest())):
            task=patch.object(a,key,value);task.start();self.addCleanup(task.stop)

    def close(self):
        f.settle(self.db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,now_ms=self.now+1)

    def install(self):
        return a.install(self.db,proposal_raw=self.card,source_sha256='a'*64,
            preget_proof_sha256='b'*64,now_ms=self.now+2)

    def test_pending_predecessor_refused(self):
        with self.assertRaises(f.Refused):self.install()
        self.assertFalse(a.exists(self.db))

    def test_full_debt_original_policy_and_rows_retained(self):
        self.close();before=f.status(self.db,binding=a.BINDING,now_ms=self.now+2)
        self.install();after=f.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(before['charged'],after['charged'])
        self.assertEqual(before['policy_sha256'],after['policy_sha256'])
        self.assertEqual(after['effective_stage_caps']['F4'],a.STAGE_CAP)
        self.assertEqual(after['charged']['requests'],0)
        self.assertGreater(after['charged']['read_bytes'],a.OLD_BUDGET['read_bytes'])

    def test_exact_fifth_worker_not_blanket_permission(self):
        self.close();self.install()
        with self.assertRaises(f.Refused):f.reserve(self.db,binding=a.BINDING,token='c'*64,
            stage='F4',kind='WORKER',source_sha='d'*64,budget=f.costs(),now_ms=self.now+3)
        f.reserve(self.db,binding=a.BINDING,token=a.WORKER_TOKEN,stage='F4',kind='WORKER',
            source_sha='d'*64,budget=f.costs(cpu_millis=1),now_ms=self.now+3)

    def test_mutation_delete_and_changed_network_refused(self):
        self.close();self.install()
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)
        self.db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.OLD_FINITE,))
        with self.assertRaises(f.Refused):a.authority(self.db)

    def test_full_card_arithmetic_and_fixed_end(self):
        self.assertEqual(a.CAPS['read_bytes'],a.parent.CAPS['read_bytes']+a.NEW['read_bytes'])
        self.assertEqual(a.WHOLE_READ_CAP,a.parent.WHOLE_READ_CAP+176*f.GIB)
        self.assertEqual(a.DEADLINE,a.parent.DEADLINE)
        self.assertTrue(all(a.RETAINED[k]+a.NEW[k]<=a.CAPS[k] for k in a.NEW))

class ScopedDay(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.now=a.FIRST*1000+1000
        self.shared=daily.DailyLedger(Path(self.temp.name)/'budget.sqlite',binding='a'*64,now_ms=self.now)
        self.addCleanup(self.shared.db.close)
        self.body=dict(a.expected(),source_sha256='b'*64,preget_proof_sha256='c'*64)
        self.receipt=dict(authority=self.body,sha256=hashlib.sha256(f.encoded(self.body)).hexdigest())
        self.env=patch.dict(os.environ,{c.KEY:c.NOW_NAME});self.env.start();self.addCleanup(self.env.stop)

    def install(self):day.install(self.shared.db,self.receipt)

    def test_no_table_or_legacy_context_never_increases_caps(self):
        self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)
        self.install()
        with patch.dict(os.environ,{c.KEY:c.COMPLETE_M5_NAME}):
            self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)

    def test_immutable_append_changes_only_scoped_ceiling_not_meta_or_costs(self):
        before=self.shared.db.execute('SELECT * FROM meta').fetchone()
        self.install()
        self.assertEqual(tuple(before),tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()))
        state=self.shared.report(now_ms=self.now)
        self.assertEqual(state['caps'],a.DAY_CAPS);self.assertEqual(state['charged'],daily.costs())
        self.assertEqual(daily.CAPS['read_bytes'],64*f.GIB)
        with self.assertRaises(sqlite3.IntegrityError):self.shared.db.execute('DELETE FROM '+day.TABLE)

    def test_expiry_and_completion_restore_base_without_refund(self):
        self.install()
        self.assertEqual(daily.effective_caps(self.shared.db,a.DEADLINE*1000),daily.CAPS)
        self.shared.db.execute('CREATE TABLE '+day.DONE+'(body TEXT)')
        self.assertEqual(daily.effective_caps(self.shared.db,self.now),daily.CAPS)

    def test_same_shared_reservation_can_use_approved_higher_read(self):
        self.install();cost=daily.costs(cpu_millis=1000,read_bytes=80*f.GIB,wall_millis=120000)
        value=self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,limits=cost,now_ms=self.now+1)
        self.assertEqual(value['limits'],cost)
        self.assertEqual(self.shared.report(now_ms=self.now+2)['charged']['read_bytes'],80*f.GIB)

    def test_quota_deferral_writes_no_work_or_clock(self):
        self.install();before=tuple(self.shared.db.execute('SELECT * FROM meta').fetchone())
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(read_bytes=257*f.GIB,wall_millis=120000),now_ms=self.now+1)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)
        self.assertEqual(tuple(self.shared.db.execute('SELECT * FROM meta').fetchone()),before)

    def test_full_lease_must_fit_same_day(self):
        self.install();stamp=(self.now//daily.DAY+1)*daily.DAY-120000
        with self.assertRaises(daily.AdmissionWait):self.shared.reserve(kind='work',cycle='d'*64,item='e'*64,
            limits=daily.costs(wall_millis=240000),now_ms=stamp)
        self.assertEqual(self.shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_initial_mode_priority_and_no_unproven_observation(self):
        self.install();self.assertEqual(day.wanted(self.shared.db),'venue')
        self.shared.db.execute('INSERT INTO '+day.OBS+" VALUES('venue','{}','bad')")
        with self.assertRaises(f.Refused):day.wanted(self.shared.db)

    def test_tampered_authority_is_not_a_grant(self):
        bad=copy.deepcopy(self.receipt);bad['authority']['day_caps']['requests']+=1
        with self.assertRaises(f.Refused):day.install(self.shared.db,bad)

class Context(unittest.TestCase):
    def test_new_context_pairs_paths_and_legacy_bounds(self):
        for name,pair in ((c.NOW_NAME,('native-36-2g','native-37-1g')),
                (c.NOW_CORRECTED_NAME,('native-38-2g','native-39-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context();self.assertEqual(value['stage'].name,'f4-stage-5')
                self.assertEqual(value['native_pair'],pair)
                self.assertEqual(c.expanded_cap(),6*1024**2)
        with patch.dict(os.environ,{c.KEY:''}):
            self.assertEqual(c.expanded_cap(),4*1024**2)
            self.assertEqual(c.stage_pattern(),'f4-stage-[1-4]')

if __name__=='__main__':unittest.main()
