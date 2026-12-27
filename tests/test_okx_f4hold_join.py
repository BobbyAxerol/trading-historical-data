"""Generated ledgers only; no runtime grant, source proof or provider requests."""
from copy import deepcopy
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4hold_join as j,f4r_context as c
from tools.okx_overnight import f4reschedule_authority as a,f_finish_budget as f
from tools.okx_overnight import f4commission_network as network
from tools.okx_overnight.f4r_authority import immutable_record


def fixture_db(db):
    db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage,kind,state,source_sha,'
        'reserved,actual,gets,response)')
    db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',
        (a.OBS_TOKEN,'F4','PROBE','PENDING','d'*64,json.dumps(a.OBS_NETWORK),None,0,0))
    db.commit();db.execute('BEGIN')


class HoldJoinTests(unittest.TestCase):
    def body(self):
        return dict(deepcopy(j.expected()),parent_authority_sha256='b'*64,
            source_commit='c'*40,source_sha256='d'*64,retained_sha256='e'*64)

    def fixture(self):
        from contextlib import ExitStack
        stack=ExitStack();self.addCleanup(stack.close)
        db=sqlite3.connect(':memory:');self.addCleanup(db.close);fixture_db(db)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}))
        stack.enter_context(patch.object(network,'a',a))
        stack.enter_context(patch.object(a,'authority',return_value=({},'b'*64)))
        stack.enter_context(patch.object(f,'_meta',return_value=(a.BINDING,f.policy_sha(),0,None,0,None)))
        return db

    def check(self,db):return j.finite_prework(db,source_sha='d'*64,now_ms=1795410000000)

    def test_explicit_same_authority_and_original_budget_clock(self):
        with patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}):
            self.assertIs(c.authority_module(c.HOLD_JOIN_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-96-2g','native-97-1g'))
            self.assertEqual((c.context()['token'],c.context()['first'],c.context()['prep_end'],c.context()['deadline']),
                (a.TOKEN,a.FIRST,a.PREP_END,a.DEADLINE))
        self.assertEqual(j.expected()['max_native_starts'],a.expected()['max_native_starts'])

    def test_exact_append_only_qualification_never_rewrites_original(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}):
            pin=immutable_record(db,j.TABLE,self.body())
            self.assertEqual(j.authenticate(db,parent_sha256='b'*64)[1],pin)
            with self.assertRaisesRegex(Exception,'ORIGINAL_RESCHEDULE'):
                j.authenticate(db,parent_sha256='f'*64)
            for sql in ('DELETE FROM '+j.TABLE,'UPDATE '+j.TABLE+" SET body='{}'"):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)
            self.assertFalse(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(a.TABLE,)).fetchone())

    def test_caps_clock_retired_or_extra_field_cannot_drift(self):
        for key,value in (('prep_token','f'*64),('deadline_epoch',a.DEADLINE+1),
                ('max_native_starts',10),('native_numbers',[95,96]),('max_source_corrections',3),
                ('provider_authority',True)):
            bad=self.body();bad[key]=value
            with self.assertRaises(Exception):j.validate(bad)

    def test_qualification_retires_old_candidate_authority_contexts(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,\
                patch.object(a,'base_authority',return_value=({},'b'*64)):
            immutable_record(db,j.TABLE,self.body())
            for name in (c.RESCHEDULE_NAME,c.RESCHEDULE_CORRECTED_NAME):
                with patch.dict(os.environ,{c.KEY:name}):
                    with self.assertRaisesRegex(Exception,'CONTEXT_RETIRED'):a.authority(db)
            with patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}):a.authority(db)

    def test_unknown_or_corrupt_witness_has_no_authority(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.HOLD_JOIN_NAME}):
            with self.assertRaises(Exception):j.authenticate(db,parent_sha256='b'*64)
            db.execute('CREATE TABLE '+j.TABLE+'(body,sha256)')
            db.execute('INSERT INTO '+j.TABLE+' VALUES(?,?)',(json.dumps(self.body()),'0'*64))
            with self.assertRaisesRegex(Exception,'IMMUTABLE'):j.authenticate(db,parent_sha256='b'*64)

    def test_only_exact_passive_hold_preserved_without_settlement(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations').fetchall()
        value=self.check(db)
        self.assertEqual(value['token'],a.OBS_TOKEN);self.assertFalse(value['provider_authority'])
        self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
        self.assertTrue(db.in_transaction)

    def test_real_validator_rejects_source_amount_counter_kind_token_and_actual(self):
        db=self.fixture()
        for key,value in (('source_sha','f'*64),('reserved',json.dumps(dict(a.OBS_NETWORK,requests=411))),
                ('gets',1),('response',1),('kind','WORKER'),('stage','F3'),('token','e'*64),('actual','{}')):
            old=db.execute('SELECT '+key+' FROM reservations').fetchone()[0]
            db.execute('UPDATE reservations SET '+key+'=?',(value,))
            with self.assertRaises(Exception):self.check(db)
            db.execute('UPDATE reservations SET '+key+'=?',(old,))

    def test_any_additional_prep_worker_probe_still_refuses(self):
        db=self.fixture()
        for kind in ('PREP','WORKER','PROBE'):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',
                ('e'*64,'F4',kind,'PENDING','d'*64,'{}',None,0,0))
            with self.assertRaisesRegex(Exception,'NO_FINITE_WORK'):self.check(db)
            db.execute('DELETE FROM reservations WHERE token=?',('e'*64,))

    def test_authority_stop_and_unlocked_snapshot_still_refuse(self):
        db=self.fixture()
        with patch.object(a,'authority',side_effect=ValueError('BAD_AUTHORITY')):
            with self.assertRaisesRegex(Exception,'BAD_AUTHORITY'):self.check(db)
        with patch.object(f,'_meta',side_effect=ValueError('STOPPED')):
            with self.assertRaisesRegex(Exception,'STOPPED'):self.check(db)
        db.commit()
        with self.assertRaisesRegex(Exception,'LOCKED_ORIGINAL'):self.check(db)

    def test_legacy_context_never_inherits_exception(self):
        db=self.fixture()
        for name in (c.RESCHEDULE_NAME,c.RESCHEDULE_CORRECTED_NAME,c.CLOCK_NAME,c.PINJOIN_NAME,''):
            with patch.dict(os.environ,{c.KEY:name}):
                with self.assertRaisesRegex(Exception,'NO_FINITE_WORK'):self.check(db)

    def test_settled_unknown_cost_or_unknown_state_blocks(self):
        db=self.fixture()
        for state,actual in (('FAILED',None),('PASS',None),('UNKNOWN','{}')):
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',
                ('e'*64,'F4','PROBE',state,'d'*64,'{}',actual,0,0))
            with self.assertRaisesRegex(Exception,'UNKNOWN_FINITE'):self.check(db)
            db.execute('DELETE FROM reservations WHERE token=?',('e'*64,))

    def test_empty_pending_is_clean_but_still_authenticates(self):
        db=self.fixture();db.execute('DELETE FROM reservations')
        self.assertIsNone(self.check(db))
        with patch.object(a,'authority',side_effect=ValueError('NO_QUALIFICATION')):
            with self.assertRaisesRegex(Exception,'NO_QUALIFICATION'):self.check(db)

    def test_known_blocked_terminal_retains_actual_cost_and_is_not_live_work(self):
        db=self.fixture()
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',
            ('e'*64,'F4','PREP','BLOCKED','d'*64,json.dumps(a.PREP),json.dumps(a.PREP),0,0))
        self.assertEqual(self.check(db)['token'],a.OBS_TOKEN)

    def test_fresh_import_routes_without_legacy_candidate_or_clock_reset(self):
        code='''from tools.okx_overnight import f4r_context as c
from tools.okx_overnight import f4_production18_native as n,f4full_measure as m,f4now_day as day
assert n.folder_for(96,2).name=='native-96-2g'
assert n.folder_for(97,1).name=='native-97-1g'
assert m.folder().name=='full-density-clock-corrected'
assert day.TABLE=='f4_stage9_reschedule_shared_authority_20261123'
try:n.folder_for(95,1)
except AssertionError:pass
else:raise AssertionError('retired profile')
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.HOLD_JOIN_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)


if __name__=='__main__':unittest.main()
