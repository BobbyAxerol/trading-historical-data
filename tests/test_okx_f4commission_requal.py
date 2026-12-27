"""Generated records only: no activation, provider, runtime or container IO."""
from copy import deepcopy
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4commission_requal as q,f4r_context as c


class RequalificationTests(unittest.TestCase):
    def body(self):
        return dict(q.expected(),parent_sha256='a'*64,source_sha256='c'*64,retained_sha256='d'*64)

    def test_fixed_clock_and_no_new_money_or_token(self):
        body=q.validate(self.body())
        self.assertEqual(body['prep_caps'],q.a.PREP)
        self.assertEqual(body['new_caps'],q.a.NEW)
        self.assertEqual(body['worker_token'],q.a.WORKER_TOKEN)
        self.assertEqual(body['max_native_starts'],4)
        self.assertFalse(body['market_retry'])
        self.assertEqual(q.a.expected()['max_matching_starts'],2)
        self.assertEqual((body['first_epoch'],body['prep_end_epoch'],body['deadline_epoch']),
            (1795331851,1795356000,1795417200))
        self.assertEqual(q.a.PREP_END,1795342651)

    def test_exact_record_rejects_numeric_or_free_scope(self):
        for key in ('prep_end_epoch','max_native_starts','max_matching_starts','max_actual_starts'):
            body=self.body();body[key]+=1
            with self.assertRaises(Exception):q.validate(body)
        body=self.body();body['extra']=True
        with self.assertRaises(Exception):q.validate(body)

    def test_new_context_paths_and_unchanged_measurement_bounds(self):
        from tools.okx_overnight import f4full_measure as m
        with patch.dict(os.environ,{c.KEY:c.COMMISSION_REQUAL_NAME}):
            ctx=c.context()
            self.assertEqual(ctx['native_pair'],('native-88-2g','native-89-1g'))
            self.assertEqual(ctx['prep_end'],q.PREP_END)
            self.assertEqual(m.folder().name,'full-density-commissioning-requal')
            self.assertTrue(m.container_name('finite').endswith('-requal-finite'))
        for profile in ('finite','ongoing'):
            self.assertEqual(m.measurement_limits(profile,context_name=c.COMMISSION_REQUAL_NAME),q.a.MATCHING[profile])

    def test_authenticated_record_never_parent_repins(self):
        body=self.body();raw=q.f.encoded(body).decode();pin=hashlib.sha256(raw.encode()).hexdigest()
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE '+q.TABLE+'(body,sha256)')
            db.execute('INSERT INTO '+q.TABLE+' VALUES(?,?)',(raw,pin))
            self.assertEqual(q.authenticate(db,'a'*64),(body,pin))
            with self.assertRaises(Exception):q.authenticate(db,'e'*64)
            db.execute('UPDATE '+q.TABLE+" SET sha256='changed'")
            with self.assertRaises(Exception):q.authenticate(db,'a'*64)

    def test_terminal_rejects_oom_live_restart_wrong_exit(self):
        actual=dict(State=dict(Running=False,Pid=0,ExitCode=1,OOMKilled=False),RestartCount=0)
        q.terminal(actual,exit_code=1)
        for key,value in (('Running',True),('Pid',2),('OOMKilled',True),('ExitCode',0)):
            changed=deepcopy(actual);changed['State'][key]=value
            with self.assertRaises(Exception):q.terminal(changed,exit_code=1)
        changed=deepcopy(actual);changed['RestartCount']=1
        with self.assertRaises(Exception):q.terminal(changed,exit_code=1)

    def fixture(self,db):
        db.execute('CREATE TABLE reservations(token,stage,kind,state,reserved,gets,response)')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?)',
            (q.a.TOKEN,'F4','PREP','PENDING',json.dumps(q.a.PREP),0,0))

    def test_install_append_only_original_pending_unchanged(self):
        card=b'generated approved card'
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            self.fixture(db);before=db.execute('SELECT * FROM reservations').fetchall()
            with patch.object(q,'PROPOSAL',hashlib.sha256(card).hexdigest()),\
                    patch.object(q.a,'authority',return_value=({},'a'*64)),patch.object(q.f,'_meta'):
                value=q.install(db,proposal_raw=card,source_sha256='c'*64,
                    retained_sha256='d'*64,now_ms=(q.a.PREP_END+1)*1000)
                self.assertEqual(q.authenticate(db,'a'*64)[1],value['sha256'])
                self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
                for sql in ('DELETE FROM '+q.TABLE,'UPDATE '+q.TABLE+" SET sha256='changed'"):
                    with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)
                with self.assertRaises(Exception):q.install(db,proposal_raw=card,
                    source_sha256='c'*64,retained_sha256='d'*64,now_ms=(q.a.PREP_END+2)*1000)

    def test_bad_card_late_clock_or_used_stage9_cannot_install(self):
        card=b'generated approved card'
        for bad in ('card','clock','stage9'):
            with sqlite3.connect(':memory:',isolation_level=None) as db:
                self.fixture(db)
                if bad=='stage9':db.execute('INSERT INTO reservations(token) VALUES(?)',(q.a.WORKER_TOKEN,))
                with patch.object(q,'PROPOSAL',hashlib.sha256(card).hexdigest()),\
                        patch.object(q.a,'authority',return_value=({},'a'*64)),patch.object(q.f,'_meta'):
                    with self.assertRaises(Exception):q.install(db,proposal_raw=b'bad' if bad=='card' else card,
                        source_sha256='c'*64,retained_sha256='d'*64,
                        now_ms=(q.PREP_END-5880 if bad=='clock' else q.a.PREP_END+1)*1000)
                self.assertFalse(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(q.TABLE,)).fetchone())

    def test_hot_record_change_fails_without_waiting_for_refresh(self):
        a=q.a;a._DEADLINE_WITNESSES.clear()
        try:
            with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.COMMISSION_REQUAL_NAME}):
                old=dict(a.expected(),source_sha256='c'*64,parent_authority_sha256='d'*64)
                raw=q.f.encoded(old).decode();pin=hashlib.sha256(raw.encode()).hexdigest()
                db.execute('CREATE TABLE '+a.TABLE+'(body,sha256)');db.execute('INSERT INTO '+a.TABLE+' VALUES(?,?)',(raw,pin))
                body=self.body();body['parent_sha256']=pin
                rawq=q.f.encoded(body).decode();pinq=hashlib.sha256(rawq.encode()).hexdigest()
                db.execute('CREATE TABLE '+q.TABLE+'(body,sha256)');db.execute('INSERT INTO '+q.TABLE+' VALUES(?,?)',(rawq,pinq))
                with patch.object(a,'authority',return_value=(old,pin)) as check,patch.object(a.time,'monotonic',return_value=100):
                    for _ in range(1000):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
                    check.assert_called_once()
                    changed=dict(body,retained_sha256='f'*64);rawnew=q.f.encoded(changed).decode()
                    db.execute('UPDATE '+q.TABLE+' SET body=?,sha256=?',(rawnew,hashlib.sha256(rawnew.encode()).hexdigest()))
                    with self.assertRaises(Exception):a.authenticated_deadline(db)
        finally:a._DEADLINE_WITNESSES.clear()
