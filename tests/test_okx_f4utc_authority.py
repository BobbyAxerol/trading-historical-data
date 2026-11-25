"""Generated sixth-hold fixtures; no runtime/provider writes or grant."""
import copy
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4utc_authority as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

class UTCAuthorityTests(unittest.TestCase):
    def body(self):return dict(a.expected(),parent_sha256='a'*64,source_commit='b'*40,
        source_sha256='c'*64,retained_sha256='d'*64)
    def fixture(self,*,new=False):
        db=sqlite3.connect(':memory:',isolation_level=None);self.addCleanup(db.close)
        f.create(db,binding=a.BINDING,now_ms=f.ACTIVATED*1000)
        caps=a.old_caps()
        if new:caps[a.TOKEN]=a.PREP
        counters={a.parent.TOKEN:(20,99432),a.parent.parent.parent.parent.TOKEN:(20,99425),
            a.parent.parent.parent.parent.parent.TOKEN:(20,99325)}
        for token,cap in caps.items():
            gets,response=counters.get(token,(0,0))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,?,?)',
                (token,'F4','PREP','c'*64,f.encoded(cap).decode(),'PENDING',f.ACTIVATED*1000,gets,response))
        return db
    def test_fixed_clocks_not_a_new_t0(self):
        self.assertEqual(a.PREP_END,1795651200);self.assertEqual(a.DEADLINE,a.parent.DEADLINE)
        self.assertEqual(a.FIRST,a.parent.FIRST);self.assertEqual(a.PREPARATION_FIRST,a.parent.PREPARATION_FIRST)
        for now in (a.PREP_END,a.PREP_END+1,True,a.parent.ACTIVATION_FIRST-1):
            with self.assertRaises(f.Refused):a.clock(now)
        a.clock(a.PREP_END-.001)
    def test_exact_financial_card_not_broad_default(self):
        self.assertEqual(a.NEW['cpu_millis'],43300000)
        self.assertEqual(a.PRICING_PREP['requests'],80)
        self.assertEqual(a.PRICING_PREP['cpu_millis'],31800000)
        self.assertEqual(a.NEW['requests'],3200)
        self.assertEqual(a.FINITE_CAPS['requests'],a.parent.FINITE_CAPS['requests'])
        self.assertEqual(a.WHOLE_CAPS['requests'],a.parent.WHOLE_CAPS['requests'])
        self.assertEqual(a.DAY_CAPS,a.parent.DAY_CAPS);self.assertEqual(a.DATED_CAPS,a.parent.DATED_CAPS)
        self.assertEqual(a.FINITE_COMPONENT['cpu_millis'],5300000)
    def test_plan_all_actions_counted_once(self):
        plan=a.plan();actions=plan['actions']
        self.assertEqual(plan['full_wall_upper_seconds'],11210)
        self.assertEqual(sum(r['cpu_millis'] for r in actions.values()),3650000)
        self.assertEqual(len(actions),16)
        for name in ('freeze_a','native_a','freeze_b','native_b','finite','ongoing','create',
                'calendar','renewal_config','renewal','whole_fit_prepare'):
            self.assertIn(a.action_key(name),actions)
    def test_old_five_and_new_sixth_are_separate_full_rows(self):
        db=self.fixture(new=True);self.assertEqual(len(a.hold_rows(db)),6)
        self.assertEqual(sum(r[5] for r in a.hold_rows(db)),60)
        with patch.object(a,'authority',return_value=(self.body(),'f'*64)):
            with self.assertRaises(f.Refused):a.prep_holds(db)
            db.execute('UPDATE reservations SET gets=20,response=100000 WHERE token=?',(a.TOKEN,))
            holds=a.prep_holds(db)
            self.assertEqual(sum(v['requests'] for _,v in holds),80)
            self.assertEqual(sum(v['cpu_millis'] for _,v in holds),31800000)
    def test_any_legacy_counter_or_reserved_cost_change_stops(self):
        for column,value in (('gets',19),('response',99431),('state','PASS'),('reserved','{}')):
            db=self.fixture()
            db.execute('UPDATE reservations SET '+column+'=? WHERE token=?',(value,a.parent.TOKEN))
            with self.subTest(column=column),self.assertRaises(f.Refused):a.hold_rows(db,include_new=False)
    def test_unknown_pending_cannot_be_hidden(self):
        db=self.fixture(new=True)
        db.execute("INSERT INTO reservations VALUES(?,?,?,?,?,NULL,'PENDING',NULL,?,NULL,0,0)",
            ('e'*64,'F4','PROBE','f'*64,f.encoded(f.costs()).decode(),f.ACTIVATED*1000))
        with self.assertRaises(f.Refused):a.hold_rows(db)
    def test_explicit_context_routes_distinct_authority_and_native_pair(self):
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}):
            self.assertTrue(a.selected());self.assertFalse(a.parent.selected())
            self.assertIs(c.authority_module(c.UTC_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-120-2g','native-121-1g'))
            self.assertEqual(c.context()['token'],a.TOKEN)
            self.assertNotEqual(a.TOKEN,a.parent.TOKEN)
            self.assertEqual(c.context()['stage_name'],'f4-stage-9')
    def test_install_keeps_every_old_row_then_reserves_only_one_new_hold(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}),patch.object(a,'predecessor',return_value='a'*64):
            result=a.install(db,source_commit='b'*40,source_sha256='c'*64,retained_sha256='d'*64,
                now_ms=1795603000000)
            self.assertEqual(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),before)
            f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha='c'*64,
                budget=a.PREP,now_ms=1795603000000)
            self.assertEqual(len(a.hold_rows(db)),6)
            self.assertEqual(a.runtime_binding(db,result),a.BINDING)
            with self.assertRaises(f.Refused):
                a.install(db,source_commit='b'*40,source_sha256='c'*64,retained_sha256='d'*64,
                    now_ms=1795603000000)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+a.TABLE)
            with self.assertRaises(f.Refused):
                f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha='c'*64,
                    budget=a.PREP,now_ms=1795603000000)
    def test_tampered_card_or_runtime_receipt_stops(self):
        for key in ('prep_end_epoch','deadline_epoch','max_native','max_corrections'):
            value=self.body();value[key]+=1
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(value)
        body=self.body();body['old_costs_reset']=0
        with self.assertRaises(f.Refused):a.validate(body)
        db=self.fixture();body=self.body();pin=immutable_record(db,a.TABLE,body)
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}),patch.object(a,'predecessor',return_value='a'*64):
            with self.assertRaises(f.Refused):a.runtime_binding(db,dict(authority=body,sha256='0'*64))
            self.assertEqual(a.authority(db),(body,pin))

if __name__=='__main__':unittest.main()
