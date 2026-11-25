"""Generated sixth-hold fixtures; no runtime/provider writes or grant."""
import copy
import hashlib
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
        db=UTCDeadlineCacheTests.fixture(self,new_hold=False,include_utc=False)
        self.addCleanup(a._DEADLINE_WITNESSES.clear)
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        with patch.dict(os.environ,{c.KEY:c.UTC_NAME}):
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

class UTCDeadlineCacheTests(unittest.TestCase):
    """Generated SQLite only; neither a qualification receipt nor execution grant."""
    def setUp(self):
        a._DEADLINE_WITNESSES.clear();self.addCleanup(a._DEADLINE_WITNESSES.clear)
        self.env=patch.dict(os.environ,{c.KEY:c.UTC_NAME});self.env.start();self.addCleanup(self.env.stop)

    def fixture(self,*,new_hold=True,include_utc=True):
        db=UTCAuthorityTests.fixture(self,new=new_hold)
        calendar=a.parent.parent.parent.parent
        single=a.parent.parent.parent
        binding=a.parent.parent
        def record(module,**fields):
            body=dict(module.expected(),source_commit='b'*40,source_sha256='c'*64,
                retained_sha256='d'*64,**fields)
            return immutable_record(db,module.TABLE,body)
        base=record(calendar,parent_sha256='a'*64)
        correction=immutable_record(db,calendar.CORRECTION_TABLE,
            dict(parent_sha256=base,provider_requests=0,market_started=False))
        base=record(single,parent_sha256=base,corrective_sha256=correction)
        correction=immutable_record(db,single.CORRECTION_TABLE,
            dict(parent_sha256=base,provider_requests=0,market_started=False))
        base=record(binding,parent_sha256=base,corrective_sha256=correction)
        for module,key,value in ((calendar,'predecessor',None),(a.parent,'OLD_AUTHORITY',base)):
            mock=patch.object(module,key,return_value='a'*64) if value is None else patch.object(module,key,value)
            result=mock.start();self.addCleanup(mock.stop)
            if key=='predecessor':self.deep=result
        base=record(a.parent,parent_sha256=base,metadata_sha256='e'*64)
        mock=patch.object(a,'OLD_AUTHORITY',base);mock.start();self.addCleanup(mock.stop)
        if include_utc:record(a,parent_sha256=base)
        return db

    def mutable_record(self,db,table,*,rehash=False):
        for action in ('insert','update','delete'):db.execute('DROP TRIGGER '+table+'_'+action)
        raw,pin=db.execute('SELECT body,sha256 FROM '+table).fetchone()
        body=json.loads(raw);body['generated_tamper']='not authorized';raw=f.encoded(body).decode()
        db.execute('UPDATE '+table+' SET body=?,sha256=?',
            (raw,hashlib.sha256(raw.encode()).hexdigest() if rehash else pin))

    def test_density_reuses_deep_validation_but_checks_every_witness(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',return_value=100) as clock,\
                patch.object(a,'_deadline_records',wraps=a._deadline_records) as records:
            for _ in range(1500):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(self.deep.call_count,1)
            self.assertEqual(records.call_count,1501) # every call + post-validation fence
            clock.return_value=114.999;a.authenticated_deadline(db)
            self.assertEqual(self.deep.call_count,1)
            clock.return_value=115;a.authenticated_deadline(db)
            self.assertEqual(self.deep.call_count,2)

    def test_every_pinned_ancestor_and_successor_rejects_bad_hash_inside_ttl(self):
        for index in range(7):
            db=self.fixture();a.authenticated_deadline(db)
            table=a._deadline_records(db)[index][0]
            with self.subTest(table=table):
                self.mutable_record(db,table)
                with self.assertRaisesRegex(f.Refused,'WITNESS_HASH'):a.authenticated_deadline(db)

    def test_valid_rehashed_change_cannot_auto_repin_any_witness(self):
        for index in range(7):
            db=self.fixture();a.authenticated_deadline(db)
            table=a._deadline_records(db)[index][0]
            with self.subTest(table=table):
                self.mutable_record(db,table,rehash=True)
                with self.assertRaisesRegex(f.Refused,'NO_REPIN'):a.authenticated_deadline(db)

    def test_missing_witness_cannot_inherit_cached_pass(self):
        db=self.fixture();a.authenticated_deadline(db)
        db.execute('DROP TRIGGER '+a.TABLE+'_delete');db.execute('DELETE FROM '+a.TABLE)
        with self.assertRaisesRegex(f.Refused,'ONE_IMMUTABLE_WITNESS'):a.authenticated_deadline(db)

    def test_context_is_checked_even_with_a_warm_cache(self):
        db=self.fixture();a.authenticated_deadline(db)
        for context in (c.REPLACEMENT_NAME,c.SINGLE_NAME,'',c.NAME):
            with self.subTest(context=context),patch.dict(os.environ,{c.KEY:context}):
                with self.assertRaisesRegex(f.Refused,'EXPLICIT_CONTEXT'):a.authenticated_deadline(db)

    def test_backward_clock_uses_last_call_not_last_deep_validation(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',side_effect=[100,110,109]):
            a.authenticated_deadline(db);a.authenticated_deadline(db)
            with self.assertRaisesRegex(f.Refused,'BACKWARD_CLOCK'):a.authenticated_deadline(db)

    def test_nonfinite_or_boolean_clock_never_creates_a_pass(self):
        db=self.fixture()
        for stamp in (float('nan'),float('inf'),float('-inf'),True):
            with self.subTest(stamp=stamp),patch.object(a.time,'monotonic',return_value=stamp):
                with self.assertRaisesRegex(f.Refused,'FINITE_MONOTONIC_CLOCK'):a.authenticated_deadline(db)
                self.assertNotIn(db,a._DEADLINE_WITNESSES)

    def test_failed_deep_validation_does_not_refresh_cache(self):
        db=self.fixture()
        with patch.object(a.time,'monotonic',return_value=100) as clock:
            a.authenticated_deadline(db);before=a._DEADLINE_WITNESSES[db]
            self.deep.side_effect=f.Refused('GENERATED_DEEP_FAILURE');clock.return_value=115
            for _ in range(2):
                with self.assertRaisesRegex(f.Refused,'GENERATED_DEEP_FAILURE'):a.authenticated_deadline(db)
                self.assertEqual(a._DEADLINE_WITNESSES[db],before)
            self.assertEqual(self.deep.call_count,3)

    def test_failed_first_validation_creates_no_cache(self):
        db=self.fixture();self.deep.side_effect=f.Refused('GENERATED_COLD_FAILURE')
        with self.assertRaisesRegex(f.Refused,'GENERATED_COLD_FAILURE'):a.authenticated_deadline(db)
        self.assertNotIn(db,a._DEADLINE_WITNESSES)

    def test_witness_change_during_deep_validation_cannot_be_cached(self):
        db=self.fixture();original=a.authority
        def changed(connection):
            result=original(connection);self.mutable_record(connection,a.TABLE,rehash=True);return result
        with patch.object(a,'authority',side_effect=changed):
            with self.assertRaisesRegex(f.Refused,'CHANGED_DURING_VALIDATION'):a.authenticated_deadline(db)
        self.assertNotIn(db,a._DEADLINE_WITNESSES)

    def test_same_contents_on_new_connection_require_independent_validation_and_lru_is_four(self):
        first=self.fixture();others=[]
        for _ in range(4):
            db=sqlite3.connect(':memory:',isolation_level=None);first.backup(db)
            self.addCleanup(db.close);others.append(db)
        with patch.object(a.time,'monotonic',return_value=100):
            for db in [first,*others]:a.authenticated_deadline(db)
            self.assertEqual(len(a._DEADLINE_WITNESSES),4)
            self.assertNotIn(first,a._DEADLINE_WITNESSES)
            self.assertEqual(self.deep.call_count,5)
            a.authenticated_deadline(first)
            self.assertEqual(self.deep.call_count,6)
            self.assertNotIn(others[0],a._DEADLINE_WITNESSES)

    def test_cache_hit_updates_lru_without_deep_validation(self):
        first=self.fixture();others=[]
        for _ in range(4):
            db=sqlite3.connect(':memory:',isolation_level=None);first.backup(db)
            self.addCleanup(db.close);others.append(db)
        with patch.object(a.time,'monotonic',return_value=100):
            for db in [first,*others[:3]]:a.authenticated_deadline(db)
            a.authenticated_deadline(first);a.authenticated_deadline(others[3])
            self.assertIn(first,a._DEADLINE_WITNESSES)
            self.assertNotIn(others[0],a._DEADLINE_WITNESSES)
            self.assertEqual(self.deep.call_count,5)

    def test_meta_stop_binding_policy_and_clock_are_live_with_warm_cache(self):
        db=self.fixture();now=1795603000000;f._meta(db,a.BINDING,now)
        for sql,reason in (("UPDATE meta SET stop_reason='retained'",'STOPPED'),
                ("UPDATE meta SET binding='"+'a'*64+"'",'BINDING'),
                ("UPDATE meta SET policy='"+'b'*64+"'",'BINDING'),
                ('UPDATE meta SET last_ms='+str(now+1),'BACKDATED')):
            db.execute('SAVEPOINT live');db.execute(sql)
            with self.subTest(sql=sql),self.assertRaisesRegex(f.Refused,reason):f._meta(db,a.BINDING,now)
            db.execute('ROLLBACK TO live');db.execute('RELEASE live')
        with self.assertRaisesRegex(f.Refused,'FIXED_DEADLINE'):f._meta(db,a.BINDING,a.DEADLINE*1000)
        self.assertEqual(self.deep.call_count,1)

    def test_pending_and_network_counters_are_not_cached(self):
        db=self.fixture();a.authenticated_deadline(db);a.hold_rows(db)
        db.execute("UPDATE reservations SET gets=19 WHERE token=?",(a.parent.TOKEN,))
        with self.assertRaisesRegex(f.Refused,'RETAIN_THREE_CONSUMED_RENEWALS'):a.hold_rows(db)
        db.execute("UPDATE reservations SET gets=20 WHERE token=?",(a.parent.TOKEN,))
        db.execute("UPDATE reservations SET state='FAILED',actual=reserved WHERE token=?",(a.TOKEN,))
        with self.assertRaisesRegex(f.Refused,'HOLD_STATE'):a.pending(db,now_ms=1795603000000)

    def test_closed_connection_cannot_reuse_a_cached_deadline(self):
        db=self.fixture();a.authenticated_deadline(db);db.close()
        with self.assertRaises(sqlite3.ProgrammingError):a.authenticated_deadline(db)


if __name__=='__main__':unittest.main()
