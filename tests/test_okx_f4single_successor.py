"""Bounded stdlib fixtures: no operational DB, network, containers or publication."""
import ast
import copy
import json
import os
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4single_successor as a,f4single_chain as chain
from tools.okx_overnight import f4r_context as c,f_finish_budget as f,n04_budget as daily

class SingleSuccessorTests(unittest.TestCase):
    def raw(self,name):return (Path(__file__).resolve().parents[1]/'tools/okx_overnight'/name).read_bytes()
    def tree(self,name):return ast.parse(self.raw(name))
    def body(self):
        return dict(a.expected(),parent_sha256='a'*64,corrective_sha256='b'*64,
            source_commit='c'*40,source_sha256='d'*64,retained_sha256='e'*64)
    def holds(self):
        db=sqlite3.connect(':memory:')
        db.execute('CREATE TABLE reservations(token,stage,kind,reserved,actual,gets,response,state)')
        for token,cap in dict(a.old_caps(),**{a.TOKEN:a.PREP}).items():
            gets,response=((20,99425) if token==a.parent.TOKEN else
                (20,99325) if token==a.parent.parent.TOKEN else (0,0))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?)',
                (token,'F4','PREP',json.dumps(cap),None,gets,response,'PENDING'))
        self.addCleanup(db.close);return db
    def test_full_two_envelopes_fit(self):
        plan=a.plan();self.assertEqual(plan['full_wall_upper_seconds'],13200)
        self.assertEqual(plan['full_upper_total']['cpu_millis'],5970000)
        self.assertTrue(all(v<=a.PREP[k] for k,v in plan['full_upper_total'].items()))
    def test_native_numbers_and_starts(self):
        b=a.expected();self.assertEqual(b['native_numbers'],[112,113,114,115])
        self.assertEqual((b['max_native'],b['max_matching'],b['max_create'],b['max_containers']),(27,22,10,62))
    def test_actual_selector_keeps_bootstrap_and_three_window_suites(self):
        from tools.okx_overnight import f4_production18_native as native
        # Native fixtures are run with this explicit context; retain every
        # historical module, not merely tests imported by another test file.
        if os.environ.get(c.KEY) in c.SINGLE_CONTEXTS:
            for name in ('bootstrap_night','calendar_window','night_calendar_closeout','night_window_lifetime'):
                self.assertIn('tests.test_okx_f4'+name,native.NEW)
    def test_fixed_owner_clock_amendment(self):
        a.clock(1795527315);a.clock(a.PREP_END-.1)
        for stamp in (a.PREPARATION_FIRST-1,a.PREP_END,a.DEADLINE):
            with self.assertRaises(f.Refused):a.clock(stamp)
    def test_clock_not_reset_by_activation(self):
        self.assertEqual((a.PREP_END,a.DEADLINE),(1795541400,1795579200))
        self.assertEqual(a.FIRST,a.parent.FIRST)
    def test_ordinary_next_day_caps_not_dated_grant(self):
        self.assertEqual(a.DAY_CAPS,daily.CAPS)
        self.assertNotIn(20782,a.DATED_CAPS)
    def test_exact_old_dated_grant_with_smaller_ordinary_default(self):
        from tools.okx_overnight import f4reschedule_authority as historical
        a.shared_day_policy(historical)
        changed=copy.deepcopy(a.DATED_CAPS);changed[20782]=dict(a.DAY_CAPS)
        with patch.object(a,'DATED_CAPS',changed):
            with self.assertRaises(f.Refused):a.shared_day_policy(historical)
    def test_ordinary_cap_cannot_be_raised(self):
        from tools.okx_overnight import f4reschedule_authority as historical
        changed=dict(a.DAY_CAPS,cpu_millis=a.DAY_CAPS['cpu_millis']+1)
        with patch.object(a,'DAY_CAPS',changed):
            with self.assertRaises(f.Refused):a.shared_day_policy(historical)
    def test_network_total_not_increased(self):
        self.assertEqual(a.NEW['requests'],a.parent.NEW['requests'])
        self.assertEqual(a.NEW['response_bytes'],a.parent.NEW['response_bytes'])
    def test_composite_prep_and_inclusive_are_distinct(self):
        self.assertEqual(a.PRICING_PREP['cpu_millis'],28000000)
        self.assertEqual(a.NEW['cpu_millis'],39500000)
        self.assertEqual(a.expected()['inclusive_caps'],a.INCLUSIVE)
        self.assertNotEqual(a.INCLUSIVE,a.NEW)
    def test_exact_body(self):self.assertEqual(a.validate(self.body()),self.body())
    def test_changed_body_rejected(self):
        for key in ('prep_end_epoch','deadline_epoch','first_preparation_epoch'):
            b=self.body();b[key]+=1
            with self.assertRaises(f.Refused):a.validate(b)
    def test_five_holds_readonly(self):
        db=self.holds();before=db.execute('SELECT * FROM reservations').fetchall()
        self.assertEqual(len(a.hold_rows(db)),5)
        self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
    def test_missing_old_hold_rejected(self):
        db=self.holds();db.execute('DELETE FROM reservations WHERE token=?',(a.parent.TOKEN,))
        with self.assertRaises(f.Refused):a.hold_rows(db)
    def test_old_get_count_never_refunded(self):
        db=self.holds();db.execute('UPDATE reservations SET gets=0 WHERE token=?',(a.parent.TOKEN,))
        with self.assertRaises(f.Refused):a.hold_rows(db)
    def test_unknown_pending_rejected(self):
        db=self.holds();db.execute('INSERT INTO reservations SELECT ?,stage,kind,reserved,actual,gets,response,state FROM reservations LIMIT 1',('unknown',))
        with self.assertRaises(f.Refused):a.hold_rows(db)
    def test_new_counter_required_before_settlement(self):
        db=self.holds()
        with patch.object(a,'authority',return_value=({},'a'*64)):
            with self.assertRaises(f.Refused):a.prep_holds(db)
            db.execute('UPDATE reservations SET gets=20,response=100000 WHERE token=?',(a.TOKEN,))
            holds=a.prep_holds(db)
        self.assertEqual(sum(b['requests'] for _,b in holds),60)
        self.assertEqual(sum(b['cpu_millis'] for _,b in holds),28000000)
    def test_prepare_all_global_bindings_resolved(self):
        from tools.okx_overnight.f4window_admission_successor import unresolved
        self.assertEqual(unresolved(self.raw('f4single_prepare.py')),{'prepare':[]})
    def test_prepare_counter_sixty_not_forty(self):
        self.assertIn(b"prep_budget['requests']==60",self.raw('f4single_prepare.py'))
    def test_real_calendar_uses_actual_api(self):
        tree=self.tree('f4single_control.py')
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='calendar')
        attrs=[n.attr for n in ast.walk(fn) if isinstance(n,ast.Attribute)]
        self.assertIn('now_ms',attrs);self.assertNotIn('now',attrs)
    def test_names_written_before_bootstrap_reader(self):
        raw=self.raw('f4single_control.py')
        self.assertLess(raw.index(b"exclusive_json(root/'host-names-preflight.json',names)"),raw.index(b'common.bootstrap_contract(root)'))
    def test_no_child_launcher_in_same_slot_chain(self):
        fn=next(n for n in self.tree('f4single_control.py').body if isinstance(n,ast.FunctionDef) and n.name=='renew_admit_canary')
        self.assertFalse(any(isinstance(n,ast.Attribute) and n.attr in ('Popen','execv','run_module') for n in ast.walk(fn)))
        names=[n.attr for n in ast.walk(fn) if isinstance(n,ast.Attribute)]
        self.assertEqual(names.count('action'),2);self.assertEqual(names.count('run_cycle'),1)
    def test_relative_limit_preserves_initial_hard_ceiling(self):
        with patch.dict(os.environ,{c.KEY:c.SINGLE_NAME}),patch.object(chain,'_PID',os.getpid()),\
                patch.object(chain,'cpu',return_value=12.9),\
                patch.object(chain.resource,'getrlimit',return_value=(6000,6000)),\
                patch.object(chain.resource,'setrlimit') as setter:
            chain.limit(60);setter.assert_called_once_with(chain.resource.RLIMIT_CPU,(72,6000))
    def test_legacy_standalone_hard_limit_unchanged(self):
        with patch.dict(os.environ,{c.KEY:c.SINGLE_NAME}),patch.object(chain,'_PID',None),\
                patch.object(chain.resource,'setrlimit') as setter:
            chain.limit(100);setter.assert_called_once_with(chain.resource.RLIMIT_CPU,(95,100))
    def test_child_pid_cannot_claim_sequence(self):
        with patch.dict(os.environ,{c.KEY:c.SINGLE_NAME}),patch.object(chain,'_PID',os.getpid()+1):
            with self.assertRaises(f.Refused):chain.limit(60)
    def test_non_successor_cannot_use_relative_limits(self):
        with patch.dict(os.environ,{c.KEY:c.WINDOW_NAME}):
            with self.assertRaises(f.Refused):chain.limit(60)
    def test_arbitrary_cpu_cap_rejected(self):
        with patch.dict(os.environ,{c.KEY:c.SINGLE_NAME}):
            with self.assertRaises(f.Refused):chain.limit(200)
    def test_chain_does_not_extend_card_wall_bounds(self):
        raw=self.raw('f4single_control.py')
        self.assertIn(b"chain.action('renewal',100,300,common.run)",raw)
        self.assertIn(b"chain.action('whole_fit_prepare',60,180,common.run)",raw)

if __name__=='__main__':unittest.main()
