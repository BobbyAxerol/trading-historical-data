"""Generated fixtures only; no network, Docker or market qualification."""
import ast
from contextlib import ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4calendar_window as a,f4r_context as c,f_finish_budget as f
from tests.test_okx_f4bootstrap_night import BootstrapNightTests

class CalendarWindowTests(unittest.TestCase):
    def fixture(self):
        old=BootstrapNightTests();self.addCleanup(old.doCleanups)
        db=old.fixture();old.install(db)
        db.execute('UPDATE reservations SET gets=20,response=99325 WHERE token=?',(a.parent.TOKEN,))
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.WINDOW_NAME}))
        a._WITNESSES.clear();self.addCleanup(a._WITNESSES.clear)
        return db

    def install(self,db):return a.install(db,source_commit='b'*40,source_sha256='c'*64,
        retained_sha256='d'*64,now_ms=a.PREPARATION_FIRST*1000+1)

    def test_same_first_and_prep_exact_new_deadline_and_caps(self):
        self.assertEqual((a.FIRST,a.PREP_END,a.DEADLINE),(1795331851,1795518000,1795579200))
        self.assertEqual(a.PRICING_PREP,f.costs(cpu_millis=22000000,read_bytes=416*f.GIB,
            output_bytes=12*f.GIB,requests=40,response_bytes=32*1024**2))
        self.assertEqual(a.NEW['cpu_millis'],33500000)
        self.assertEqual((a.FINITE_CAPS['cpu_millis'],a.STAGE_CAP[0],a.WHOLE_CAPS['cpu_millis']),
            (244000000,170000000,402000000))
        for name in ('INCLUSIVE','NEW','CAPS','FINITE_CAPS','WHOLE_CAPS'):
            self.assertEqual(getattr(a,name)['requests'],getattr(a.parent,name)['requests'])
            self.assertEqual(getattr(a,name)['response_bytes'],getattr(a.parent,name)['response_bytes'])
        self.assertEqual(a.DATED_CAPS,a.parent.DATED_CAPS)

    def test_four_hour_minimum_is_not_old_eight_hour_or_reset(self):
        a.clock(a.PREP_END-14401,initial=True)
        for value in (a.PREP_END-14400,a.PREP_END,a.FIRST-1):
            with self.assertRaises(Exception):a.clock(value,initial=True)

    def test_full_two_envelopes_fit_new_hold_and_create_absolute_budget(self):
        plan=a.plan();self.assertEqual(plan['full_upper_total']['cpu_millis'],5970000)
        for key,value in plan['full_upper_total'].items():self.assertLessEqual(value,a.PREP[key])
        for number in (1,2):
            self.assertEqual(plan['actions'][f'window{number}_create']['read_bytes'],128*1024**2)
            self.assertEqual(plan['actions'][f'window{number}_create']['cpu_millis'],20000)

    def test_immutable_authority_keeps_original_three_rows(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        receipt=self.install(db)
        self.assertEqual(a.authority(db)[1],receipt['sha256'])
        self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
        self.assertEqual(before,db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())
        with self.assertRaises(Exception):self.install(db)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET body='{}'"):
            with self.assertRaises(Exception):db.execute(sql)

    def test_original_reserve_api_exact_fourth_hold_no_other_token(self):
        db=self.fixture();self.install(db)
        args=dict(binding=a.BINDING,stage='F4',kind='PREP',source_sha='c'*64,
            now_ms=a.PREPARATION_FIRST*1000+2)
        with patch.object(f,'effective_caps',return_value=a.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)):
            for token,budget in (('f'*64,a.PREP),(a.TOKEN,dict(a.PREP,requests=21))):
                with self.assertRaises(Exception):f.reserve(db,token=token,budget=budget,**args)
            f.reserve(db,token=a.TOKEN,budget=a.PREP,**args)
            self.assertEqual(len(a.hold_rows(db)),4)
            a.pending(db,now_ms=args['now_ms']+1)
            with self.assertRaises(Exception):a.prep_holds(db)
            db.execute('UPDATE reservations SET gets=20,response=100000 WHERE token=?',(a.TOKEN,))
            holds=a.prep_holds(db)
            self.assertEqual(sum(v['requests'] for _,v in holds),40)
            self.assertEqual(sum(v['response_bytes'] for _,v in holds),199325)

    def test_live_stop_not_hidden_by_deadline_cache(self):
        db=self.fixture();self.install(db);a.authenticated_deadline(db)
        db.execute("UPDATE meta SET stop_reason='STOP'")
        with self.assertRaises(Exception):a.pending(db,now_ms=a.PREPARATION_FIRST*1000+2)

    def test_tampered_clock_counts_ancestry_or_caps_rejected(self):
        body=dict(a.expected(),parent_sha256='a'*64,source_commit='b'*40,
            source_sha256='c'*64,retained_sha256='d'*64)
        a.validate(body)
        for key,value in (('deadline_epoch',a.DEADLINE+1),('max_native',24),
                ('first_epoch',a.FIRST+1),('old_costs_reset',True)):
            bad=deepcopy(body);bad[key]=value
            with self.assertRaises(Exception):a.validate(bad)

    def test_fresh_process_all_actual_dispatchers_and_candidate_numbers(self):
        script='''from tools.okx_overnight import f4r_context as c,f4calendar_window as a
from tools.okx_overnight import f4rewindow_control as ctl,f4_production18_native as n
from tools.okx_overnight import f4fit_renewal as r,f4_m5_precreate as create,f4now_waiter as w
assert ctl.a is a and w.a is a
first=108 if c.context()['name']==c.WINDOW_NAME else110
assert n.folder_for(first,2).name=='native-%d-2g'%first
assert n.folder_for(first+1,1).name=='native-%d-1g'%(first+1)
assert ctl.command('native_a')==('f4_production18_native','run',str(first),'2')
assert n.DOC==a.EXECUTION_DOC and 'calendar_window_renewal' in r.CONFIG
assert create.available_name(create.candidate_name(),[])
assert ctl.ORDER.index('calendar')<ctl.ORDER.index('renewal')
assert ctl.command('whole_fit_prepare')==('f4window_prepare',)
'''
        # Space after else is intentional: this is actual parser/import coverage.
        script=script.replace('else110','else 110')
        for context in c.WINDOW_CONTEXTS:
            result=subprocess.run([sys.executable,'-B','-c',script],timeout=15,
                env=dict(os.environ,**{c.KEY:context,'PYTHONDONTWRITEBYTECODE':'1'}),
                stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            self.assertEqual(result.returncode,0,result.stderr.decode())

    def test_window_prepare_diff_is_exactly_composite_counter(self):
        from tools.okx_overnight import f4_production18_control as original,f4window_prepare as adapter
        import inspect
        first=ast.parse(inspect.getsource(original.prepare));second=ast.parse(inspect.getsource(adapter.prepare))
        nodes=[n for n in ast.walk(second) if isinstance(n,ast.Compare)
            and isinstance(n.left,ast.Subscript) and ast.unparse(n.left)=="prep_budget['requests']"]
        self.assertEqual(len(nodes),1);self.assertEqual(nodes[0].comparators[0].value,40)
        nodes[0].comparators[0].value=20
        # Only the comparison ending in response_bytes gains the composite cap.
        for n in ast.walk(second):
            if isinstance(n,ast.Compare) and any(isinstance(child,ast.Subscript)
                    and ast.unparse(child)=="prep_budget['response_bytes']" for child in ast.walk(n)):
                for child in ast.walk(n):
                    if isinstance(child,ast.Attribute) and child.attr=='PRICING_PREP':child.attr='PREP'
        self.assertEqual(ast.dump(first,include_attributes=False),ast.dump(second,include_attributes=False))

    def test_adapter_does_not_break_real_static_oracle_with_wildcard(self):
        from tools.okx_overnight import f4window_prepare as adapter
        tree=ast.parse(Path(adapter.__file__).read_text())
        self.assertFalse(any(isinstance(n,ast.ImportFrom) and any(a.name=='*' for a in n.names)
            for n in ast.walk(tree)))

    def test_rolling_page_gate_before_spending_new_get(self):
        from tools.okx_overnight.f4window_control import lifetime
        from tools.okx_overnight import n04_budget as d
        report=lifetime(dict(finite_price=d.costs(wall_millis=15048036)))
        self.assertLess(report['prepare_and_canary_bound_millis'],8400000)
        with self.assertRaisesRegex(Exception,'SOURCE_PAGE_LIFETIME'):
            lifetime(dict(finite_price=d.costs(wall_millis=17000000)))

    def test_real_fixed_order_calendar_includes_four_hour_allowance(self):
        from tests.test_okx_f4night_calendar_closeout import NightCalendarCloseoutTests
        from tools.okx_overnight import f4_calendar_forecast as calendar
        args=NightCalendarCloseoutTests().args()
        args.update(now_ms=a.PREPARATION_FIRST*1000,prep_wall_millis=14400000)
        value=calendar.pack(**args,deadline_ms=a.DEADLINE*1000)
        self.assertEqual(value['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        self.assertEqual(value['plan']['finish_ms'],1795577520000)
        self.assertFalse(value['may_start_work'])

    def test_source_audit_uses_private_runtime_path_not_payload_sibling(self):
        from tools.okx_overnight import f4window_control as ctl,f4_daily_audit as audit
        tree=ast.parse(Path(ctl.__file__).read_text())
        function=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='metadata_handoff')
        reads=[ast.unparse(n.args[0]) for n in ast.walk(function) if isinstance(n,ast.Call)
            and isinstance(n.func,ast.Attribute) and ast.unparse(n.func)=='common.read']
        self.assertIn('audit.AUDIT_PATH',reads)
        self.assertFalse(any('storage.parent' in value for value in reads))

if __name__=='__main__':unittest.main()
