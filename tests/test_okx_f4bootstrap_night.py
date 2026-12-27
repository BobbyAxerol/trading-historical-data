"""Generated bootstrap/authority fixtures, not actual native/data commissioning."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4bootstrap_night as a,f4rewindow as old,f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tests import test_okx_f4rewindow as predecessor_tests


class BootstrapNightTests(unittest.TestCase):
    def fixture(self):
        previous=predecessor_tests.RewindowTests();self.addCleanup(previous.doCleanups)
        db=previous.fixture();initial=previous.install(db)
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.object(old,'PROPOSAL',initial['authority']['proposal_sha256']))
        with patch.object(f,'effective_caps',return_value=old.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=old.STAGE_CAP)):
            f.reserve(db,binding=old.BINDING,token=old.EXTRA_TOKEN,stage='F4',kind='PREP',source_sha='b'*64,
                budget=old.EXTRA,now_ms=old.PREPARATION_FIRST*1000+2)
        old._DEADLINE_WITNESSES.clear()
        with patch.dict(os.environ,{c.KEY:c.REWINDOW_CORRECTED_NAME}):
            old.install_correction(db,source_commit='a'*40,source_sha256='b'*64,failed_sha256='c'*64,
                now_ms=old.PREPARATION_FIRST*1000+3)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.BOOTSTRAP_NIGHT_NAME}))
        a._WITNESSES.clear();self.addCleanup(a._WITNESSES.clear)
        return db

    def install(self,db):return a.install(db,card_sha256='a'*64,source_commit='b'*40,
        source_sha256='c'*64,retained_sha256='d'*64,now_ms=a.PREPARATION_FIRST*1000+1)

    def test_full_old_posted_plan_retained_and_new_overhead_within_same_caps(self):
        value=a.plan();before=old.plan()
        self.assertEqual({k:value['actions'][k] for k in before['actions']},before['actions'])
        self.assertEqual(value['full_upper_total']['cpu_millis'],15640000)
        for k,v in value['full_upper_total'].items():self.assertLessEqual(v,a.PRICING_PREP[k])
        self.assertEqual(a.action_key('freeze_a'),'night_freeze_a')
        self.assertEqual(a.action_key('native_a'),'rewindow2_native_a')
        self.assertEqual(a.FINITE_CAPS,old.FINITE_CAPS)
        self.assertEqual(a.WHOLE_CAPS,old.WHOLE_CAPS)
        self.assertEqual((a.FIRST,a.PREP_END,a.DEADLINE),(old.FIRST,old.PREP_END,old.DEADLINE))
        self.assertLess(a.DEADLINE,a.AUTO_END)

    def test_authority_install_changes_no_financial_row_and_cannot_repeat(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        result=self.install(db)
        self.assertEqual(result['authority']['binding'],a.BINDING)
        self.assertEqual(a.authority(db)[1],result['sha256'])
        self.assertEqual(a.authenticated_deadline(db),old.DEADLINE)
        self.assertEqual(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),before)
        a.pending(db,now_ms=a.PREPARATION_FIRST*1000+2)
        with self.assertRaisesRegex(Exception,'NO_SECOND_ACTIVATION'):self.install(db)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET body='{}'"):
            with self.assertRaises(Exception):db.execute(sql)

    def test_before_network_exact_three_holds_and_live_stop_not_cached(self):
        db=self.fixture();self.install(db);a.authenticated_deadline(db)
        db.execute("UPDATE meta SET stop_reason='STOP'")
        with self.assertRaises(Exception):a.pending(db,now_ms=a.PREPARATION_FIRST*1000+2)

    def test_bootstrap_consumer_omitted_file_is_rejected(self):
        from tools.okx_overnight import f4rewindow_control as control
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve()
            with self.assertRaises(AssertionError):control.bootstrap_contract(root)

    def test_real_freezer_file_contract_and_collision_negative(self):
        from tools.okx_overnight import f4rewindow_control as control,f4full_measure as measure
        with patch.dict(os.environ,{c.KEY:c.BOOTSTRAP_NIGHT_NAME}),\
                patch.object(control,'a',a),tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve()
            # Only generated test files. The production bootstrap uses Docker
            # preflight and exclusive_json, never these synthetic witnesses.
            names=measure.available_names([measure.container_name(v,packet_root=root)
                for v in ('finite','ongoing')],[])
            (root/'host-names-preflight.json').write_text(json.dumps(names))
            (root/'action-plan.json').write_text(json.dumps(a.plan()))
            self.assertEqual(control.bootstrap_contract(root),names)
            for bad in (dict(names,absent=False),dict(names,names=['wrong'])):
                (root/'host-names-preflight.json').write_text(json.dumps(bad))
                with self.assertRaisesRegex(Exception,'FREEZER_BOOTSTRAP'):control.bootstrap_contract(root)

    def test_fresh_process_parser_root_pair_and_all_remaining_modules(self):
        script='''from tools.okx_overnight import f4r_context as c,f4rewindow_control as ctl
from tools.okx_overnight import f4_production18_native as native,f4fit_renewal as renewal
from tools.okx_overnight import f4_m5_precreate as create,f4now_waiter as waiter,f4full_pricing as price
a=c.authority_module(c.context()['name'])
assert ctl.a is a
assert c.context()['root'].name=='f4-bootstrap-night-20261124-v1'
assert native.folder_for(106,2).name=='native-106-2g'
assert native.folder_for(107,1).name=='native-107-1g'
assert ctl.command('native_a')==('f4_production18_native','run','106','2')
assert native.DOC==a.DOC
assert 'bootstrap_night_renewal' in renewal.CONFIG
assert create.available_name(create.candidate_name(),[])
assert waiter.a is a
assert a in price.recovery_policies()
assert a.memory_first(c.context()['root']).parent==c.context()['root']
'''
        subprocess.run([sys.executable,'-B','-c',script],check=True,timeout=10,
            env=dict(os.environ,**{c.KEY:c.BOOTSTRAP_NIGHT_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)

    def test_whole_price_accepts_only_exact_selected_successor(self):
        from tools.okx_overnight import f4full_pricing as price
        class PassedExactPolicyGate(Exception):pass
        with patch.dict(os.environ,{c.KEY:c.BOOTSTRAP_NIGHT_NAME}),\
                patch.object(price.old,'_native',side_effect=PassedExactPolicyGate):
            with self.assertRaises(PassedExactPolicyGate):price.build({},policy=a)
            with self.assertRaisesRegex(Exception,'EXACT_EXPLICIT_RECOVERY'):price.build({},policy=old)

    def test_calendar_uses_split_finite_and_original_mode_order(self):
        from tools.okx_overnight import f4complete_preflight as preflight
        value=dict(finite_price={k:0 for k in preflight.daily.CAPS},
            modes={mode:dict(transaction={k:0 for k in preflight.daily.CAPS}) for mode in preflight.calendar.MODES},
            finalization={k:0 for k in preflight.daily.CAPS},prep_debit=a.PRICING_PREP)
        with patch.object(preflight.fit,'screen',return_value={}),patch.object(preflight.fit,'require_fit'),\
                patch.object(preflight.calendar,'pack',return_value=dict(status='FORECAST_PACKABLE_NOT_ADMISSION')) as pack:
            preflight.calendar_fit(value,now_ms=a.PREPARATION_FIRST*1000,charged={},prep_wall_millis=1,policy=a)
            self.assertTrue(pack.call_args.kwargs['split_finite'])
            self.assertEqual(pack.call_args.kwargs['mode_order'],preflight.calendar.MODES)
            self.assertEqual(pack.call_args.kwargs['dated_caps'],old.DATED_CAPS)


if __name__=='__main__':unittest.main()
