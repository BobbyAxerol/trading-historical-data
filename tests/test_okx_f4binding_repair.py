"""Generated fixtures only; no operational ledger, provider or container."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4binding_repair as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

class BindingRepairTests(unittest.TestCase):
    def body(self):
        return dict(a.expected(),parent_sha256='a'*64,corrective_sha256='b'*64,
            source_commit='c'*40,source_sha256='d'*64,retained_sha256='e'*64)
    def fixture(self):
        db=sqlite3.connect(':memory:');self.addCleanup(db.close)
        body=self.body();pin=immutable_record(db,a.TABLE,body)
        return db,dict(authority=body,sha256=pin)
    def test_same_financial_caps_and_token(self):
        for k in ('PREP','PRICING_PREP','INCLUSIVE','FINITE_CAPS','WHOLE_CAPS','STAGE_CAP','TOKEN','NEW'):
            self.assertEqual(getattr(a,k),getattr(a.parent,k))
    def test_full_posted_plus_remaining_fits_without_refund(self):
        p=a.plan()
        self.assertEqual(p['full_upper_total']['cpu_millis'],5220000)
        self.assertEqual(p['full_upper_total']['read_bytes'],72142028800)
        self.assertEqual(p['full_upper_total']['output_bytes'],1908408320)
        self.assertEqual(p['full_wall_upper_seconds'],9360)
        self.assertEqual(p['retained_posted']['stopped_memory_wait']['cpu_millis'],30000)
        self.assertTrue(all(v<=a.PREP[k] for k,v in p['full_upper_total'].items()))
    def test_one_envelope_and_no_new_hold(self):
        p=a.plan();self.assertEqual(p['new_holds'],0)
        self.assertEqual(len([k for k in p['actions'] if k.startswith('binding_')]),7)
        self.assertFalse(a.permits_extra_hold())
    def test_old_first_and_fixed_ends(self):
        self.assertEqual(a.FIRST,1795331851);self.assertEqual(a.PREPARATION_FIRST,1795527315)
        self.assertEqual((a.PREP_END,a.DEADLINE),(1795546800,1795665600))
        self.assertEqual((a.parent.PREP_END,a.parent.DEADLINE),(1795541400,1795579200))
        self.assertEqual(a.REPAIR_FIRST,1795530988)
    def test_clock_amendment_has_fixed_source_window_and_owner(self):
        self.assertEqual(a.SOURCE_PREP_END,1795536641)
        self.assertEqual(a.SOURCE_PREP_END-a.CLOCK_WORK_FIRST,1800)
        self.assertEqual(a.expected()['clock_owner'],'Làm luôn di')
        self.assertEqual(a.expected()['clock_amendment_sha256'],a.CLOCK_SHA256)
        a.clock(a.parent.PREP_END+1)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END)
    def test_old_binding_planning_and_slot_wait_are_not_refunded(self):
        retained=a.plan()['retained_posted']
        self.assertEqual(retained['binding_planning']['cpu_millis'],600000)
        self.assertEqual(retained['binding_slot_wait']['cpu_millis'],30000)
        self.assertEqual(a.PREP['cpu_millis']-a.plan()['full_upper_total']['cpu_millis'],780000)
    def test_remaining_includes_full_pair_and_controls(self):
        self.assertEqual(a.remaining(0),7560)
        self.assertEqual(a.remaining(0,native=1),6900)
    def test_no_second_correction_or_number_grant(self):
        b=a.expected();self.assertEqual(b['max_corrections'],0)
        self.assertEqual(b['native_numbers'],[116,117])
        self.assertEqual(b['forfeited_native_numbers'],[114,115])
        self.assertEqual([b[k] for k in ('max_native','max_matching','max_create','max_containers')],[27,22,10,62])
    def test_changed_caps_or_clock_fail_closed(self):
        for key in ('prep_end_epoch','deadline_epoch','repair_first_epoch','max_corrections'):
            b=self.body();b[key]+=1
            with self.assertRaises(f.Refused):a.validate(b)
    def test_new_context_routes_to_own_policy_not_old_receipt(self):
        with patch.dict(os.environ,{c.KEY:c.BINDING_NAME}):
            self.assertIs(c.authority_module(c.BINDING_NAME),a)
            self.assertTrue(a.selected());self.assertFalse(a.parent.selected())
            self.assertEqual(c.context()['native_pair'],('native-116-2g','native-117-1g'))
    def test_real_immutable_authority_joins_exact_ancestry(self):
        db,r=self.fixture()
        with patch.dict(os.environ,{c.KEY:c.BINDING_NAME}),patch.object(a,'predecessor',return_value=({},'a'*64,'b'*64)):
            self.assertEqual(a.authority(db),(r['authority'],r['sha256']))
            self.assertEqual(a.runtime_binding(db,r),a.BINDING)
    def test_projected_or_wrong_witness_rejected(self):
        db,r=self.fixture()
        for key in ('sha256','extra'):
            bad=copy.deepcopy(r);bad[key]='f'*64
            with patch.dict(os.environ,{c.KEY:c.BINDING_NAME}),patch.object(a,'predecessor',return_value=({},'a'*64,'b'*64)):
                with self.assertRaises(f.Refused):a.runtime_binding(db,bad)
    def test_wrong_ancestry_rejected(self):
        db,_=self.fixture()
        with patch.dict(os.environ,{c.KEY:c.BINDING_NAME}),patch.object(a,'predecessor',return_value=({},'f'*64,'b'*64)):
            with self.assertRaises(f.Refused):a.authority(db)
    def test_actual_runtime_uses_new_immutable_receipt(self):
        from tools.okx_overnight import f4_production18_runtime as r
        db,receipt=self.fixture()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);stage=root/'stage';stage.mkdir();source=b'fixture only'
            (stage/'source.zip').write_bytes(source)
            cfg=dict(schema='HMD_F4_PRODUCTION_CONFIG_20261118_V1',deadline_epoch=r.DEADLINE,
                first_preparation_epoch=r.FIRST,finite_token=r.WORKER_TOKEN,activation_binding=a.BINDING,
                source_path=str(stage/'source.zip'),source_zip_sha256=hashlib.sha256(source).hexdigest())
            (root/'production-config.json').write_text(json.dumps(cfg));(root/'authority.json').write_text(json.dumps(receipt))
            with patch.dict(os.environ,{c.KEY:c.BINDING_NAME}),patch.object(r,'CONTEXT',{'name':c.BINDING_NAME}),\
                    patch.object(r,'ROOT',root),patch.object(r,'STAGE',stage),patch.object(r,'original_db',return_value=db),\
                    patch.object(a,'predecessor',return_value=({},'a'*64,'b'*64)):
                self.assertEqual(r.approved_config(),cfg)
    def test_exact_old_daily_caps(self):
        self.assertEqual(a.DAY_CAPS,a.parent.DAY_CAPS);self.assertEqual(a.DATED_CAPS,a.parent.DATED_CAPS)
    def test_full_matching_limits_unchanged(self):
        from tools.okx_overnight.f4full_measure import measurement_limits
        for profile,wall in (('finite',870),('ongoing',1170)):
            self.assertEqual(measurement_limits(profile,context_name=c.BINDING_NAME)['wall'],wall)
    def test_no_import_action(self):
        raw=(Path(__file__).resolve().parents[1]/'tools/okx_overnight/f4binding_repair.py').read_text()
        self.assertNotIn('reserve(db,',raw)

if __name__=='__main__':unittest.main()
