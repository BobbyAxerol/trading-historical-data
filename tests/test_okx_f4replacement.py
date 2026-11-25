"""Generated stdlib fixtures; never a provider/operational authority."""
import copy
import hashlib
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4replacement as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

class ReplacementTests(unittest.TestCase):
    def body(self):return dict(a.expected(),parent_sha256='a'*64,source_commit='b'*40,
        source_sha256='c'*64,retained_sha256='d'*64,metadata_sha256='e'*64)
    def test_fixed_t0_and_old_first_not_reset(self):
        self.assertEqual(a.ACTIVATION_FIRST,1795590308)
        self.assertEqual(a.PREP_END-a.ACTIVATION_FIRST,14400)
        self.assertEqual(a.DEADLINE-a.ACTIVATION_FIRST,345600)
        self.assertEqual(a.SOURCE_PREP_END-a.ACTIVATION_FIRST,3600)
        self.assertEqual((a.FIRST,a.PREPARATION_FIRST),(a.parent.FIRST,a.parent.PREPARATION_FIRST))
    def test_clock_boundaries(self):
        a.clock(a.ACTIVATION_FIRST);a.clock(a.PREP_END-.01)
        for stamp in (a.ACTIVATION_FIRST-1,a.PREP_END,a.DEADLINE,True):
            with self.assertRaises(f.Refused):a.clock(stamp)
    def test_all_old_financial_caps_identical(self):
        for name in ('PREP','PRICING_PREP','INCLUSIVE','FINITE_CAPS','WHOLE_CAPS','STAGE_CAP','TOKEN','NEW',
                     'DAY_CAPS','DATED_CAPS','WORKER_TOKEN'):
            self.assertEqual(getattr(a,name),getattr(a.parent,name))
    def test_full_retained_plan_exact_and_no_refund(self):
        plan=a.plan()
        self.assertEqual(plan['full_upper_total'],dict(cpu_millis=5935000,
            read_bytes=78534148096,output_bytes=2252341248))
        self.assertEqual(plan['remaining_wall_upper_seconds'],11210)
        self.assertEqual(plan['retained_posted']['failed_native116']['cpu_millis'],315000)
        self.assertEqual(plan['actions']['metadata_handoffs']['cpu_millis'],10000)
        self.assertEqual(plan['actions']['replacement_source']['wall_seconds'],3600)
        self.assertFalse(a.permits_extra_hold())
    def test_new_context_routes_explicitly(self):
        with patch.dict(os.environ,{c.KEY:c.REPLACEMENT_NAME}):
            self.assertIs(c.authority_module(c.REPLACEMENT_NAME),a)
            self.assertTrue(a.selected());self.assertFalse(a.parent.selected())
            self.assertEqual(c.context()['native_pair'],('native-118-2g','native-119-1g'))
            self.assertEqual(c.context()['deadline'],a.DEADLINE)
    def test_no_new_candidate_or_start_ceiling(self):
        body=a.expected();self.assertEqual(body['native_numbers'],[118,119])
        self.assertEqual(body['max_corrections'],0)
        self.assertEqual([body[k] for k in ('max_native','max_matching','max_create','max_containers')],
            [27,22,10,62])
        self.assertEqual(body['max_metadata_handoffs'],5)
    def test_exact_body_rejects_clock_budget_type_drift(self):
        a.validate(self.body())
        for key in ('deadline_epoch','prep_end_epoch','max_native','max_metadata_handoffs','activation_first_epoch'):
            body=self.body();body[key]+=1
            with self.assertRaises(f.Refused):a.validate(body)
        body=self.body();body['old_costs_reset']=0
        with self.assertRaises(f.Refused):a.validate(body)
    def test_runtime_binding_joins_exact_immutable_witness(self):
        db=sqlite3.connect(':memory:');self.addCleanup(db.close)
        body=self.body();pin=immutable_record(db,a.TABLE,body);receipt=dict(authority=body,sha256=pin)
        with patch.dict(os.environ,{c.KEY:c.REPLACEMENT_NAME}),patch.object(a,'predecessor',return_value='a'*64):
            self.assertEqual(a.authority(db),(body,pin))
            self.assertEqual(a.runtime_binding(db,receipt),a.BINDING)
            for key in ('sha256','authority'):
                bad=copy.deepcopy(receipt);bad[key]='f'*64
                with self.assertRaises(f.Refused):a.runtime_binding(db,bad)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+a.TABLE)
    def test_actual_runtime_configuration_joins_replacement_witness(self):
        from tools.okx_overnight import f4_production18_runtime as runtime
        import json
        db=sqlite3.connect(':memory:');self.addCleanup(db.close)
        body=self.body();pin=immutable_record(db,a.TABLE,body)
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);stage=root/'stage';stage.mkdir();raw=b'generated fixture, not operational'
            (stage/'source.zip').write_bytes(raw)
            receipt=dict(authority=body,sha256=pin)
            (root/'authority.json').write_text(json.dumps(receipt))
            cfg=dict(schema='HMD_F4_PRODUCTION_CONFIG_20261118_V1',deadline_epoch=runtime.DEADLINE,
                first_preparation_epoch=runtime.FIRST,finite_token=runtime.WORKER_TOKEN,
                activation_binding=a.BINDING,source_path=str(stage/'source.zip'),
                source_zip_sha256=hashlib.sha256(raw).hexdigest())
            (root/'production-config.json').write_text(json.dumps(cfg))
            with patch.dict(os.environ,{c.KEY:c.REPLACEMENT_NAME}),patch.object(a,'predecessor',return_value='a'*64),\
                    patch.object(runtime,'CONTEXT',{'name':c.REPLACEMENT_NAME}),\
                    patch.object(runtime,'ROOT',root),patch.object(runtime,'STAGE',stage),\
                    patch.object(runtime,'original_db',return_value=db):
                self.assertEqual(runtime.approved_config(),cfg)
                with patch.object(a,'predecessor',side_effect=f.Refused('ANCESTOR')):
                    with self.assertRaises(f.Refused):runtime.approved_config()
    def test_protected_metadata_handoff_uses_paid_bounded_total(self):
        from tests.test_okx_f4_daily_audit import DailyAuditTests
        from tools.okx_overnight import f4_production18_install as install
        from tools.okx_overnight import n04_budget as daily
        fixture=DailyAuditTests();fixture.setUp();fixture.now=a.ACTIVATION_FIRST*1000
        self.addCleanup(fixture.doCleanups)
        control,state,cfg,chain,run=fixture.fixture()
        with patch.dict(os.environ,{c.KEY:c.REPLACEMENT_NAME}),\
                patch.object(install,'CONTEXT',{'name':c.REPLACEMENT_NAME}),\
                patch('tools.okx_overnight.f4hold_join.finite_prework',return_value=None) as finite_check:
            after=run()
            finite_check.assert_called_once()
        self.assertNotEqual(after['current_manifest_sha256'],chain['current_manifest_sha256'])
        with sqlite3.connect(state/'f4-shared/ledger.sqlite') as db:
            import json
            limits=json.loads(db.execute('SELECT actual FROM reservations').fetchone()[0])
            self.assertEqual((limits['cpu_millis'],limits['wall_millis']),(2000,70000))
            row=db.execute('SELECT started_ms,deadline_ms FROM reservations').fetchone()
            self.assertEqual(row[1]-row[0],10000)
    def test_original_authority_not_extended(self):
        self.assertEqual(a.parent.PREP_END,1795546800)
        self.assertEqual(a.parent.DEADLINE,1795665600)
        self.assertEqual(a.parent.MANIFEST,a.OLD_PIN)
        self.assertEqual(a.parent.expected()['native_numbers'],[116,117])
    def test_remaining_path_counts_one_replacement(self):
        self.assertEqual(a.remaining(0),7610)
        self.assertEqual(a.remaining(0,native=1),6950)
    def test_metadata_handoffs_include_first_and_never_extend_clock(self):
        for prior in range(1,5):
            limits=a.metadata_limits(prior_handoffs=prior,now_ms=a.ACTIVATION_FIRST*1000)
            self.assertEqual((limits['cpu_millis'],limits['read_bytes'],limits['wall_millis']),
                (2000,16*1024**2,10000))
        for prior in (0,5,6,True,-1):
            with self.assertRaises(f.Refused):a.metadata_limits(prior_handoffs=prior,now_ms=a.ACTIVATION_FIRST*1000)
        with self.assertRaises(f.Refused):
            a.metadata_limits(prior_handoffs=1,now_ms=a.DEADLINE*1000)

if __name__=='__main__':unittest.main()
