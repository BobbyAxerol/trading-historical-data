"""Offline stdlib tests; no operational ledger, container, API or publication."""
import ast
import copy
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from collectors.okx.catalog import QualificationError

from tools.okx_overnight import f4window_admission_successor as host
from tools.okx_overnight import f_finish_budget as budget


class HostAdmissionTests(unittest.TestCase):
    def source(self,name):
        return (Path(__file__).resolve().parents[1]/name).read_bytes()

    def functions(self):
        def function(raw):
            return next(n for n in ast.parse(raw).body
                        if isinstance(n,ast.FunctionDef) and n.name=='prepare')
        return (function(self.source('tools/okx_overnight/f4window_prepare.py')),
                function(self.source(host.MODULE)))

    def fixture(self):
        limits=dict(cpu_millis=100000,read_bytes=64*1024**2,
                    output_bytes=32*1024**2,wall_millis=300000,requests=0,response_bytes=0)
        lease=dict(limits=limits,day=20781,token='fixture-work')
        actual=dict(limits,wall_millis=22096)
        receipt=dict(actual=actual,offline_prep_excluded=True,network_separately_charged=True,
            result=dict(day=20781,status='SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT'))
        row=dict(state='SETTLED',reserved=json.dumps(limits),actual=json.dumps(actual))
        return lease,receipt,row

    def test_qualified_source_bytes_unchanged(self):
        raw=self.source('tools/okx_overnight/f4window_prepare.py')
        self.assertEqual(hashlib.sha256(raw).hexdigest(),host.FROZEN_PREPARE)

    def test_complete_old_missing_name_inventory(self):
        self.assertEqual(host.unresolved(self.source('tools/okx_overnight/f4window_prepare.py')),
                         {'prepare':['NATIVE','json','time']})

    def test_all_prepare_global_names_resolved(self):
        self.assertEqual(host.unresolved(self.source(host.MODULE)),{'prepare':[]})

    def test_native_binding_uses_same_explicit_pair(self):
        from tools.okx_overnight.f4_production18_control import NATIVE
        self.assertEqual(host.NATIVE,NATIVE)

    def test_only_guard_and_two_recovery_calls_differ(self):
        host.checked_prepare_ast(*self.functions())

    def test_extra_pipeline_statement_rejected(self):
        old,new=self.functions();new.body.append(ast.Pass())
        with self.assertRaises(QualificationError):host.checked_prepare_ast(old,new)

    def test_unchanged_failed_adapter_not_accepted_as_recovery(self):
        old,_=self.functions()
        with self.assertRaises(QualificationError):host.checked_prepare_ast(old,old)

    def test_no_repeat_settlement_or_partial_output_overwrite(self):
        _,new=self.functions()
        calls=[n for n in ast.walk(new) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name)]
        names=[n.func.id for n in calls]
        self.assertNotIn('settle_shared_preparation',names)
        self.assertEqual(names.count('authenticate_retained_settlement'),1)
        self.assertEqual(names.count('authenticate_retained_costs'),1)

    def test_completed_settlement_authenticated_without_writes(self):
        values=self.fixture();before=copy.deepcopy(values)
        host.checked_settlement(*values);self.assertEqual(values,before)

    def test_missing_settlement_rejected(self):
        lease,receipt,_=self.fixture()
        with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,None)

    def test_conservative_ledger_wall_kept_not_refunded(self):
        lease,receipt,row=self.fixture();charged=json.loads(row['actual'])
        charged['wall_millis']+=2;row['actual']=json.dumps(charged)
        before=copy.deepcopy((lease,receipt,row))
        host.checked_settlement(lease,receipt,row)
        self.assertEqual((lease,receipt,row),before)

    def test_ledger_wall_cannot_be_less_than_report(self):
        lease,receipt,row=self.fixture();charged=json.loads(row['actual'])
        charged['wall_millis']-=1;row['actual']=json.dumps(charged)
        with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_conservative_ledger_wall_cannot_exceed_original_cap(self):
        lease,receipt,row=self.fixture();charged=json.loads(row['actual'])
        charged['wall_millis']=300001;row['actual']=json.dumps(charged)
        with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_pending_or_failed_work_cannot_be_settled_again(self):
        for state in ('PENDING','FAILED','RESERVED'):
            lease,receipt,row=self.fixture();row['state']=state
            with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_changed_actual_or_reserved_cost_rejected(self):
        for key in ('actual','reserved'):
            lease,receipt,row=self.fixture();value=json.loads(row[key]);value['cpu_millis']-=1
            row[key]=json.dumps(value)
            with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_no_refund_even_when_row_and_receipt_agree(self):
        lease,receipt,row=self.fixture();receipt['actual']['cpu_millis']-=1
        row['actual']=json.dumps(receipt['actual'])
        with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_no_cross_day_settlement_credit(self):
        lease,receipt,row=self.fixture();receipt['result']['day']+=1
        with self.assertRaises(QualificationError):host.checked_settlement(lease,receipt,row)

    def test_partial_costs_reused_without_overwrite(self):
        costs=dict(status='QUALIFIED_COSTS_NOT_ADMISSION',terms={'fixture':1})
        raw=json.dumps(costs).encode();pin=hashlib.sha256(raw).hexdigest()
        host.checked_costs(raw,costs,pin=pin)

    def test_modified_partial_cost_bytes_rejected(self):
        raw=b'{"fixture":1}';pin=hashlib.sha256(raw).hexdigest()
        with self.assertRaises(QualificationError):host.checked_costs(raw+b' ',{'fixture':1},pin=pin)

    def test_new_costs_must_equal_retained_observation(self):
        raw=b'{"fixture":1}';pin=hashlib.sha256(raw).hexdigest()
        with self.assertRaises(QualificationError):host.checked_costs(raw,{'fixture':2},pin=pin)

    def freshness(self,stamp):
        from tools.okx_overnight import f4_m4_day,f4window_control
        def doc(path):
            return ({'bootstrap_end_ms':1795498200000} if path.name=='source-proof.json'
                    else {'finite_price':{}})
        # Frozen native fixtures intentionally have no operational context.
        # Supply only a generated metadata root, not a real authority/ledger;
        # execute the unchanged production freshness predicate at its boundary.
        with patch.object(f4window_control.c,'context',return_value={
                'root':Path('/generated-freshness-fixture')}),\
                patch.object(host.common,'doc',side_effect=doc),patch.object(f4_m4_day,
                'cycle_price',return_value={'wall_millis':7516195}):
            host.require_fresh_source_window(stamp)

    def test_original_guard_accepts_only_inside_retention_bound(self):
        self.freshness(1795498200000+8400000-7516195-1)

    def test_original_guard_refuses_exact_boundary(self):
        with self.assertRaises(budget.Refused):self.freshness(1795498200000+8400000-7516195)

    def test_stale_source_never_admitted(self):
        with self.assertRaises(budget.Refused):self.freshness(1795500000000)

    def test_boolean_clock_not_allowed(self):
        with self.assertRaises(QualificationError):host.require_fresh_source_window(True)

    def test_stale_gate_precedes_intent_creation_and_prepare(self):
        tree=ast.parse(self.source(host.MODULE))
        entry=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='admit')
        text=ast.unparse(entry)
        self.assertLess(text.index('ready(stamp='),text.index("FOLDER.mkdir"))
        self.assertLess(text.index('ready(stamp='),text.index('prepare()'))


if __name__=='__main__':unittest.main()
