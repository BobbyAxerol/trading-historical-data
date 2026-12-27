"""Exact numeric roundtrips and the single approved receipt-only generation."""
import copy
from decimal import Decimal
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from collectors.okx.catalog import strict_json
from tools.okx_overnight import f4full_measure as m, f4receipt_authority as a
from tools.okx_overnight import f4r_context as c, f_finish_budget as f


def payload(profile):
    phase=dict(cpu_limit_seconds=92.677285,read_limit_bytes=3528086653,
        cpu_seconds=75.700279,read_bytes=3507146541,
        includes_freeze_allocator_and_one_union=True,bridge_source_phases_excluded=True,
        initialized_codec_reserve_bytes=512*1024**2)
    if profile=='finite':
        return dict(physical_venue_tails=541,native_plans=556,core_profiles=8,
            liquidity_union=dict(old_events_preserved=1361637),synthetic_events=1,
            synthetic_payload_files=0,whole_provider_dispatch_tested=False,provider_requests=0,
            worker_old_cumulative_bound=phase)
    return {**{mode:dict(rotation=dict(mode=mode),provider_requests=0,
            worker_old_cumulative_bound=copy.deepcopy(phase),
            liquidity_union=dict(old_events_preserved=1361637)) for mode in ('venue','eth-rest')},
        'daily-complete-finalizer':dict(modeled_frontier_is_not_provider_acceptance=True,
            original_native_sdk_used=True,phase_bound=dict(cpu_seconds=38.19469,read_bytes=1414338786)),
        'archive-idle-source':dict(archive_capture_performed=False)}


class NumericReceipt(unittest.TestCase):
    def test_finite_roundtrip_actual_shape_through_both_parsers(self):
        raw=json.dumps(payload('finite')).encode()
        for parse in (json.loads,strict_json):m.checked_payload('finite',parse(raw))

    def test_ongoing_roundtrip_actual_shape_through_both_parsers(self):
        raw=json.dumps(payload('ongoing')).encode()
        for parse in (json.loads,strict_json):m.checked_payload('ongoing',parse(raw))

    def test_original_decimal_literal_not_binary_float_expansion(self):
        self.assertNotEqual(Decimal('92.677285'),92.677285)
        self.assertEqual(m.exact_number(92.677285),Decimal('92.677285'))
        self.assertEqual(m.exact_number(Decimal('92.677285')),Decimal('92.677285'))

    def test_modified_limits_bool_string_nonfinite_and_binary_decimal_refuse(self):
        bad=(True,False,'92.677285',None,float('nan'),float('inf'),float('-inf'),
            Decimal('NaN'),Decimal('Infinity'),Decimal(92.677285),
            Decimal('92.67728500000000000001'),92.677286,92.677284)
        for profile in ('finite','ongoing'):
            for value in bad:
                with self.subTest(profile=profile,value=repr(value)):
                    body=payload(profile)
                    phases=([body['worker_old_cumulative_bound']] if profile=='finite' else
                        [body[mode]['worker_old_cumulative_bound'] for mode in ('venue','eth-rest')])
                    for phase in phases:phase['cpu_limit_seconds']=value
                    with self.assertRaises(AssertionError):m.checked_payload(profile,body)

    def test_read_cap_requires_exact_integer_not_bool_or_decimal(self):
        for value in (True,'3528086653',Decimal(3528086653),3528086653.0,3528086654):
            body=payload('finite');body['worker_old_cumulative_bound']['read_limit_bytes']=value
            with self.assertRaises(AssertionError):m.checked_payload('finite',body)

    def test_cpu_observation_type_nonfinite_and_equal_cap_refuse(self):
        for value in (True,'75.7',float('nan'),Decimal('NaN'),Decimal('92.677285'),93):
            body=payload('finite');body['worker_old_cumulative_bound']['cpu_seconds']=value
            with self.assertRaises(AssertionError):m.checked_payload('finite',body)

    def test_strict_parser_still_rejects_duplicate_keys(self):
        with self.assertRaises(ValueError):strict_json(b'{"cap":92.677285,"cap":92.677285}')

    def test_daily_finalizer_exact_boundary_and_types_refuse(self):
        for value in (True,'38.1',Decimal('NaN'),Decimal('92.677285'),93):
            body=payload('ongoing');body['daily-complete-finalizer']['phase_bound']['cpu_seconds']=value
            with self.assertRaises(AssertionError):m.checked_payload('ongoing',body)


class ReceiptAuthority(unittest.TestCase):
    def test_caps_and_clocks_same_worker_not_new_stage(self):
        self.assertEqual(a.WORKER_TOKEN,a.parent.WORKER_TOKEN)
        self.assertEqual((a.FIRST,a.PREP_END,a.DEADLINE),(a.parent.FIRST,a.parent.PREP_END,a.parent.DEADLINE))
        self.assertEqual(a.STAGE_CAP,a.parent.STAGE_CAP)
        self.assertEqual(a.FINITE_READ_CAP-a.parent.FINITE_READ_CAP,f.GIB)
        self.assertEqual(a.NEW['cpu_millis'],13600000)
        self.assertEqual(a.PRICING_PREP['cpu_millis'],5100000)
        self.assertEqual(a.PREP['cpu_millis'],1600000)
        self.assertEqual({k:a.REMAINING_MAX[k]+a.parent.PREP[k] for k in a.NEW},a.NEW)

    def test_exact_authority_refuses_relaxations_and_bool_int_coercion(self):
        body=dict(a.expected(),source_sha256='a'*64,closeout_proof_sha256='b'*64,
            manifest_bridge_sha256='c'*64)
        a.validate(body)
        for field,value in (('max_offline_starts',50),('market_retry',True),
                ('measurement_pairs_max',True),('worker_token','d'*64),('prep_end_epoch',a.PREP_END+1)):
            with self.assertRaises(f.Refused):a.validate(dict(body,**{field:value}))

    def test_old_prep_must_be_failed_full_debit_not_smaller_or_relabelled(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,stage,kind,state,fault,reserved,actual,gets,response)')
            row=(a.parent.TOKEN,'F4','PREP','FAILED',a.FAULT,json.dumps(a.parent.PREP),
                json.dumps(a.parent.PREP),0,0)
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',row);a.closed_prep(db)
            for field,value in (('state','PASS'),('fault',''),('actual',json.dumps(a.PREP)),('gets',1)):
                db.execute('UPDATE reservations SET '+field+'=?',(value,))
                with self.assertRaises(f.Refused):a.closed_prep(db)
                db.execute('DELETE FROM reservations');db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',row)

    def test_whole_pricing_counts_both_preps_without_refund_or_double_charge(self):
        from tools.okx_overnight import f4finish_fit as fit
        value=dict(f.costs(cpu_millis=100000,read_bytes=1024**3,output_bytes=1024**2),
            wall_millis=200000,temp_peak_bytes=1024**2)
        args=dict(finite_cycles=value,finalization=value,prep=a.PRICING_PREP,
            modes={mode:dict(worker=value,transaction=value,evidence_sha256='a'*64)
                for mode in ('venue','eth-rest','eth-archive')},now_ms=a.FIRST*1000,authority=a)
        report=fit.screen(**args);fit.require_fit(report,authority=a)
        self.assertEqual(report['inclusive_new_price']['cpu_millis'],5600000)
        self.assertEqual(report['cumulative_old_debit'],a.parent.RETAINED)
        with self.assertRaises(f.Refused):fit.screen(**dict(args,prep=a.PREP))

    def test_explicit_receipt_context_only48_49_unique_roots(self):
        code='''
from tools.okx_overnight import f4r_context as c,f4_production18_native as n
from tools.okx_overnight import f4_production18_runtime as r,f4_m5_precreate as p
from tools.okx_overnight import f4full_measure as m,f4now_day as d
v=c.context()
assert v['name']==c.RECEIPT_NAME and v['stage_name']=='f4-stage-7'
assert v['root'].name=='f4-full-universe-receipt-20261120-v1'
assert n.folder_for(48,2).name=='native-48-2g'
assert n.folder_for(49,1).name=='native-49-1g'
for pair in ((48,1),(49,2),(50,2),(46,2)):
    try:n.folder_for(*pair)
    except AssertionError:pass
    else:raise AssertionError('extra start/profile')
assert p.FOLDER==v['root']/'precreate'
assert m.folder()==v['root']/'full-density-receipt'
assert d.TABLE=='f4_receipt_shared_authority_20261120'
assert r.WORKER_TOKEN==c.authority_module(c.RECEIPT_NAME).parent.WORKER_TOKEN
'''
        subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,
            env=dict(os.environ,**{c.KEY:c.RECEIPT_NAME}))
