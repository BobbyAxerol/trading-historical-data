"""Closed pin contracts and real producer/FIT joins; fixtures are NOT admission."""
import copy
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch,MagicMock
from collectors.okx.catalog import strict_json
from tools.okx_overnight import f4pin_authority as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f_finish_f4_whole_fit as fit,f4_production18_costs as cost


def generated_cost(full=True):
    from tests.test_okx_f4_production18_costs import generated
    records=generated();files={name:'a'*64 for name in (
        'tools/okx_overnight/f4_production18_bounds.py','tests/test_okx_f4_production18_bounds.py',
        'tools/okx_overnight/f4_production18_phase.py','tests/test_okx_f4_production18_phase.py',
        'tools/okx_overnight/n04_wire.py','tools/okx_overnight/f_finish_f4_venue.py',
        'tests/test_okx_overnight_n04_wire.py','tools/okx_overnight/f4_production18_wire_wall.py',
        'tests/test_okx_f4_production18_wire_wall.py')}
    config=dict(manifest_sha256=cost.packet.MANIFEST,source_zip_sha256='a'*64)
    context=dict(name=c.PIN_NAME) if full else None
    with patch.object(cost.packet,'CONTEXT',context), \
            patch.object(cost,'_original_manifest',return_value='b'*64), \
            patch.object(cost,'_native',return_value=(records,'c'*64,files)), \
            patch.object(cost,'_old',return_value=(dict(payload=dict(measured=[])),dict(wall_seconds=1))), \
            patch('tools.okx_overnight.f4full_measure.require_pair',return_value='d'*64):
        result=cost.build(config)
        cost.authenticate_pins(config,result['pins'])
    return config,result


def arithmetic(result):
    caps=f.costs(cpu_millis=100000000,read_bytes=512*f.GIB,output_bytes=32*f.GIB,
        requests=10000,response_bytes=16*f.GIB)
    return fit.screen(terms=result['terms'],pins=result['pins'],scope=copy.deepcopy(fit.SCOPE),
        f4_remaining=caps,whole_remaining=caps,daily_remaining=dict(caps,wall_millis=100000000),
        available_wall_millis=100000000,temp_cap_bytes=4*f.GIB)


class PinContract(unittest.TestCase):
    def test_real_full_builder_six_pins_to_fit_strict_roundtrip_recompute(self):
        _,result=generated_cost()
        self.assertEqual(set(result['pins']),set(fit.FULL_PINS))
        self.assertEqual(set(result['terms']),set(fit.REQUIRED))
        report=arithmetic(result);fit.require_fit(strict_json(json.dumps(report).encode()))
        self.assertEqual(report['status'],'ARITHMETIC_FIT_NOT_ADMISSION')
        self.assertEqual(report['uncertainty_multiplier'],2)
        self.assertFalse(report['worker_admitted']);self.assertFalse(report['updater_commissioned'])

    def test_legacy_real_builder_five_pin_contract_unchanged(self):
        _,result=generated_cost(False)
        self.assertEqual(set(result['pins']),set(fit.PINS));fit.require_fit(arithmetic(result))

    def test_unknown_missing_and_bad_digest_pins_refuse(self):
        _,result=generated_cost()
        for pins in (dict(result['pins'],extra='f'*64),
                {k:v for k,v in result['pins'].items() if k=='matching_full_density_sha256' or k!='source_sha256'},
                dict(result['pins'],matching_full_density_sha256=True),
                dict(result['pins'],matching_full_density_sha256='D'*64)):
            with self.assertRaises(f.Refused):arithmetic(dict(result,pins=pins))

    def test_full_host_rejects_legacy_downgrade_and_changed_matching(self):
        config,result=generated_cost()
        with patch.object(cost.packet,'CONTEXT',dict(name=c.PIN_NAME)), \
                patch('tools.okx_overnight.f4full_measure.require_pair',return_value='d'*64) as proof:
            legacy={k:v for k,v in result['pins'].items() if k in fit.PINS}
            with self.assertRaises(Exception):cost.authenticate_pins(config,legacy)
            self.assertEqual(proof.call_count,0)
            with self.assertRaises(Exception):cost.authenticate_pins(config,dict(result['pins'],matching_full_density_sha256='e'*64))
            cost.authenticate_pins(config,result['pins'])
            self.assertEqual(proof.call_count,2)

    def test_host_rejects_different_source_before_matching_proof(self):
        config,result=generated_cost()
        with patch('tools.okx_overnight.f4full_measure.require_pair') as proof:
            with self.assertRaises(Exception):cost.authenticate_pins(dict(config,source_zip_sha256='e'*64),result['pins'])
            proof.assert_not_called()

    def test_recomputed_report_refuses_changed_matching_digest(self):
        _,result=generated_cost();report=arithmetic(result)
        report['pins']['matching_full_density_sha256']='invalid'
        with self.assertRaises(f.Refused):fit.require_fit(report)

    def test_runtime_refit_reauthenticates_matching_pair_before_fit(self):
        from tools.okx_overnight import f4_production18_runtime as r
        config,result=generated_cost();config['activation_binding']='b'*64
        caps=f.costs(cpu_millis=100000000,read_bytes=512*f.GIB,output_bytes=32*f.GIB,
            requests=10000,response_bytes=16*f.GIB)
        state=dict(charged=f.costs(),caps=caps,per_stage=dict(F4=f.costs()),
            effective_stage_caps=dict(F4=(caps['cpu_millis'],caps['read_bytes'],caps['output_bytes'])))
        original=dict(whole_amended_before=f.costs(),original_ledger_before=dict(charged=f.costs()))
        db=MagicMock();db.execute.return_value.fetchone.return_value=None
        shared=MagicMock();shared.report.return_value=dict(caps=dict(caps,wall_millis=100000000),
            charged=dict(f.costs(),wall_millis=0))
        def document(path,*args):return result if path.name=='qualified-costs.json' else original
        with patch.object(r,'CONTEXT',dict(name=c.PIN_NAME)), \
                patch.object(cost.packet,'CONTEXT',dict(name=c.PIN_NAME)), \
                patch.object(r,'doc',side_effect=document),patch.object(r.finite,'status',return_value=state), \
                patch.object(r,'DEADLINE',4000000000), \
                patch.object(r.packet,'WHOLE_CAPS',caps), \
                patch('tools.okx_overnight.f4full_measure.require_pair',return_value='e'*64) as proof, \
                patch.object(r.fit,'screen') as screen:
            with self.assertRaises(Exception):r.admitted_report(config,db,shared,manifest_pin=config['manifest_sha256'])
            proof.assert_called_once_with(config);screen.assert_not_called()


class PinAuthority(unittest.TestCase):
    def test_exact_card_clocks_caps_and_same_worker(self):
        self.assertEqual(a.PREVIOUS_PREP_END,1795160674)
        self.assertEqual(a.PREP_END,1795195800)
        self.assertLess(a.PREVIOUS_PREP_END,a.PREP_END)
        self.assertLess(a.PREP_END,a.DEADLINE)
        self.assertEqual(a.expected()['clock_amendment_sha256'],a.CLOCK_PROPOSAL)
        self.assertEqual(a.WORKER_TOKEN,a.parent.WORKER_TOKEN)
        self.assertEqual(a.PRICING_PREP['cpu_millis'],8600000)
        self.assertEqual(a.REMAINING_MAX['cpu_millis'],12000000)
        self.assertEqual(a.FINITE_READ_CAP,2497*f.GIB)
        self.assertEqual(a.STAGE_CAP,a.parent.STAGE_CAP)
        self.assertEqual({k:a.parent.PRICING_PREP[k]+a.REMAINING_MAX[k] for k in a.NEW},a.NEW)

    def test_closed_card_refuses_bool_extra_or_changed_limits(self):
        body=dict(a.expected(),source_sha256='a'*64,closeout_proof_sha256='b'*64,manifest_bridge_sha256='c'*64)
        a.validate(body)
        for changes in (dict(market_retry=True),dict(measurement_pairs_max=True),
                dict(prep_end_epoch=a.PREP_END+1),dict(extra=1),dict(worker_token='d'*64)):
            with self.assertRaises(f.Refused):a.validate(dict(body,**changes))

    def test_combined_prep_pricing_keeps_both_old_failed_debits(self):
        from tools.okx_overnight import f4finish_fit as price
        v=dict(f.costs(cpu_millis=100000,read_bytes=f.GIB,output_bytes=1024**2),wall_millis=200000,temp_peak_bytes=1024**2)
        args=dict(finite_cycles=v,finalization=v,prep=a.PRICING_PREP,
            modes={m:dict(worker=v,transaction=v,evidence_sha256='a'*64) for m in ('venue','eth-rest','eth-archive')},
            now_ms=a.FIRST*1000,authority=a)
        report=price.screen(**args);price.require_fit(report,authority=a)
        self.assertEqual(report['inclusive_new_price']['cpu_millis'],9100000)
        with self.assertRaises(f.Refused):price.screen(**dict(args,prep=a.PREP))

    def test_explicit_pin_contexts_only_expected_pairs_and_same_stage7(self):
        code='''
from tools.okx_overnight import f4r_context as c,f4_production18_native as n
from tools.okx_overnight import f4_production18 as p,f4full_measure as m,f4now_day as d
from tools.okx_overnight import f4pin_authority as a,f4_m5_precreate as pc
v=c.context()
assert v['root'].name=='f4-pin-contract-final-20261120-v1' and v['stage_name']=='f4-stage-7'
assert v['worker_token']==a.parent.WORKER_TOKEN and pc.FOLDER==v['root']/'precreate'
assert n.folder_for(50,2).name=='native-50-2g' and n.folder_for(53,1).name=='native-53-1g'
for pair in ((50,1),(51,2),(48,2),(54,2)):
    try:n.folder_for(*pair)
    except AssertionError:pass
    else:raise AssertionError('unauthorized pair')
assert d.TABLE=='f4_pin_shared_authority_20261120'
assert p.WHOLE_CAPS['cpu_millis']==320000000 and p.WHOLE_CAPS['read_bytes']==a.WHOLE_READ_CAP
assert m.folder().name==('full-density-pin' if v['name']==c.PIN_NAME else 'full-density-pin-corrected')
'''
        for context in c.PIN_CONTEXTS:
            subprocess.run([sys.executable,'-B','-c',code],check=True,timeout=20,env=dict(os.environ,**{c.KEY:context}))
