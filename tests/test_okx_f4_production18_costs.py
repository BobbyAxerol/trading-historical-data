"""Generated cost arithmetic only; mocked receipts are NOT qualification."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4_production18_costs as c
from tools.okx_overnight import f_finish_f4_whole_fit as fit


def generated():
    from tools.okx_overnight.f4_production18_phase import CAPS
    records=[]
    for memory in (2,1):
        envelopes=[dict(shape=shape,projected_source_bytes=16*c.MIB,
            projected_source_rows=100,enforced_source_phase=dict(cpu_limit_seconds=90,
                read_limit_bytes=256*c.MIB,cpu_seconds=1,read_bytes=10,
                actual_process_and_cgroup=True,includes_capture_writer_audit_stage=True,
                common_union_included=False)) for shape in ('many-small','mixed-dense-metadata')]
        report=dict(status='FROZEN_NATIVE_PASS_NOT_COMMISSIONING',source_zip_sha256='a'*64,
            failures=0,errors=0,skips=0,kernel=dict(cgroup={'memory.max':str(memory*c.GIB)}),
            rfq_forward_envelope_qualification=envelopes,
            generated_ongoing_liquidity_qualification=[dict(original_gets=3,new_finite_links=0,
                original_native_auditors=True,one_original_union=True,
                generated_graph_is_not_actual_host_commissioning=True,nitro_source_phase=dict(
                    cadences=['1m','1Dutc'],cumulative_same_original_store=True,
                    cpu_limit_seconds=CAPS['nitro'][0],read_limit_bytes=CAPS['nitro'][1],
                    cpu_seconds=1,read_bytes=10,actual_process_and_cgroup=True,
                    common_union_included=False,includes_capture_writer_audit_stage=True))])
        lines=[]
        for prefix,keys in ((b'F4_MAXIMUM_WINDOW',('minute','open_interest','daily')),
                (b'F4_CORE_DENSITY',('index','funding','borrow','trades'))):
            for key in keys:lines.append(prefix+b' '+json.dumps(dict(kind=key,cpu_seconds=1,
                rchar_bytes=1024,wall_seconds=1)).encode())
        records.append(dict(report=report,result=dict(status='PASS',source_zip_sha256='a'*64,
            report=report),log=b'\n'.join(lines)))
    return records


class QualifiedCostTests(unittest.TestCase):
    def pins(self):return dict(zip(fit.PINS,['a'*64]*len(fit.PINS)))
    def density(self):return dict(payload=dict(measured=[]))

    def test_exact_old_four_and_shadow_two_floors_never_reduced(self):
        terms=c._priced(generated(),'a'*64,self.pins(),self.density(),dict(wall_seconds=1))
        self.assertEqual(terms['old_six_family_metadata']['cost']['read_bytes'],4*fit.OLD_READ)
        self.assertEqual(terms['full_old_shadow_hash_link']['cost']['read_bytes'],2*fit.SHADOW_READ)
        self.assertEqual(terms['candidate_delta_and_growth']['cost']['output_bytes'],1024*c.MIB)
        self.assertEqual(terms['candidate_delta_and_growth']['cost']['read_bytes'],0)
        self.assertEqual(terms['core_eight_roles_maximum_native']['cost']['read_bytes'],16*56*c.MIB)

    def test_installed_user_read_cap_already_includes_decode(self):
        from tools.okx_overnight import f_finish_f4_consumer as user
        terms=c._priced(generated(),'a'*64,self.pins(),self.density(),dict(wall_seconds=1))
        for name in ('three_environments_pre','three_environments_post'):
            self.assertEqual(terms[name]['cost']['read_bytes'],6*user.READ)
            self.assertEqual(terms[name]['cost']['output_bytes'],6*4*c.MIB)

    def test_bad_phase_or_missing_actual_maximum_shape_fails_closed(self):
        records=generated();records[0]['report']['rfq_forward_envelope_qualification'][0]['enforced_source_phase']['read_limit_bytes']=512*c.MIB
        with self.assertRaisesRegex(QualificationError,'RFQ_ACTUAL_ENFORCED'):
            c._priced(records,'a'*64,self.pins(),self.density(),dict(wall_seconds=1))
        records=generated();records[1]['report']['generated_ongoing_liquidity_qualification']=[]
        with self.assertRaisesRegex(QualificationError,'BOTH_PROFILES'):
            c._priced(records,'a'*64,self.pins(),self.density(),dict(wall_seconds=1))

    def test_full_arithmetic_exact14_terms_and_wire_original_reservation_caps(self):
        records=generated();files={name:'a'*64 for name in (
            'tools/okx_overnight/f4_production18_bounds.py','tests/test_okx_f4_production18_bounds.py',
            'tools/okx_overnight/f4_production18_phase.py','tests/test_okx_f4_production18_phase.py',
            'tools/okx_overnight/n04_wire.py','tools/okx_overnight/f_finish_f4_venue.py',
            'tests/test_okx_overnight_n04_wire.py',
            'tools/okx_overnight/f4_production18_wire_wall.py',
            'tests/test_okx_f4_production18_wire_wall.py')}
        config=dict(manifest_sha256=c.packet.MANIFEST,source_zip_sha256='a'*64)
        with patch.object(c,'_native',return_value=(records,'a'*64,files)), \
                patch.object(c,'_old',return_value=(self.density(),dict(wall_seconds=1))):
            result=c.build(config)
        self.assertEqual(set(result),{'pins','terms','status'})
        self.assertEqual(result['status'],'QUALIFIED_COSTS_NOT_ADMISSION')
        self.assertEqual(set(result['terms']),set(fit.REQUIRED))
        kernel=result['terms']['controller_kernel_backoff']['cost']
        self.assertEqual(kernel['requests'],1350)
        self.assertEqual(kernel['response_bytes'],2*(64*(2*c.MIB+1)+611*(128*1024+1)))
        self.assertEqual(kernel['wall_millis'],2400000)
        self.assertTrue(all(value['qualified'] for value in result['terms'].values()))

    def test_phase_contract_requires_new_source_and_actual_test_ids_in_both_profiles(self):
        records=generated()
        files={name:'a'*64 for name in (
            'tools/okx_overnight/f4_production18_bounds.py','tests/test_okx_f4_production18_bounds.py',
            'tools/okx_overnight/f4_production18_phase.py','tests/test_okx_f4_production18_phase.py',
            'tools/okx_overnight/n04_wire.py','tools/okx_overnight/f_finish_f4_venue.py',
            'tests/test_okx_overnight_n04_wire.py','tools/okx_overnight/f4_production18_wire_wall.py',
            'tests/test_okx_f4_production18_wire_wall.py')}
        required=('tools/okx_overnight/f4_transaction_costs.py',
            'tests/test_okx_f4_utc_admission.py','tests/test_okx_f4_transaction_costs.py')
        config=dict(manifest_sha256=c.packet.MANIFEST,source_zip_sha256='a'*64)
        def run():
            with patch.object(c,'_native',return_value=(records,'a'*64,files)),\
                    patch.object(c,'_old',return_value=(self.density(),dict(wall_seconds=1))):
                return c.build(config,include_transactions=True)
        with self.assertRaisesRegex(Exception,'BOTH_NEW_FROZEN_NATIVE_CLOSURES'):run()
        files.update({name:'a'*64 for name in required})
        for record in records:record['test_ids']=['tests.test_okx_f4_utc_admission.Fixture.test_fake']
        with self.assertRaisesRegex(Exception,'MUST_ACTUALLY_RUN'):run()
        records[0]['test_ids'].append('tests.test_okx_f4_transaction_costs.Fixture.test_fake')
        with self.assertRaisesRegex(Exception,'MUST_ACTUALLY_RUN'):run()
        records[1]['test_ids'].append('tests.test_okx_f4_transaction_costs.Fixture.test_fake')
        result=run()
        self.assertEqual(result['transactions']['schema'],'HMD_F4_NAMED_TRANSACTION_COSTS_V1')
        self.assertFalse(result['transactions']['source_authenticated'])

    def test_proof_read_checks_physical_hash_size_and_aggregate_before_allocation(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name).resolve();path=root/'receipt';path.write_bytes(b'generated')
            p=c.Proofs();self.assertEqual(p.read(path,9,expected=hashlib.sha256(b'generated').hexdigest()),b'generated')
            for cap,pin in ((8,None),(9,'0'*64)):
                with self.subTest(cap=cap),self.assertRaises(QualificationError):p.read(path,cap,expected=pin)
            alias=root/'alias';alias.symlink_to(path)
            with self.assertRaises(QualificationError):p.read(alias)
            p.used=c.MAX_PROOF_READ
            with self.assertRaises(QualificationError):p.read(path)


if __name__=='__main__':unittest.main()
