"""Named-phase source-bound fixtures, NOT host/native qualification."""
from copy import deepcopy
import unittest

from tests import test_okx_f4_utc_admission as fixture
from tools.okx_overnight import f4_transaction_costs as tx


class TransactionCosts(unittest.TestCase):
    def setUp(self):
        value=fixture.UTCAdmission();value.setUp()
        self.terms=value.terms;self.pins=value.pins

    def build(self):return tx.build(terms=self.terms,pins=self.pins,watermark=True)

    def test_every_original_term_is_attributed_in_both_cycles(self):
        value=self.build()
        for phases in value['phase_bounds'].values():
            self.assertEqual(set(phases),set(tx.fit.REQUIRED))
            for bound in phases.values():self.assertEqual(set(bound),set(tx.fit.FIELDS))

    def test_financial_cost_preserves_all_original_two_margin_floors(self):
        value=self.build()
        for key in tx.fit.FIELDS:
            self.assertGreaterEqual(value['full_price'][key],value['original_price_floor'][key])
            self.assertEqual(value['full_price'][key],sum(v[key] for v in value['cycles'].values()))
        self.assertEqual(value['uncertainty_multiplier'],2)

    def test_repeated_costs_have_independent_two_margin_per_cycle(self):
        value=self.build()
        for name in tx.REPEATED:
            for mode in tx.MODES:
                for field,bound in value['phase_bounds'][mode][name].items():
                    self.assertGreaterEqual(2*bound,self.terms[name]['cost'][field])

    def test_full_host_envelopes_are_not_halved_without_lifetime_proof(self):
        value=self.build()
        for name in tx.CONSERVATIVE:
            for mode in tx.MODES:
                self.assertEqual(value['phase_bounds'][mode][name],self.terms[name]['cost'])

    def test_watermark_only_canary_not_a_symmetric_total_divisor(self):
        value=self.build()['phase_bounds'];name='controller_kernel_backoff'
        self.assertEqual(value['canary'][name]['cpu_millis'],30000)
        self.assertEqual(value['scheduled'][name]['cpu_millis'],20000)
        self.assertEqual(value['canary'][name]['read_bytes'],48*1024**2)
        self.assertEqual(value['scheduled'][name]['read_bytes'],32*1024**2)
        self.assertEqual(value['canary'][name]['requests'],675)
        self.assertEqual(value['scheduled'][name]['requests'],675)

    def test_scheduled_heartbeat_queue_alert_are_not_charged_to_canary(self):
        value=self.build()['phase_bounds'];name='scheduled_wait_heartbeat_alert'
        self.assertEqual(value['canary'][name],{k:0 for k in tx.fit.FIELDS})
        self.assertEqual(value['scheduled'][name],self.terms[name]['cost'])

    def test_each_fixed_controller_dimension_cannot_be_changed_or_mislabeled(self):
        saved=deepcopy(self.terms)
        for key in tx.fit.FIELDS:
            self.terms=deepcopy(saved);self.terms['controller_kernel_backoff']['cost'][key]+=1
            with self.subTest(key=key),self.assertRaises(RuntimeError):self.build()
        self.terms=saved
        with self.assertRaises(RuntimeError):
            tx.build(terms=self.terms,pins=self.pins,watermark=False)

    def test_non_watermark_source_model_is_supported_without_fake_canary_work(self):
        cost=self.terms['controller_kernel_backoff']['cost']
        cost['cpu_millis']-=10000;cost['read_bytes']-=16*1024**2
        value=tx.build(terms=self.terms,pins=self.pins,watermark=False)
        self.assertEqual(value['phase_bounds']['canary']['controller_kernel_backoff'],
            value['phase_bounds']['scheduled']['controller_kernel_backoff'])

    def test_prep_is_retained_separately_never_split_into_market(self):
        self.terms['prep_and_matching_native']['cost']['cpu_millis']=1
        with self.assertRaisesRegex(RuntimeError,'PREP_ALREADY_RETAINED'):self.build()

    def test_unknown_unqualified_boolean_and_extra_term_are_refused(self):
        saved=deepcopy(self.terms)
        for field,value in (('cpu_millis',None),('requests',True),('read_bytes',-1)):
            self.terms=deepcopy(saved);self.terms['venue_maximum_native']['cost'][field]=value
            with self.subTest(field=field),self.assertRaises(RuntimeError):self.build()
        self.terms=deepcopy(saved);self.terms['venue_maximum_native']['qualified']=False
        with self.assertRaises(RuntimeError):self.build()
        self.terms=deepcopy(saved);self.terms['extra']=self.terms['venue_maximum_native']
        with self.assertRaises(RuntimeError):self.build()

    def test_recompute_rejects_fake_green_totals_or_phase_bounds(self):
        for section in ('full_price','original_price_floor'):
            value=self.build();value[section]['cpu_millis']=1
            with self.subTest(section=section),self.assertRaises(RuntimeError):
                tx.verify(value,terms=self.terms,pins=self.pins)
        value=self.build();value['phase_bounds']['canary']['controller_kernel_backoff']['cpu_millis']=1
        with self.assertRaises(RuntimeError):tx.verify(value,terms=self.terms,pins=self.pins)

    def test_only_explicit_scheduled_arithmetic_allows_a_manifest_successor(self):
        value=self.build();pins={**self.pins,'manifest_sha256':'c'*64}
        with self.assertRaises(RuntimeError):tx.verify(value,terms=self.terms,pins=pins)
        tx.verify(value,terms=self.terms,pins=pins,allow_manifest_successor=True)
        pins['source_sha256']='d'*64
        with self.assertRaises(RuntimeError):
            tx.verify(value,terms=self.terms,pins=pins,allow_manifest_successor=True)
        self.assertFalse(value['source_authenticated'])

    def test_generated_contract_is_never_an_execution_grant_or_input_mutation(self):
        before=deepcopy((self.terms,self.pins));value=self.build()
        self.assertEqual((self.terms,self.pins),before)
        self.assertFalse(value['may_start_work']);self.assertFalse(value['old_costs_reset'])
        value['pins']['source_sha256']='0'*64
        self.assertEqual((self.terms,self.pins),before)


if __name__=='__main__':unittest.main()
