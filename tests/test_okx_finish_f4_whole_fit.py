"""Generated stdlib costing fixtures; not native/host/market qualification."""
from copy import deepcopy
import unittest

from tools.okx_overnight.f_finish_budget import costs
from tools.okx_overnight import f_finish_f4_whole_fit as fit


class WholeFitTests(unittest.TestCase):
    def setUp(self):
        self.pins = {name: str(i)*64 for i, name in enumerate(fit.PINS, 1)}
        self.terms = fit.documented_subset(pins=self.pins)
        self.remaining = costs(cpu_millis=3690000, read_bytes=84490059776-2*1024**3,
            output_bytes=4424990720-128*1024**2, requests=4000,
            response_bytes=16*1024**3)

    def screen(self, **changes):
        args = dict(terms=self.terms, pins=self.pins, scope=deepcopy(fit.SCOPE),
            f4_remaining=self.remaining, whole_remaining=self.remaining,
            daily_remaining=dict(self.remaining,wall_millis=14400000), available_wall_millis=36000000,
            temp_cap_bytes=128*1024**3)
        args.update(changes)
        return fit.screen(**args)

    def complete_generated_terms(self):
        for term in self.terms.values():
            term['cost'] = {key: 0 if value is None else value
                for key, value in term['cost'].items()}
            term['qualified'] = True
            term['evidence_sha256'] = term['evidence_sha256'] or 'a'*64

    def test_documented_subset_is_not_total_or_admission(self):
        result = self.screen()
        self.assertEqual(result['status'], 'STOP_UNPRICED_OR_UNQUALIFIED')
        self.assertEqual(result['priced_subset_with_margin']['cpu_millis'], 1516282)
        self.assertEqual(result['priced_subset_with_margin']['read_bytes'], 42299017004)
        self.assertIn('rfq_64_pages_maximum_native.cpu_millis', result['unknown_cost_fields'])
        self.assertFalse(result['total_cost_known'])
        for key in ('worker_admitted', 'updater_commissioned', 'consumer_released',
                'old_costs_reset', 'inputs_authenticated_by_this_helper'):
            self.assertFalse(result[key])

    def test_only_complete_qualified_generated_terms_can_arithmetically_fit(self):
        self.complete_generated_terms()
        result = self.screen()
        self.assertEqual(result['status'], 'ARITHMETIC_FIT_NOT_ADMISSION')
        self.assertEqual(result['unknown_cost_fields'], [])
        self.assertFalse(result['worker_admitted'])

    def test_zero_does_not_silently_replace_unqualified_unknown(self):
        self.complete_generated_terms()
        self.terms['rfq_64_pages_maximum_native']['qualified'] = False
        result = self.screen()
        self.assertTrue(result['total_cost_known'])
        self.assertEqual(result['status'], 'STOP_UNPRICED_OR_UNQUALIFIED')

    def test_every_remainder_and_shared_day_is_independent(self):
        self.complete_generated_terms()
        for argument, prefix in (('f4_remaining', 'finite_f4'),
                ('whole_remaining', 'whole_f'), ('daily_remaining', 'shared_day')):
            with self.subTest(argument=argument):
                low={**self.remaining,'cpu_millis':1}
                if argument=='daily_remaining':low['wall_millis']=14400000
                result = self.screen(**{argument: low})
                self.assertIn(prefix+'.cpu_millis', result['exceeded_fields'])

    def test_priced_subset_can_already_fail_without_fabricating_total(self):
        result = self.screen(f4_remaining={**self.remaining, 'cpu_millis': 1000000})
        self.assertEqual(result['status'], 'STOP_PRICED_SUBSET_EXCEEDS_CAP')
        self.assertFalse(result['total_cost_known'])

    def test_margin_is_fixed_two_and_applies_to_all_new_terms(self):
        self.complete_generated_terms()
        self.terms['controller_kernel_backoff']['cost'].update(
            cpu_millis=2000000, wall_millis=20000000, requests=2500,
            response_bytes=9*1024**3, output_bytes=3*1024**3,
            temp_peak_bytes=80*1024**3)
        result = self.screen()
        self.assertEqual(result['uncertainty_multiplier'], 2)
        self.assertIn('finite_f4.cpu_millis', result['exceeded_fields'])
        self.assertIn('shared_day.requests', result['exceeded_fields'])
        self.assertIn('whole_f.response_bytes', result['exceeded_fields'])
        self.assertIn('whole_f.output_bytes', result['exceeded_fields'])
        self.assertIn('deadline.wall_millis', result['exceeded_fields'])
        self.assertIn('scratch.temp_peak_bytes', result['exceeded_fields'])

    def test_shared_day_wall_is_checked_even_when_packet_deadline_fits(self):
        self.complete_generated_terms()
        self.terms['controller_kernel_backoff']['cost']['wall_millis']=8000000
        report=self.screen()
        self.assertIn('shared_day.wall_millis',report['exceeded_fields'])
        self.assertNotIn('deadline.wall_millis',report['exceeded_fields'])
        with self.assertRaises(RuntimeError):fit.require_fit(report)

    def test_missing_daily_wall_is_not_an_unlimited_budget(self):
        with self.assertRaisesRegex(RuntimeError,'EXPLICIT_SHARED_DAY_WALL'):
            self.screen(daily_remaining=self.remaining)

    def test_old_full_density_or_shadow_cannot_be_replaced_by_tiny_fixture(self):
        for name in ('old_six_family_metadata', 'full_old_shadow_hash_link',
                'venue_maximum_native'):
            original = deepcopy(self.terms)
            self.terms[name]['cost']['cpu_millis'] = 30000
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                self.screen()
            self.terms = original

    def test_original_read_and_exact_measurement_pins_cannot_shrink(self):
        self.terms['full_old_shadow_hash_link']['cost']['read_bytes'] = 1
        with self.assertRaises(RuntimeError):
            self.screen()
        self.terms = fit.documented_subset(pins=self.pins)
        self.terms['old_six_family_metadata']['evidence_sha256'] = 'a'*64
        with self.assertRaises(RuntimeError):
            self.screen()

    def current_matching_old(self):
        self.complete_generated_terms()
        self.pins['matching_full_density_sha256'] = 'b'*64
        term = self.terms['old_six_family_metadata']
        term['evidence_sha256'] = self.pins['matching_full_density_sha256']
        term['cost'].update(cpu_millis=960000, read_bytes=24*1024**3,
            wall_millis=960000)

    def test_current_matching_old_pin_and_full_bound_keep_original_receipt(self):
        original_pin = self.pins['old_density_sha256']
        self.current_matching_old()
        result = self.screen()
        self.assertEqual(result['status'], 'ARITHMETIC_FIT_NOT_ADMISSION')
        self.assertEqual(result['pins']['old_density_sha256'], original_pin)
        self.assertNotEqual(result['terms']['old_six_family_metadata']['evidence_sha256'],
            original_pin)
        self.assertEqual(result['priced_subset_with_margin']['read_bytes'],
            2*sum(v['cost']['read_bytes'] for v in self.terms.values()))
        self.assertIsNone(fit.require_fit(result))
        self.assertFalse(result['inputs_authenticated_by_this_helper'])
        self.assertFalse(result['worker_admitted'])

    def test_current_matching_pin_cannot_replace_full_cpu_read_or_wall_bound(self):
        self.current_matching_old()
        for field in ('cpu_millis', 'read_bytes', 'wall_millis'):
            saved = deepcopy(self.terms)
            self.terms['old_six_family_metadata']['cost'][field] -= 1
            with self.subTest(field=field), self.assertRaisesRegex(RuntimeError,
                    'CURRENT_MATCHING_OLD_FULL_FORWARD_BOUND'):
                self.screen()
            self.terms = saved

    def test_current_old_requires_exact_matching_pin_and_all_historical_pins(self):
        self.current_matching_old()
        for pins in ({k:v for k,v in self.pins.items()
                if k != 'matching_full_density_sha256'},
                {**self.pins, 'matching_full_density_sha256': 'c'*64},
                {k:v for k,v in self.pins.items() if k != 'old_density_sha256'}):
            with self.subTest(pins=pins), self.assertRaises(RuntimeError):
                self.screen(pins=pins)
        self.terms['full_old_shadow_hash_link']['evidence_sha256'] = 'b'*64
        with self.assertRaisesRegex(RuntimeError, 'ORIGINAL_MEASUREMENT_PIN'):
            self.screen()

    def test_legacy_full_pin_callers_keep_original_bound_without_repin(self):
        self.complete_generated_terms()
        self.pins['matching_full_density_sha256'] = 'b'*64
        result = self.screen()
        self.assertEqual(result['status'], 'ARITHMETIC_FIT_NOT_ADMISSION')
        self.assertEqual(result['terms']['old_six_family_metadata']['evidence_sha256'],
            self.pins['old_density_sha256'])

    def test_host_and_worker_freeze_both_cycles_cannot_be_priced_as_two_scans(self):
        term = self.terms['old_six_family_metadata']['cost']
        self.assertEqual(term['cpu_millis'], 370710)
        self.assertEqual(term['read_bytes'], 4*fit.OLD_READ)
        for field, value in (('cpu_millis', 185355), ('read_bytes', 2*fit.OLD_READ)):
            original = deepcopy(self.terms)
            term = self.terms['old_six_family_metadata']['cost']
            term[field] = value
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                self.screen()
            self.terms = original
    def test_all_pipeline_terms_required_including_scheduled_operations(self):
        for name in fit.REQUIRED:
            terms = deepcopy(self.terms)
            del terms[name]
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                self.screen(terms=terms)

    def test_original_whole_scope_no_selected_or_one_cycle_substitute(self):
        for key, value in (('cycles', 1), ('daily_series', 1), ('core_roles', 1),
                ('rfq_pages_per_cycle', 1), ('installed_environments', 2)):
            scope = deepcopy(fit.SCOPE)
            scope[key] = value
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                self.screen(scope=scope)

    def test_exact_pins_required_and_returned(self):
        result = self.screen()
        self.assertEqual(result['pins'], self.pins)
        for value in ({}, {**self.pins, 'source_sha256': 'unverified'},
                {**self.pins, 'latest': 'a'*64}):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                self.screen(pins=value)

    def test_malformed_numeric_and_qualified_without_evidence_refused(self):
        for value in (True, -1, 1.2, float('nan'), '0'):
            self.terms['controller_kernel_backoff']['cost']['cpu_millis'] = value
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                self.screen()
        self.terms = fit.documented_subset(pins=self.pins)
        self.terms['controller_kernel_backoff']['qualified'] = True
        with self.assertRaises(RuntimeError):
            self.screen()

    def test_ledger_missing_fields_and_boolean_headroom_refused(self):
        for value in ({'cpu_millis': 3690000}, {**self.remaining, 'read_bytes': True}):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                self.screen(f4_remaining=value)

    def test_inputs_are_not_mutated(self):
        before = deepcopy((self.terms, self.pins, self.remaining))
        self.screen()
        self.assertEqual((self.terms, self.pins, self.remaining), before)

    def test_require_fit_recomputes_and_does_not_accept_supplied_green_status(self):
        result = self.screen()
        with self.assertRaises(RuntimeError):
            fit.require_fit(result)
        result['status'] = 'ARITHMETIC_FIT_NOT_ADMISSION'
        result['unknown_cost_fields'] = []
        result['unqualified_terms'] = []
        result['total_cost_known'] = True
        with self.assertRaises(RuntimeError):
            fit.require_fit(result)
        self.complete_generated_terms()
        result = self.screen()
        self.assertIsNone(fit.require_fit(result))
        result['priced_subset_with_margin']['cpu_millis'] = 1
        with self.assertRaises(RuntimeError):
            fit.require_fit(result)

    def test_report_does_not_share_mutable_terms_or_scope(self):
        result = self.screen()
        result['terms']['prep_and_matching_native']['cost']['cpu_millis'] = 1
        result['scope']['nitro_cadences'].append('1H')
        self.assertIsNone(self.terms['prep_and_matching_native']['cost']['cpu_millis'])
        self.assertEqual(fit.SCOPE['nitro_cadences'], ['1m', '1Dutc'])

    def test_report_alias_and_malformed_require_fit(self):
        self.assertIs(fit.report, fit.screen)
        for value in (None, {}, {'schema': fit.SCHEMA},
                {**self.screen(), 'remaining': None}):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                fit.require_fit(value)


if __name__ == '__main__':
    unittest.main()
