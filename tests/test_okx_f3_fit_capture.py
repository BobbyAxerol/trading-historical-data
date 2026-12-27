"""Tiny stdlib-only fixtures; no native reader, runtime data or launcher."""
import copy
import hashlib
import json
import unittest

from tools.okx_overnight.f3_fit_capture import GIB, recorded_remaining_fit


class FitCaptureTests(unittest.TestCase):
    def setUp(self):
        self.inputs = dict(charged_cpu_seconds=269.9, charged_read_bytes=40 * GIB,
            policy_cpu_seconds=10.0, first_day_members=700, payload_cpu_seconds=25.0,
            first_day_payload_bytes=540294525, two_day_payload_bytes=907417313,
            day_index_bytes=[8 * 1024**2] * 30, late_selection_cpu_seconds=5.76)
        self.limits = dict(worker_cpu_seconds=13500, worker_read_bytes=224 * GIB,
            finalization_cpu_seconds=9000, finalization_read_bytes=128 * GIB)
        self.records = {}
        self.calls = []

    def persist(self, name, raw):
        self.assertNotIn(name, self.records)
        self.assertLessEqual(len(raw), 8192)
        self.records[name] = raw

    def evaluate(self, **inputs):
        self.assertIn('fit-inputs.json', self.records)
        self.calls.append(inputs)
        return self.calls

    def run_fit(self, **changes):
        args = dict(evaluate=self.evaluate, persist=self.persist,
            registration_sha256='a' * 64, actual_inputs=self.inputs, limits=self.limits)
        args.update(changes)
        return recorded_remaining_fit(**args)

    def test_inputs_are_recorded_before_evaluation(self):
        self.run_fit()
        self.assertEqual(json.loads(self.records['fit-inputs.json'])['actual_inputs'], self.inputs)

    def test_success_return_value_is_not_relabelled(self):
        self.assertIs(self.run_fit(), self.calls)
        self.assertEqual(set(self.records), {'fit-inputs.json'})

    def test_original_refusal_and_all_inputs_survive(self):
        original = ValueError('F3_WHOLE_REMAINING_NATIVE_PIPELINE_DOES_NOT_FIT')
        def refuse(**_):
            raise original
        with self.assertRaises(ValueError) as caught:
            self.run_fit(evaluate=refuse)
        self.assertIs(caught.exception, original)
        failure = json.loads(self.records['fit-refusal.json'])
        self.assertEqual(failure['inputs_sha256'],
            hashlib.sha256(self.records['fit-inputs.json']).hexdigest())
        self.assertEqual(failure['reason'], str(original))
        self.assertFalse(failure['consumer_released'])

    def test_failed_initial_persistence_prevents_evaluation(self):
        def refuse_write(*_):
            raise OSError('full')
        with self.assertRaises(OSError):
            self.run_fit(persist=refuse_write)
        self.assertEqual(self.calls, [])

    def test_secondary_write_failure_does_not_mask_original(self):
        original = RuntimeError('original fit failure')
        def write(name, raw):
            if name == 'fit-refusal.json':
                raise OSError('secondary write failure')
            self.persist(name, raw)
        def refuse(**_):
            raise original
        with self.assertRaises(RuntimeError) as caught:
            self.run_fit(evaluate=refuse, persist=write)
        self.assertIs(caught.exception, original)
        self.assertEqual(set(self.records), {'fit-inputs.json'})

    def test_input_mutation_does_not_change_caller_or_receipt(self):
        before = copy.deepcopy(self.inputs)
        def mutate(**values):
            values['day_index_bytes'][0] = 1
        self.run_fit(evaluate=mutate)
        self.assertEqual(self.inputs, before)
        self.assertEqual(json.loads(self.records['fit-inputs.json'])['actual_inputs'], before)

    def test_limits_and_registration_remain_exact_evidence_not_new_grant(self):
        self.run_fit()
        document = json.loads(self.records['fit-inputs.json'])
        self.assertEqual(document['limits'], self.limits)
        self.assertEqual(document['registration_sha256'], 'a' * 64)
        self.assertFalse(document['consumer_released'])
        self.assertIn('NOT_QUALIFICATION_OR_AUTHORITY', document['status'])

    def test_invalid_binding_is_refused_before_any_write(self):
        for pin in ('a' * 63, 'G' * 64, 1, None):
            with self.subTest(pin=pin), self.assertRaises(ValueError):
                self.run_fit(registration_sha256=pin)
        self.assertEqual(self.records, {})

    def test_arbitrary_context_or_missing_input_is_refused(self):
        for values in ({**self.inputs, 'secret': 'not permitted'},
                       {k: v for k, v in self.inputs.items() if k != 'policy_cpu_seconds'}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                self.run_fit(actual_inputs=values)
        self.assertEqual(self.records, {})

    def test_nonfinite_or_boolean_cpu_is_refused(self):
        for value in (float('nan'), float('inf'), -1, True, 0):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.run_fit(actual_inputs={**self.inputs, 'policy_cpu_seconds': value})
        self.assertEqual(self.records, {})

    def test_invalid_read_or_population_is_refused(self):
        for changes in (dict(charged_read_bytes=0), dict(charged_read_bytes=True),
                        dict(first_day_members=0), dict(first_day_members=8193)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.run_fit(actual_inputs={**self.inputs, **changes})

    def test_original_payload_sizes_cannot_be_omitted_or_fabricated_as_zero(self):
        for changes in (dict(first_day_payload_bytes=0), dict(two_day_payload_bytes=1),
                        dict(first_day_payload_bytes=True)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.run_fit(actual_inputs={**self.inputs, **changes})

    def test_all_thirty_prefix_sizes_are_required(self):
        for sizes in ([1] * 29, [0] * 30, [18 * 1024**2] * 30):
            with self.subTest(sizes=sizes[:2]), self.assertRaises(ValueError):
                self.run_fit(actual_inputs={**self.inputs, 'day_index_bytes': sizes})

    def test_unknown_or_nonpositive_limit_is_refused(self):
        for limits in ({**self.limits, 'extra': 1},
                       {**self.limits, 'worker_cpu_seconds': True},
                       {**self.limits, 'worker_read_bytes': 0}):
            with self.subTest(limits=limits), self.assertRaises(ValueError):
                self.run_fit(limits=limits)
        self.assertEqual(self.records, {})

    def test_long_failure_remains_bounded(self):
        def refuse(**_):
            raise ValueError('x' * 10000)
        with self.assertRaises(ValueError):
            self.run_fit(evaluate=refuse)
        self.assertEqual(len(json.loads(self.records['fit-refusal.json'])['reason']), 1000)

    def test_interrupt_is_preserved_not_converted_to_success(self):
        def interrupt(**_):
            raise KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.run_fit(evaluate=interrupt)
        self.assertEqual(json.loads(self.records['fit-refusal.json'])['error_type'], 'KeyboardInterrupt')


if __name__ == '__main__':
    unittest.main()
