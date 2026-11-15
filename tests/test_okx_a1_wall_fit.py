"""Tiny generated arithmetic fixtures; not native data or timing evidence."""
from copy import deepcopy
import unittest

from tools.okx_overnight.a1_wall_fit import STAGES, fit


def stages():
    return {name: dict(measurement_sha256='a'*64, measurement_kind='WHOLE_PHYSICAL_PART',
        measured_units=100, remaining_units=100, elapsed_wall_seconds=10, cpu_seconds=10)
        for name in STAGES}


def run(values=None, **kwargs):
    args = dict(now_epoch=1000, deadline_epoch=1400, worker_cpus=2)
    args.update(kwargs)
    return fit(stages() if values is None else values, **args)


class WallFitTests(unittest.TestCase):
    def test_measured_sequential_total_and_no_mutation_or_acceptance(self):
        values = stages(); saved = deepcopy(values); result = run(values)
        self.assertEqual(values, saved)
        self.assertEqual(result['estimated_work_wall_seconds'], 120)
        self.assertEqual(result['available_work_wall_seconds'], 340)
        self.assertEqual(result['blocking_resources'], [])
        self.assertFalse(result['completion_guaranteed'])
        self.assertFalse(result['source_accepted'])
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['runtime_started'])
        self.assertFalse(result['prior_budgets_reset'])

    def test_two_cpu_cap_does_not_halve_single_thread_wall(self):
        one = run(worker_cpus=1); two = run(worker_cpus=2)
        self.assertEqual(one['estimated_work_wall_seconds'], two['estimated_work_wall_seconds'])
        self.assertFalse(two['cpu_cap_divisor_used'])

    def test_cpu_fit_cannot_replace_wall_deadline_fit(self):
        result = run(deadline_epoch=1150)
        self.assertEqual(result['status'], 'WALL_ADMISSION_STOP')
        self.assertEqual(result['blocking_resources'], ['wall_seconds'])
        self.assertEqual(result['estimated_work_wall_seconds'], 120)
        self.assertEqual(result['available_work_wall_seconds'], 90)
        self.assertTrue(result['independent_resource_fit_required'])

    def test_io_wall_time_is_not_replaced_by_cpu(self):
        values = stages(); values['input_verification'].update(elapsed_wall_seconds=100, cpu_seconds=1)
        self.assertEqual(run(values)['estimated_work_wall_seconds'], 300)

    def test_deadline_boundary_or_expiry_stops_without_new_clock(self):
        for deadline in (999, 1000, 1060, 1180):
            with self.subTest(deadline=deadline):
                result = run(deadline_epoch=deadline)
                self.assertEqual(result['status'], 'WALL_ADMISSION_STOP')
                self.assertEqual(result['original_deadline_epoch'], deadline)

    def test_no_omitted_sort_writer_benchmark_or_settlement(self):
        for name in STAGES:
            values = stages(); del values[name]
            with self.subTest(stage=name), self.assertRaises(Exception): run(values)
        values = stages(); values['unknown_stage'] = values['normalization']
        with self.assertRaises(Exception): run(values)

    def test_zero_remaining_is_explicit_not_measurement_absence(self):
        values = stages()
        for item in values.values(): item['remaining_units'] = 0
        result = run(values)
        self.assertEqual(result['estimated_work_wall_seconds'], 0)
        self.assertFalse(result['source_accepted'])
        values['normalization']['elapsed_wall_seconds'] = 0
        with self.assertRaises(Exception): run(values)

    def test_unknown_invalid_or_incomplete_measurements_refused(self):
        cases = [('measurement_sha256', 'A'*64), ('measurement_kind', 'CPU_ONLY'),
            ('measured_units', 0), ('measured_units', True), ('remaining_units', -1),
            ('elapsed_wall_seconds', None), ('elapsed_wall_seconds', float('nan')),
            ('elapsed_wall_seconds', float('inf')), ('cpu_seconds', -1), ('cpu_seconds', True)]
        for key, value in cases:
            values = stages(); values['normalization'][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(Exception): run(values)
        values = stages(); del values['normalization']['elapsed_wall_seconds']
        with self.assertRaises(Exception): run(values)

    def test_profile_or_prior_cpu_debit_cannot_fake_parallelism(self):
        values = stages(); values['normalization']['cpu_seconds'] = 40
        with self.assertRaises(Exception): run(values)

    def test_margin_reserve_and_clock_cannot_be_discounted(self):
        for args in ({'multiplier': 1}, {'reserve_seconds': 59}, {'worker_cpus': True},
                     {'now_epoch': float('nan')}, {'deadline_epoch': float('inf')}):
            with self.subTest(args=args), self.assertRaises(Exception): run(**args)


if __name__ == '__main__': unittest.main()
