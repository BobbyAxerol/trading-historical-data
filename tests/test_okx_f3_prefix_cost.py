"""Tiny stdlib planning fixtures; no native imports or market payload."""
import unittest

from tools.okx_overnight.f3_prefix_cost import GIB, clock_fit, prefix_work, remaining


class PrefixCostTests(unittest.TestCase):
    def estimate(self, **changes):
        args=dict(day_index_bytes=[9*1024**2]*30,population_scale=360,
            charged_cpu_seconds=212,charged_read_bytes=40*GIB,
            policy_cpu_seconds=8,payload_cpu_seconds=25,
            first_day_payload_bytes=540294525,two_day_payload_bytes=907417313)
        args.update(changes)
        return remaining(**args)

    def test_exact_daily_prefix_and_adjacent_held_arithmetic(self):
        value=prefix_work([9*1024**2]*30)
        self.assertEqual(value['selection_calls'],151)
        self.assertEqual(value['selection_day_index_read_bytes'],(5*sum(range(1,31))+29+2)*9*1024**2)
        self.assertEqual(value['metadata_reserve_bytes'],40*GIB)
        self.assertFalse(value['inventory_authenticated_by_this_helper'])

    def test_prefix_work_cannot_use_original_constant64_premise(self):
        value=self.estimate()
        self.assertGreater(value['policy_work_scale'],360)
        self.assertEqual(value['policy_work_scale'],value['prefix_work_scale'])
        self.assertEqual(value['uncertainty_factor'],2)
        self.assertFalse(value['consumer_released'])

    def test_population_growth_not_replaced_by_cheaper_prefix(self):
        self.assertEqual(self.estimate(population_scale=1000)['policy_work_scale'],1000)

    def test_original_hashes_and_decode_debit_remain_in_read_cost(self):
        value=self.estimate()
        self.assertEqual(value['worker_total_read_estimate'],40*GIB+2*(40*GIB+24*907417313))

    def test_invalid_truncated_or_oversized_inventory_is_rejected(self):
        for sizes in ([1]*29,[1]*31,[0]*30,[True]*30,[18*1024**2]*30):
            with self.subTest(sizes=sizes[:2]),self.assertRaises(ValueError):prefix_work(sizes)

    def test_unmeasured_or_invalid_pilot_is_rejected(self):
        for changes in (dict(policy_cpu_seconds=0),dict(payload_cpu_seconds=float('nan')),
                        dict(charged_read_bytes=0),dict(population_scale=True),
                        dict(two_day_payload_bytes=1)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):self.estimate(**changes)

    def test_old_fixed_window_is_not_renewed_to_fit(self):
        result=clock_fit(now=10000,worker_end=19800,phase_end=27000,
            remaining_cpu=11237,wall_cpu_ratio=1.2926018755773143)
        self.assertEqual(result['status'],'DOES_NOT_FIT_FIXED_CLOCK')
        self.assertFalse(result['worker_fit']);self.assertFalse(result['clocks_renewed'])

    def test_finalization_is_reserved_separately(self):
        result=clock_fit(now=100,worker_end=10000,phase_end=11000,
            remaining_cpu=5000,wall_cpu_ratio=1)
        self.assertTrue(result['worker_fit']);self.assertFalse(result['phase_fit'])

    def test_room_in_both_fixed_clocks_is_only_estimate_not_authority(self):
        result=clock_fit(now=100,worker_end=20000,phase_end=28000,
            remaining_cpu=11237,wall_cpu_ratio=1.2926018755773143)
        self.assertEqual(result['status'],'FIT_ESTIMATE_ONLY_NOT_ADMISSION')
        self.assertEqual(result['finalization_wall_reserve'],6300)

    def test_invalid_clock_or_optimistic_ratio_is_rejected(self):
        for changes in (dict(now=float('inf')),dict(wall_cpu_ratio=.5),dict(phase_end=5)):
            args=dict(now=100,worker_end=20000,phase_end=28000,remaining_cpu=100,wall_cpu_ratio=1)
            args.update(changes)
            with self.subTest(changes=changes),self.assertRaises(ValueError):clock_fit(**args)


if __name__=='__main__':unittest.main()
