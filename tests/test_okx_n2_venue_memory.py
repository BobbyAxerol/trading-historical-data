from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight.night_n2_venue_worker import memory_observation


class MemoryObservationTests(unittest.TestCase):
    def test_missing_kernel_peak_is_unavailable_not_zero_or_crash(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); (root/'memory.current').write_text('100')
            observed = memory_observation(root, 200)
            self.assertIsNone(observed['cgroup_memory_peak_bytes'])
            self.assertEqual(observed['cgroup_memory_peak_status'], 'UNAVAILABLE_NOT_INVENTED')
            self.assertEqual(observed['sampled_cgroup_memory_highwater_bytes'], 200)

    def test_present_kernel_peak_is_reported_exactly(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); (root/'memory.current').write_text('100')
            (root/'memory.peak').write_text('300')
            observed = memory_observation(root)
            self.assertEqual(observed['cgroup_memory_peak_bytes'], 300)
            self.assertEqual(observed['cgroup_memory_peak_status'], 'KERNEL_MEASURED')
            self.assertEqual(observed['sampled_cgroup_memory_highwater_bytes'], 100)


if __name__ == '__main__': unittest.main()
