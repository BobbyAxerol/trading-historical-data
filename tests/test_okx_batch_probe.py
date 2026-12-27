"""Portable optional telemetry; never weakens mandatory resource gates."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.okx_overnight.batch_probe import memory_snapshot


class MemoryTelemetryTests(unittest.TestCase):
    def test_optional_peak_is_unknown_not_zero(self):
        with tempfile.TemporaryDirectory() as folder:
            report=memory_snapshot(Path(folder),123)
        self.assertIsNone(report['memory_peak_bytes'])
        self.assertEqual(report['memory_sampled_peak_bytes'],123)
        self.assertEqual(report['memory_peak_basis'],'UNAVAILABLE_ON_THIS_KERNEL')

    def test_real_kernel_peak_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            peak=Path(folder)/'memory.peak';peak.write_text('456\n')
            report=memory_snapshot(Path(folder),123)
        self.assertEqual(report['memory_peak_bytes'],456)
        self.assertEqual(report['memory_peak_basis'],'KERNEL_CGROUP_PEAK')

    def test_corrupt_available_peak_does_not_silently_become_unknown(self):
        with tempfile.TemporaryDirectory() as folder:
            peak=Path(folder)/'memory.peak';peak.write_text('corrupt')
            with self.assertRaises(ValueError):memory_snapshot(Path(folder),123)


if __name__=='__main__':unittest.main()
