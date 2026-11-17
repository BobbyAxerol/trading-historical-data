"""Pure optional-kernel-counter fixtures; not a native resource attestation."""
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.f_finish_f4_preflight import optional_peak


class OptionalPeakTests(unittest.TestCase):
    def test_absent_counter_is_not_an_invented_peak_or_zero(self):
        with tempfile.TemporaryDirectory() as root:
            self.assertEqual(optional_peak(root), (None, 'UNAVAILABLE_NOT_INVENTED'))

    def test_actual_nonnegative_counter_is_measured_not_process_rss(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'memory.peak';path.write_text('123456\n')
            self.assertEqual(optional_peak(root), (123456, 'MEASURED'))
            path.write_text('-1\n')
            with self.assertRaises(QualificationError):optional_peak(root)


if __name__ == '__main__':unittest.main()
