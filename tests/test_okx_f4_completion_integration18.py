"""Small source-harness models only; never invokes Docker or runtime IO."""
import hashlib
from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight import f4_completion_integration18 as harness


class HarnessTests(unittest.TestCase):
    def test_revision_paths_never_overwrite_original_success(self):
        self.assertEqual(harness.folder_for('initial'), harness.ROOT)
        self.assertEqual(harness.folder_for('rfq-split-r1'), harness.ROOT/'rfq-cost-split-r1')
        for value in ('retry', '../canary', 'scheduled', True):
            with self.assertRaises(AssertionError):harness.folder_for(value)

    def test_original_path_needs_no_relabelled_prior_receipt(self):
        self.assertIsNone(harness.prior_for('initial'))

    def test_regular_physical_bounded_source_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).resolve()/'source';path.write_bytes(b'abc')
            self.assertEqual(harness.read(path, 3), b'abc')
            with self.assertRaises(AssertionError):harness.read(path, 2)
            alias = path.parent/'alias';alias.symlink_to(path)
            with self.assertRaises(AssertionError):harness.read(alias)

    def test_bootstrap_has_exact_pin_and_bounded_safe_zip_before_import(self):
        pin = hashlib.sha256(b'generated-source').hexdigest()
        body = harness.bootstrap(pin, dict(deadline_epoch=harness.DEADLINE))
        compile(body, '<generated-bootstrap>', 'exec')
        self.assertIn(pin, body)
        self.assertLess(body.index('len(names)==len(set(names))'), body.index('z.extractall'))
        self.assertLess(body.index('4194304'), body.index('z.extractall'))
        self.assertNotIn('/canonical', body)


if __name__ == '__main__':unittest.main()
