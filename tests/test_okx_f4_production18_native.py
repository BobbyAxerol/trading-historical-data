"""Tiny source-harness models only: no runtime, Docker, native or provider IO."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4_production18_native as native


class NativeHarnessTests(unittest.TestCase):
    def test_fixed_current_authority_and_first_profile(self):
        self.assertEqual(native.ROOT, native.approved.ROOT)
        self.assertEqual(native.TOKEN, native.approved.TOKEN)
        self.assertEqual(native.DEADLINE, native.night.DEADLINE)
        self.assertLess(native.DEADLINE, native.amendment.DEADLINE)
        self.assertEqual(native.folder_for(1, 2), native.ROOT/'native-1-2g')
        self.assertEqual(native.folder_for(4,1),native.ROOT/'native-4-1g')
        self.assertEqual(native.folder_for(5,2),native.ROOT/'native-5-2g')
        self.assertEqual(native.folder_for(6,2),native.ROOT/'native-6-2g')
        self.assertEqual(native.folder_for(7,1),native.ROOT/'native-7-1g')
        for attempt, memory in ((0, 2), (4, 2), (5,1), (6,1), (7,2), (8,1), (True, 2), (1, 1), (2, True), (2, 3)):
            with self.subTest(attempt=attempt, memory=memory), self.assertRaises(AssertionError):
                native.folder_for(attempt, memory)

    def test_inventory_includes_imported_case_and_inherited_methods_exact_ids(self):
        files = {'tests/base.py':b'import unittest\nclass Base(unittest.TestCase):\n def test_a(self): pass\n',
            'tests/child.py':b'from tests.base import Base as Imported\nclass Child(Imported):\n def test_b(self): pass\n'}
        ids = native.selector_ids(files, ['tests.child'])
        self.assertEqual(ids, ['tests.child.Child.test_a', 'tests.child.Child.test_b', 'tests.base.Base.test_a'])
        self.assertEqual(native.selector_ids(files, ['tests.child.Child.test_a']), ['tests.child.Child.test_a'])

    def test_dynamic_or_unresolved_inventory_refuses_before_native_start(self):
        with self.assertRaises(AssertionError):
            native.selector_ids({'tests/x.py':b'def load_tests(*args): pass\n'}, ['tests.x'])
        with self.assertRaises(AssertionError):
            native.selector_ids({'tests/x.py':b'import unittest\n'}, ['tests.x.Missing'])

    def test_bootstrap_verifies_safe_frozen_bytes_before_import(self):
        pin = hashlib.sha256(b'generated').hexdigest()
        text = native.bootstrap(pin, dict(deadline_epoch=native.DEADLINE))
        compile(text, '<frozen-bootstrap>', 'exec')
        self.assertLess(text.index(pin), text.index('z.extractall'))
        self.assertLess(text.index('4194304'), text.index('z.extractall'))
        self.assertLess(text.index('len(names)==len(set(names))'), text.index('z.extractall'))
        self.assertNotIn('/canonical', text)

    def test_physical_bounded_source_read_refuses_alias(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).resolve()/'source'; path.write_bytes(b'abc')
            self.assertEqual(native.read(path, 3), b'abc')
            with self.assertRaises(AssertionError): native.read(path, 2)
            alias = path.parent/'alias'; alias.symlink_to(path)
            with self.assertRaises(AssertionError): native.read(alias)

    def test_failed_first_profile_allows_explicit_technical_2g_correction_not_1g(self):
        with tempfile.TemporaryDirectory() as name,patch.object(native,'ROOT',Path(name).resolve()):
            first=native.folder_for(1,2);first.mkdir()
            (first/'native-start-intent.json').write_bytes(b'{}')
            (first/'result.json').write_text(json.dumps(dict(status='STOP_RETAINED',failure=dict(type='fixture'))))
            self.assertIsNone(native.prior(2,2))
            with self.assertRaisesRegex(AssertionError,'REQUIRES_ACTUAL'):native.prior(2,1)
            corrected=native.folder_for(2,2);corrected.mkdir()
            (corrected/'native-start-intent.json').write_bytes(b'{}')
            (corrected/'result.json').write_text(json.dumps(dict(status='PASS',failure=None,
                report=dict(status='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'))))
            self.assertEqual(native.prior(3,1),corrected)
            with patch.object(native.count,'maximum',return_value=3),self.assertRaises(AssertionError):
                native.prior(3,2)
            with patch.object(native.count,'maximum',return_value=4):
                self.assertIsNone(native.prior(3,2))


if __name__ == '__main__': unittest.main()
