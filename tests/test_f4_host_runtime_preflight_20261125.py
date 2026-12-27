"""Tiny stdlib fixtures; no runtime writes, third-party imports or market IO."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

PATH = Path(__file__).resolve().parents[1]/'tools/check_f4_host_runtime_20261125.py'
SPEC = importlib.util.spec_from_file_location('f4_runtime_preflight', PATH)
preflight = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(preflight)


class HostRuntimePreflight(unittest.TestCase):
    def test_exact_current_interpreter(self):
        preflight.identity(preflight.PYTHON, str(preflight.PREFIX), preflight.VERSION)

    def test_system_interpreter_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'CURRENT_INTERPRETER'):
            preflight.identity('/usr/bin/python3', str(preflight.PREFIX), preflight.VERSION)

    def test_shared_base_binary_does_not_identify_venv(self):
        with self.assertRaisesRegex(RuntimeError, 'CURRENT_INTERPRETER'):
            preflight.identity('/usr/local/bin/python3.12', str(preflight.PREFIX), preflight.VERSION)

    def test_wrong_prefix_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'VENV_PREFIX'):
            preflight.identity(preflight.PYTHON, '/usr', preflight.VERSION)

    def test_wrong_python_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'PYTHON_VERSION'):
            preflight.identity(preflight.PYTHON, str(preflight.PREFIX), (3, 10, 12))

    def test_correct_module_origin(self):
        result = preflight.dependency('pyarrow', '24.0.0', str(preflight.SITE/'pyarrow/__init__.py'))
        self.assertEqual(result['version'], '24.0.0')

    def test_foreign_module_origin_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'IN_READER_VENV'):
            preflight.dependency('pyarrow', '24.0.0', '/usr/lib/python3/dist-packages/pyarrow/__init__.py')

    def test_origin_prefix_spoof_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'IN_READER_VENV'):
            preflight.dependency('pyarrow', '24.0.0', str(preflight.SITE)+'-other/pyarrow/__init__.py')

    def test_origin_traversal_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'IN_READER_VENV'):
            preflight.dependency('pyarrow', '24.0.0', str(preflight.SITE/'../../../../../tmp/pyarrow.py'))

    def test_missing_origin_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'ORIGIN_REQUIRED'):
            preflight.dependency('pyarrow', '24.0.0', None)

    def test_wrong_codec_version_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'DEPENDENCY_VERSION'):
            preflight.dependency('pyarrow', '23.0.0', str(preflight.SITE/'pyarrow/__init__.py'))

    def test_wrong_interpreter_fails_before_any_import(self):
        with patch.object(preflight.sys, 'executable', '/usr/bin/python3'), \
                patch.object(preflight.importlib, 'import_module') as imports:
            with self.assertRaisesRegex(RuntimeError, 'CURRENT_INTERPRETER'):
                preflight.check_runtime()
        imports.assert_not_called()

    def test_missing_dependency_is_not_installed_or_ignored(self):
        with patch.object(preflight, 'identity'), \
                patch.object(preflight.importlib, 'import_module', side_effect=ModuleNotFoundError('pyarrow')):
            with self.assertRaises(ModuleNotFoundError):
                preflight.check_runtime()

    def test_success_is_not_recovery_or_commissioning(self):
        modules = {name: SimpleNamespace(__version__=version,
            __file__=str(preflight.SITE/name/'__init__.py'))
            for name, version in preflight.VERSIONS.items()}
        modules['pyarrow.parquet'] = SimpleNamespace(__file__=str(preflight.SITE/'pyarrow/parquet/__init__.py'))
        with patch.object(preflight, 'identity'), \
                patch.object(preflight.importlib, 'import_module', side_effect=modules.__getitem__), \
                patch.object(preflight, 'codecs') as smoke:
            result = preflight.check_runtime()
        smoke.assert_called_once()
        self.assertEqual(result['status'], 'HOST_RUNTIME_PASS_NOT_ADMISSION')
        for field in ['provider_requests', 'ledger_writes', 'market_starts']:
            self.assertEqual(result[field], 0)
        self.assertFalse(result['recovery_authorized'])
        self.assertFalse(result['updater_commissioned'])


if __name__ == '__main__':
    unittest.main()
