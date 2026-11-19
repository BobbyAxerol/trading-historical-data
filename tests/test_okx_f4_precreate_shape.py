"""Pure production-name/argv joins; never Docker/ledger/market execution."""
import unittest
from pathlib import Path
from unittest.mock import patch
from tools.okx_overnight import f4_production18_runtime as r,f4r_context as c


class PrecreateShape(unittest.TestCase):
    def test_each_explicit_generation_uses_existing_strict_name_validator(self):
        cases=[(None,'f4-stage-1')]+[(dict(name=name),'f4-stage-3' if name in c.M4_CONTEXTS
            else 'f4-stage-2') for name in (c.NAME,c.RM_NAME,*c.FULL_CONTEXTS)]
        for context,stage in cases:
            with self.subTest(context=context),patch.object(r,'CONTEXT',context),\
                    patch.object(r,'STAGE',r.CONTROL/stage):
                config=dict(source_path=str(r.CONTROL/stage/'source.zip'),source_zip_sha256='a'*64)
                for mode in ('canary','scheduled'):
                    argv=r.precreate_shape(config,mode)
                    self.assertEqual(argv[:4],['sudo','-n','docker','create'])
                    self.assertEqual(argv[argv.index('--name')+1],r.container_name(mode))
                    self.assertEqual(argv[argv.index('--pull')+1],'never')
                    self.assertIn('--read-only',argv)

    def test_actual_failed_name_remains_rejected_not_allowlisted(self):
        with self.assertRaisesRegex(ValueError,'EXACT_BOUNDED_FROZEN_COMMAND'):
            r.profile.create_argv(mode='canary',name='primus-hmd-okx-f4m4-stage3-canary',
                source=str(r.CONTROL/'f4-stage-3/source.zip'),command=['-I'])

    def test_invalid_shape_refuses_before_folder_or_dual_ledger(self):
        with patch.object(r,'precreate_shape',side_effect=ValueError('shape')),\
                patch.object(r.dual,'CommissionLedger') as ledger,\
                patch.object(Path,'mkdir') as mkdir,self.assertRaisesRegex(ValueError,'shape'):
            r.register_cycle('canary',{},None,None,None)
        ledger.assert_not_called();mkdir.assert_not_called()

    def test_real_bad_name_refuses_before_any_folder_or_ledger_even_with_valid_command(self):
        config=dict(source_path=str(r.CONTROL/'f4-stage-3/source.zip'),source_zip_sha256='a'*64)
        with patch.object(r,'container_name',return_value='primus-hmd-okx-f4m4-stage3-canary'),\
                patch.object(r.dual,'CommissionLedger') as ledger,\
                patch.object(Path,'mkdir') as mkdir,self.assertRaisesRegex(ValueError,'EXACT_BOUNDED'):
            r.register_cycle('canary',config,None,None,None)
        ledger.assert_not_called();mkdir.assert_not_called()

    def test_unknown_mode_never_gets_a_container_identity(self):
        for mode in ('fixtures','venue','other'):
            with self.subTest(mode=mode),self.assertRaises(ValueError):r.container_name(mode)
