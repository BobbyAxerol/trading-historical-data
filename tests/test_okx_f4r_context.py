"""Pure explicit-generation fixtures; no native qualification or runtime IO."""
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4r_context as context
from tools.okx_overnight import f4r_authority as authority
from tools.okx_overnight import f4_production18_protocol as protocol


class Context(unittest.TestCase):
    def test_default_is_legacy_not_implicit_successor(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(context.context());self.assertEqual(context.prefix(),'')

    def test_only_exact_named_stage2_and_fixed_clock(self):
        with patch.dict(os.environ, {context.KEY:context.NAME}):
            value=context.context()
            self.assertEqual(value['stage'],context.CONTROL/'f4-stage-2')
            self.assertEqual(value['origin'],context.CONTROL/'f4-shared/canonical-origin-stage2.json')
            self.assertEqual(value['deadline'],1795143600)
            self.assertEqual(value['worker_token'],authority.WORKER_TOKEN)
            self.assertEqual(value['native_pair'],('native-10-2g','native-11-1g'))
            compile(context.prefix()+'x=1','<explicit-prefix>','exec')
        for name in ('latest','F4R', 'stage3', 'F4R_20261119_STAGE2 '):
            with self.subTest(name=name),self.assertRaises(ValueError):context.selected(name)

    def test_metadata_bootstrap_selects_before_frozen_import_not_checkout(self):
        source=Path('/tmp/generated.zip');pin='a'*64
        command=protocol.system_metadata_bootstrap(source,pin,context_name=context.NAME)
        compile(command,'<metadata>','exec')
        self.assertLess(command.index(context.KEY),command.index('importlib.import_module'))
        self.assertLess(command.index(pin),command.index('importlib.import_module'))
        self.assertNotIn('/srv/primus/src',command)
        with self.assertRaises(Exception):protocol.system_metadata_bootstrap(source,pin,context_name='latest')

    def test_deadline_has_no_json_decimal_boundary(self):
        from collectors.okx.catalog import strict_json
        with patch.dict(os.environ, {context.KEY:context.NAME}):
            value=context.context();raw=json.dumps(dict(first=value['first'],deadline=value['deadline'])).encode()
        parsed=strict_json(raw)
        self.assertIs(type(parsed['first']),int);self.assertIs(type(parsed['deadline']),int)


if __name__=='__main__':unittest.main()
