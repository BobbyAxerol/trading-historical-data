"""Tiny source/command parity fixtures; not actual user/kernel qualification."""
import ast
from copy import deepcopy
import hashlib
import inspect
from pathlib import Path
import unittest

from tools.okx_overnight import f_finish_f2_probe as old,f_finish_f2m_probe as probe
from tests.test_okx_finish_f2_probe import params,facts

ROOT=Path(__file__).resolve().parents[1]
ORIGINAL_SHA='ef8ff1204e81bae568dc7951ec36b357fea170eda5de1cddb84b309e61f94f23'


class F2MProbeTests(unittest.TestCase):
    def test_original_frozen_probe_byte_identical(self):
        self.assertEqual(hashlib.sha256(Path(old.__file__).read_bytes()).hexdigest(),ORIGINAL_SHA)

    def test_new_private_target_is_exact_generation_not_original(self):
        self.assertEqual(probe.PRIVATE,probe.STORAGE.parent/
            'state/okx_historical/phase_f_finish/20261116-F2-M-v1/worker-1/control/worker-registration.json')
        self.assertNotEqual(probe.PRIVATE,old.PRIVATE)

    def test_only_explicit_context_and_provenance_differ(self):
        source=Path(probe.__file__).read_text()
        normalized=source.replace('Additive stdlib-only real-user F2-M probe;',
            'Frozen stdlib-only real-user F2 probe;').replace(str(probe.PRIVATE.relative_to(probe.STORAGE.parent)),
            str(old.PRIVATE.relative_to(old.STORAGE.parent))).replace(
            '        private_state_probe_path=str(PRIVATE),\n','')
        self.assertEqual(normalized,Path(old.__file__).read_text())
        tree=ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node,ast.Import):
                self.assertFalse(any(n.name.startswith(('tools.','collectors.')) for n in node.names))
            if isinstance(node,ast.ImportFrom):
                self.assertFalse((node.module or '').startswith(('tools.','collectors.')))

    def test_config_and_security_contract_unchanged(self):
        for mode in ('shadow','post'):
            value=params();value['mode']=mode
            self.assertEqual(probe.config(value,now=1000000),old.config(value,now=1000000))
            observed=facts(value)
            self.assertEqual(probe.security(value,**deepcopy(observed)),old.security(value,**observed))
        value=params();value['extra']=True
        with self.assertRaises(ValueError):probe.config(value,now=1000000)

    def test_new_source_command_uses_same_caps_and_owns_exact_pin(self):
        raw=Path(probe.__file__).read_bytes();pin=hashlib.sha256(raw).hexdigest()
        command=probe.native_argv(params(),raw,source_sha256=pin,now=1000000)
        for expected in ('--property=CPUQuota=100%','--property=MemoryMax=2G',
            '--property=PrivateNetwork=yes','--property=Restart=no'):
            self.assertIn(expected,command)
        code=command[command.index('-c')+1]
        self.assertIn(str(probe.PRIVATE.relative_to(probe.STORAGE.parent)),code)
        compile(code,'<F2M frozen user probe>','exec')
        with self.assertRaises(ValueError):
            probe.native_argv(params(),Path(old.__file__).read_bytes(),source_sha256=pin,now=1000000)

    def test_new_controller_publication_and_stage_are_wired(self):
        folder=ROOT/'tools/okx_overnight'
        control=(folder/'f_finish_f2m_control.py').read_text()
        self.assertIn('f_finish_f2m_probe as probe',control)
        self.assertIn("runtime.RUN/'source/tools/okx_overnight/f_finish_f2m_probe.py'",control)
        self.assertIn("reg['source_sha256']['tools/okx_overnight/f_finish_f2m_probe.py']",control)
        self.assertIn("value['private_state_probe_path']==str(probe.PRIVATE)",control)
        self.assertIn('f_finish_f2m_probe as probe',(folder/'f_finish_f2m_publish.py').read_text())
        self.assertIn('tests.test_okx_finish_f2m_probe',(folder/'f_finish_f2m_stage.py').read_text())

    def test_exact_probe_path_is_in_durable_user_report(self):
        source=inspect.getsource(probe.run)
        self.assertIn("with PRIVATE.open('rb')",source)
        self.assertIn('private_state_probe_path=str(PRIVATE)',source)
        self.assertIn('F2_PROBE_PRIVATE_DENIAL_NOT_MISSING',source)


if __name__=='__main__':unittest.main()
