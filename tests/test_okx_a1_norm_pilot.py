"""Tiny finite-envelope tests; not actual container or resource acceptance."""
import unittest
from pathlib import Path
import tempfile
from tools.okx_overnight import a1_norm_pilot as p


class NormPilotTests(unittest.TestCase):
    def test_exact_named_new_entrypoint_and_pin(self):
        result=p.bootstrap('a'*64)
        self.assertEqual(result[:3],['-I','-B','-c'])
        self.assertIn('a1_norm_pilot import inside',result[-1])
        self.assertIn('a'*64,result[-1]); compile(result[-1],'<bootstrap>','exec')
        self.assertNotIn('a1_dr2_worker import inside',result[-1])

    def test_wrong_pin_refused(self):
        for value in ('','a'*63,'z'*64):
            with self.assertRaises(ValueError): p.bootstrap(value)

    def test_fixed_finite_new_grant_not_reset(self):
        self.assertEqual(p.DEADLINE-p.STARTED,2400)
        self.assertEqual(p.CAPS['cpu_seconds'],600)
        self.assertEqual(p.PREP_CPU+p.CONTROL_CPU,360)
        self.assertEqual(p.CAPS['read_bytes'],1024**3)
        self.assertNotIn('a1_dr2',p.SOURCE_ROOT)

    def test_authentication_receives_original_bytes_not_parsed_json(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name); (root/'a.json').write_bytes(b'{"ok":true}\n')
            self.assertEqual(p.receipt_bytes(root,['a.json']),{'a.json':b'{"ok":true}\n'})


if __name__=='__main__': unittest.main()
