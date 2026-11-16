"""Twelve tiny N3 F3-context/interface fixtures; no original-data IO."""
import json
from pathlib import Path
import unittest
from tools.okx_overnight import f_finish_f3n_protocol as p
from tools.okx_overnight import f_finish_f3n_runtime as runtime
from tools.okx_overnight import f_finish_f3n_worker as worker
from tools.okx_overnight import f_finish_f3n_codecs as codecs
from tools.okx_overnight import f_finish_f3n_artifact as artifact
from tools.okx_overnight import f_finish_f3n_admission as admission
from tools.okx_overnight.f_finish_f3n_receipt import parse

class NewF3ContextTests(unittest.TestCase):
    def test_remaining_cpu_includes_all_prep(self):
        self.assertEqual(500+p.CAPS['worker_cpu_seconds']+p.CAPS['finalization_cpu_seconds']+500,26500)

    def test_fixed_ten_vietnam_clock(self):
        self.assertEqual(p.DEADLINE,1794884400)

    def test_new_physical_namespace(self):
        self.assertIn('20261117-N3-v1/f3n-stage-1',str(runtime.RUN))
        self.assertNotIn('20261115-F-v1/f3-stage-1',str(runtime.RUN))

    def test_real_offline_wheelhouse(self):
        self.assertEqual(str(runtime.WHEELHOUSE),'/srv/primus/historical-market-data/releases/okx-core30/20261109T055910Z/wheelhouse')

    def test_private_bootstrap_precedes_worker_import(self):
        code=runtime.bootstrap('a'*64,'b'*64)[-1]
        self.assertLess(code.index('install();'),code.index('import inside_safe'))
        compile(code,'<bootstrap>','exec')

    def test_no_new_image_or_network(self):
        argv=runtime.create_argv('a'*64,'b'*64)
        self.assertEqual(argv[:4],['sudo','-n','docker','create'])
        self.assertEqual(argv[argv.index('--pull')+1],'never')
        self.assertEqual(argv[argv.index('--network')+1],'none')
        self.assertIn(runtime.PINNED_IMAGE,argv)

    def test_only_exact_two_private_codec_wheels(self):
        self.assertEqual(len(codecs.PINS),2)
        self.assertEqual(str(codecs.TARGET),'/output/native-deps')
        self.assertTrue(all(len(pin)==64 for pin in codecs.PINS.values()))
        raw=Path(codecs.__file__).read_text()
        self.assertIn("'--no-index','--no-deps'",raw)
        self.assertIn('user_environment_changed=False',raw)

    def test_fresh_native_exec_binds_private_codecs(self):
        raw=worker.native_argv('a'*64,'/output/new.whl','b'*64)[-1]
        self.assertIn('/output/native-deps',raw)
        self.assertIn('f_finish_f3n_worker',raw)
        compile(raw,'<native>','exec')

    def test_native_sampler_uses_owned_generation(self):
        raw=Path(worker.__file__).read_text()
        self.assertIn('f_finish_owned_child_v2 import sample',raw)
        self.assertNotIn('live_child_reads(process.pid',raw)
        self.assertIn('DECODE_RESERVE+2*GIB',raw)

    def test_builder_is_finite_owned_child(self):
        raw=Path(artifact.__file__).read_text()
        self.assertIn('cost=owned.child(',raw)
        self.assertNotIn('cost=package.child(',raw)

    def test_actual_success_predecessor_is_explicit(self):
        self.assertEqual(admission.MANIFEST,'039919a1356361afd2924b790bb93dab082014653f481d74dff6b5ee18ee6db4')
        raw=Path(admission.__file__).read_text()
        self.assertIn('N3_F2_ACTUAL_BOTH_USERS_RELEASE_PASS',raw)
        self.assertNotIn('F2_RELEASE_ACTUAL_BOTH_USERS_PASS',raw)
        compact=b'{"b":2,"a":1}'
        self.assertEqual(admission.canonical_proposal(compact),b'{\n  "a": 1,\n  "b": 2\n}\n')

    def test_user_receipt_preserves_actual_terminal(self):
        body=json.dumps(dict(status='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL'))
        raw=('Running as unit: x.service\n'+body+'\nFinished with result: success\n'
             'Main processes terminated with: code=exited/status=0\nCPU time consumed: 1s\n').encode()
        self.assertEqual(parse(raw,unit='x.service')['status'],'ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL')
        with self.assertRaises(ValueError):parse(raw,unit='wrong.service')

if __name__=='__main__':unittest.main()
