"""New context and unchanged gates, never a forged DR2 success receipt."""
import ast
from copy import deepcopy
from pathlib import Path
import unittest
from tools.okx_overnight import a1_dr3 as d
from tests.test_okx_a1_dr2 import actual,terminal


class DR3Tests(unittest.TestCase):
    def test_bootstrap_new_entrypoint_without_old_worker_retry(self):
        result=d.bootstrap('a'*64); compile(result[-1],'<dr3>','exec')
        self.assertIn('a1_dr3_entry import inside',result[-1])
        self.assertNotIn('a1_dr2_worker import inside',result[-1])

    def test_caps_and_fixed_deadline_not_increased(self):
        self.assertEqual(d.CAPS['cpu_seconds'],110000)
        self.assertEqual(d.CAPS['temp_bytes'],128*d.GIB)
        self.assertEqual(d.CAPS['output_bytes'],24*d.GIB)
        self.assertEqual(d.DEADLINE,d.previous.DEADLINE)
        self.assertEqual(d.PIPELINE_TEMP_CAP,99*d.GIB)
        self.assertEqual(d.ADDITIONAL_RO_MOUNTS,[(d.previous.RUN,'/dr2',False)])
        self.assertEqual(d.PREP_CPU,360)
        self.assertEqual(d.PREP_READ,256*d.MIB)

    def test_nanosecond_signatures_require_exact_integer_serialization(self):
        import json
        value=1794664447521125598
        self.assertEqual(json.loads(json.dumps({'signature':[2048,30279378,798720,value,value]}))['signature'][-1],value)
        self.assertNotEqual(int(float(value)),value)
        self.assertIn('prestart_signature_fix',d.SOURCE_PACKET.name)

    def test_old_result_not_masquerading_as_new_actual_success(self):
        a=actual(); a['Id']='a'*64
        with self.assertRaises(Exception): d.completed(a,terminal())
        t=terminal(); t['status']=d.WORKER_SUCCESS; t['finished_epoch']=d.DEADLINE-60
        self.assertIsNone(d.completed(a,t))

    def test_partial_or_bad_gap_never_full_acceptance(self):
        a=actual(); a['Id']='a'*64
        for key,value in [('source_rows',27876073),('gap_buckets',1),('expected_intervals_complete',False)]:
            t=terminal(); t['status']=d.WORKER_SUCCESS; t['result']['acceptance'][key]=value
            with self.subTest(key=key),self.assertRaises(Exception): d.completed(a,t)

    def test_new_entrypoint_defers_local_context_until_preparation_limits(self):
        tree=ast.parse(Path(d.SOURCE_ROOT).read_text())
        self.assertFalse(any(isinstance(n,(ast.Import,ast.ImportFrom)) for n in tree.body))
        source=Path('tools/okx_overnight/a1_dr2_control.py').read_text()
        run=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=='run')
        self.assertEqual(run.body[0].value.func.id,'preparation_limits')
        self.assertLess(source.index('prep_profile = preparation_limits()'),source.index('importlib.import_module(context)'))

    def test_reuse_does_not_rewrite_original_s1_or_prefix_semantics(self):
        self.assertEqual(d.SEMANTICS,d.previous.SEMANTICS)
        self.assertEqual(len(d.SEMANTICS),7)
        source=Path('tools/okx_overnight/a1_dr2_worker.py').read_text()
        self.assertIn('d.reuse_projections(activation,guard=guard,charge=charge)',source)
        self.assertIn("source_rows'] == 145113167",source)
        self.assertIn('recovery=recovery',source)


if __name__=='__main__': unittest.main()
