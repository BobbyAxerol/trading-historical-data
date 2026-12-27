"""Small generated host-contract tests; no container, network or runtime writes."""
import ast
import copy
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4night_create_recovery as r
from tools.okx_overnight import f4r_context as c, f4bootstrap_night as policy


class CreateRecoveryTests(unittest.TestCase):
    def failed(self):
        result=dict(status='STOP_RETAINED',error_type='AssertionError',
            host_syscall_rchar_delta=33835692,
            charged_upper=dict(read_bytes=32*1024**2,cpu_millis=10000),
            host_cgroup_cpu_microseconds=2358681)
        return result,dict(action='create',**copy.deepcopy(result))

    def test_exact_original_failure_is_not_promoted_to_pass(self):
        result,stop=self.failed();r.validate_failed(result,stop)
        self.assertEqual(result['status'],'STOP_RETAINED')

    def test_wrong_failure_or_relabel_is_rejected(self):
        for key,value in [('status','PASS'),('error_type','TimeoutError'),
                ('host_syscall_rchar_delta',32*1024**2),('host_cgroup_cpu_microseconds',0)]:
            with self.subTest(key=key):
                result,stop=self.failed();result[key]=value
                with self.assertRaises(Exception):r.validate_failed(result,stop)

    def test_stop_must_match_failed_result_not_only_status(self):
        result,stop=self.failed();stop['extra']='injected'
        with self.assertRaisesRegex(Exception,'STOP_RESULT_JOIN'):r.validate_failed(result,stop)

    def test_adapters_only_replace_the_single_local_proof_import(self):
        repo=Path(__file__).resolve().parents[1]
        for original,adapter,name in (
            ('f4_production18_control','f4night_prepare_adapter','prepare'),
            ('f4fit_renewal','f4night_renewal_adapter','run')):
            with self.subTest(adapter=adapter):
                original_tree=ast.parse((repo/'tools/okx_overnight'/f'{original}.py').read_text())
                adapted_tree=ast.parse((repo/'tools/okx_overnight'/f'{adapter}.py').read_text())
                first=next(n for n in original_tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
                second=next(n for n in adapted_tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
                changes=0
                for node in ast.walk(second):
                    if isinstance(node,ast.ImportFrom) and node.module=='tools.okx_overnight.f4night_create_recovery':
                        self.assertEqual([(n.name,n.asname) for n in node.names],[('require_pass',None)])
                        node.module='tools.okx_overnight.f4_m5_precreate';changes+=1
                self.assertEqual(changes,1)
                self.assertEqual(ast.dump(first,include_attributes=False),ast.dump(second,include_attributes=False))
                top_imports=[n for n in adapted_tree.body if isinstance(n,ast.ImportFrom)]
                self.assertEqual([(n.module,[x.name for x in n.names]) for n in top_imports],
                    [('tools.okx_overnight.'+original,['*'])])
                self.assertTrue(all(isinstance(n,(ast.Expr,ast.ImportFrom,ast.FunctionDef)) for n in adapted_tree.body))

    def test_new_allowance_fits_same_financial_holds(self):
        before=policy.plan()['full_upper_total']
        total={k:before[k]+r.CAPS[k] for k in before}
        self.assertEqual(total,dict(cpu_millis=15840000,read_bytes=259845521408,
            output_bytes=6803161088))
        self.assertTrue(all(total[k]<=policy.PRICING_PREP[k] for k in total))
        self.assertEqual(r.NEXT,('renewal_config','renewal','whole_fit_prepare'))
        self.assertNotIn('create',r.NEXT)
        self.assertNotIn('native_a',r.NEXT)
        self.assertLess(r.END,policy.PREP_END)

    def test_explicit_context_only(self):
        with patch.dict(os.environ,{c.KEY:''}):
            with self.assertRaisesRegex(Exception,'EXACT_NIGHT_CONTEXT'):r.root()
        with patch.dict(os.environ,{c.KEY:c.BOOTSTRAP_NIGHT_NAME}):
            self.assertEqual(r.root().name,policy.ROOT_NAME)

    def test_reads_are_bounded(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'data';path.write_bytes(b'0123456789')
            self.assertEqual(r.read(path,10),b'0123456789')
            with self.assertRaisesRegex(Exception,'BOUNDED_FILE'):r.read(path,9)

    def test_wrong_worker_pin_fails_before_any_docker_request(self):
        with patch.object(r,'root',return_value=Path('/not/a/runtime')),\
                patch.object(r.subprocess,'check_output') as docker:
            with self.assertRaisesRegex(Exception,'ONE_EXACT_EXISTING_CONTAINER'):r.inspected('0'*64)
            docker.assert_not_called()

    def test_new_proof_never_creates_original_terminal_or_runs_create(self):
        tree=ast.parse(Path(r.__file__).read_text())
        written=[]
        for node in ast.walk(tree):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=='exclusive_json':
                written.append(ast.unparse(node.args[0]))
        self.assertTrue(all('precreate-rewindow' not in target for target in written))
        self.assertFalse(any(isinstance(node,ast.Constant) and node.value in ('docker create','docker start')
            for node in ast.walk(tree)))


if __name__=='__main__':unittest.main()
