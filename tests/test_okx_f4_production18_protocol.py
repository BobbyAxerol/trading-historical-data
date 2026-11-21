"""Stdlib-only protocol/actual system interpreter checks; no original IO."""
import ast
import json
from pathlib import Path
import subprocess
import sys
import unittest

from tools.okx_overnight import f4_production18_protocol as p


class ProtocolTests(unittest.TestCase):
    def test_large_inventory_transport_roundtrips_without_exec_argument_overflow(self):
        import hashlib,tempfile,zipfile
        # Actual generated decoder, harmless child/fake inside(), no Docker
        # or original source/runtime IO; retain all generated execution IDs.
        params={'expected_test_ids':['tests.generated.Retained.test_'+str(i)+'x'*80 for i in range(2000)]}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);target=root/'expanded';archive=root/'source.zip'
            with zipfile.ZipFile(archive,'w') as zipped:
                for name in ('tools/__init__.py','tools/okx_overnight/__init__.py'):
                    zipped.writestr(name,'')
                zipped.writestr('tools/okx_overnight/f4_production18_native.py',
                    'import json\ndef inside(pin,params):\n print(json.dumps(params,sort_keys=True));return 0\n')
            pin=hashlib.sha256(archive.read_bytes()).hexdigest()
            code=p.native_bootstrap(pin,params)
            code=code.replace('Path("/source.zip")','Path('+repr(str(archive))+')')
            code=code.replace('"/tmp/source"',repr(str(target)))
            self.assertLess(len(code.encode())+1,64*1024)
            run=subprocess.run([sys.executable,'-I','-B','-c',code],capture_output=True,
                text=True,timeout=10,check=True)
            self.assertEqual(json.loads(run.stdout),params)

    def test_parameter_document_over_cap_refuses_before_exec(self):
        with self.assertRaisesRegex(AssertionError,'PARAMETER_DOCUMENT_CAP'):
            p.native_bootstrap('a'*64,{'oversize':'x'*(1024**2)})

    def test_renderers_match_qualified_previous_exact_bytes(self):
        from tools.okx_overnight import f4_production18_native as n
        from tools.okx_overnight import f4_production18_runtime as r
        self.assertEqual(n.bootstrap('a'*64,{'generated':True}),p.native_bootstrap('a'*64,{'generated':True}))
        self.assertEqual(r.frozen_bootstrap('a'*64,'generated','b'*64),
            p.frozen_bootstrap('a'*64,'generated','b'*64))
        ast.parse(p.native_bootstrap('a'*64,{}))
        ast.parse(p.frozen_bootstrap('a'*64,'generated','b'*64)[-1])

    def test_same_protocol_validators_do_not_relax_producer_gates(self):
        from tools.okx_overnight import f4_production18_ongoing as o
        self.assertEqual(p.COMPLETION_RESERVE,o.COMPLETION_RESERVE)
        self.assertEqual(p.ROOT_FINALIZATION_RESERVE,o.ROOT_FINALIZATION_RESERVE)
        for invalid in ({},{'schema':p.CONFIG_SCHEMA}):
            with self.subTest(invalid=invalid),self.assertRaises(ValueError):p.checked_config(invalid)
            with self.subTest(invalid=invalid),self.assertRaises(ValueError):o.checked_config(invalid)

    def test_valid_root_config_and_frontier_with_strict_unmodified_work_limits(self):
        limits=p.daily.costs(cpu_millis=100000,read_bytes=1024**3,
            output_bytes=4*p.MIB,wall_millis=240000)
        body={key:'a'*64 for key in ('source_zip_sha256','accepted_control_sha256',
            'commissioning_certificate_sha256','activation_binding','scope_sha256',
            'growth_baseline_sha256','manifest_sha256')}
        body.update(schema=p.CONFIG_SCHEMA,work_limits={mode:dict(limits) for mode in p.n2_services.MODES})
        self.assertIs(p.checked_config(body),body)
        chain=dict(schema=p.FRONTIER_SCHEMA,initial_manifest_sha256='a'*64,
            current_manifest_sha256='a'*64,previous_cycle=None,publication_sha256=None,
            settlement_sha256=None,certificate_sha256='a'*64)
        self.assertIs(p.checked_frontier(chain,body),chain)
        chain['current_manifest_sha256']='b'*64
        with self.assertRaisesRegex(ValueError,'FIRST_ROOT_FRONTIER'):p.checked_frontier(chain,body)

    def test_profile_renderer_has_no_arbitrary_parent_escape(self):
        with self.assertRaises(ValueError):p.native_profile_paths('/generated',finite_name='../other')

    def test_both_explicit_m4_contexts_keep_system_metadata_import_proof(self):
        for name in ('F4COMPLETE_20261119_STAGE3_BRIDGE','F4COMPLETE_20261119_STAGE3_BRIDGE_CORRECTED'):
            code=p.system_metadata_bootstrap('/generated/source.zip','a'*64,context_name=name)
            ast.parse(code);self.assertIn(repr(name),code)
            self.assertIn('FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING',code)
        with self.assertRaises(ValueError):p.system_metadata_bootstrap('/generated/source.zip','a'*64,context_name='latest')

    def test_complete_root_import_closure_without_producer(self):
        repo=Path(__file__).resolve().parents[1]
        script=('import sys,resource,importlib,json;'
            'resource.setrlimit(resource.RLIMIT_CPU,(5,6));'
            'resource.setrlimit(resource.RLIMIT_AS,(268435456,268435456));'
            f'sys.path.insert(0,{str(repo)!r});'
            'names=("f4_production18_protocol","f4_production18_install",'
            '"f_finish_f4_user_host","f_finish_f4_publish","f_finish_f4_schedule",'
            '"f_finish_f4_worker","f_finish_f4_host_cycle","f_finish_f4_ongoing_worker",'
            '"f4_production18_bounds");'
            '[importlib.import_module("tools.okx_overnight."+n) for n in names];'
            'forbidden=("pandas","pyarrow","duckdb","tomllib",'
            '"tools.okx_overnight.f_finish_f2_control",'
            '"tools.okx_overnight.f4_production18_native",'
            '"tools.okx_overnight.f4_production18_control",'
            '"tools.okx_overnight.f4_production18_runtime",'
            '"tools.okx_overnight.f4_production18_ongoing");'
            'assert not any(n in sys.modules for n in forbidden);'
            'print(json.dumps(dict(imports=len(names),native_imports=False,version=list(sys.version_info[:2]))))')
        run=subprocess.run([sys.executable,'-I','-B','-c',script],capture_output=True,
            text=True,timeout=10,check=True)
        value=json.loads(run.stdout)
        self.assertEqual(value,dict(imports=9,native_imports=False,version=list(sys.version_info[:2])))


if __name__=='__main__':unittest.main()
