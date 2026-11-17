"""F3Y least-writable offline-cache and installed-gate regression fixtures."""
import inspect,json,os,subprocess,tempfile,unittest
from pathlib import Path
from tools.okx_overnight import f3y_certify as c,f3y_lock_native as n,f3y_host as h
class CertificationTests(unittest.TestCase):
    def test_offline_check_never_changes_project_or_uses_shared_cache(self):
        argv=n.command('bobby','/home/bobby/pool_alpha/.venv/bin/python')
        for flag in ('--check','--offline','--no-cache','--no-build','--no-python-downloads','--python'):
            self.assertIn(flag,argv)
        self.assertNotIn('--no-index',argv)
        self.assertNotIn('sync',argv);self.assertNotIn('install',argv)
    def test_lock_writable_path_is_only_bounded_private_tmpfs(self):
        argv=c.lock_argv('bobby',b'pass',dict(groups=[27,1000]))
        self.assertIn('--property=TemporaryFileSystem=/tmp/f3y_uv:rw,nosuid,nodev,size=64M,mode=1777',argv)
        self.assertIn('--property=ProtectHome=read-only',argv)
        self.assertFalse(any(v.startswith('--property=ReadWritePaths=') for v in argv))
    def test_new_probe_is_same_causal_reader_with_lower_finite_cpu_wall(self):
        self.assertEqual(c.p.CPU_CAP,200);self.assertEqual(c.p.WALL_CAP,600)
        self.assertEqual(c.p.READ_CAP,16*h.GIB)
        self.assertEqual(c.p.DEADLINE,c.b.DEADLINE)
        self.assertIn('F3Y-v1/certification-1',str(c.p.PRIVATE))
    def test_exact_three_existing_environments_only(self):
        self.assertEqual(c.ENVS,(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')))
    def test_failed_uv_output_printed_before_finite_exit(self):
        source=inspect.getsource(n.main)
        self.assertLess(source.index('print(json.dumps'),source.index('raise SystemExit'))
        self.assertIn('stderr_base64',source);self.assertIn('same_inventory',source)

class ActualOfflineUvFixture(unittest.TestCase):
    def test_registry_lock_is_checked_without_network_cache_or_project_mutation(self):
        # Fixture metadata only, not a real user's project or dependency payload.
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            project='[project]\nname="f3y-fixture"\nversion="0.1.0"\nrequires-python=">=3.12"\ndependencies=["fixture-registry-dep==1.0"]\n'
            lock='version=1\nrevision=3\nrequires-python=">=3.12"\n[[package]]\nname="f3y-fixture"\nversion="0.1.0"\nsource={virtual="."}\ndependencies=[{name="fixture-registry-dep"}]\n[package.metadata]\nrequires-dist=[{name="fixture-registry-dep",specifier="==1.0"}]\n[[package]]\nname="fixture-registry-dep"\nversion="1.0"\nsource={registry="https://pypi.org/simple"}\n'
            (root/'pyproject.toml').write_text(project);(root/'uv.lock').write_text(lock)
            argv=n.command('bobby','/home/bobby/pool_alpha/.venv/bin/python');argv[-1]=str(root)
            result=subprocess.run(argv,capture_output=True,timeout=15,env=dict(os.environ,UV_CACHE_DIR=str(root/'forbidden-cache')))
            self.assertEqual(result.returncode,0,result.stderr.decode())
            self.assertEqual((root/'pyproject.toml').read_text(),project);self.assertEqual((root/'uv.lock').read_text(),lock)
            self.assertFalse((root/'forbidden-cache').exists())
