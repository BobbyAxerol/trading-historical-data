"""Generated exact-ID/profile content checks, never actual kernel evidence."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_commissioning_readiness as fixtures
from tests.test_okx_finish_f3_protocol import registration
from tools.okx_overnight import f_finish_f3_runtime as p


class RuntimeTests(unittest.TestCase):
    def fixture(self):
        actual,kernel,args=fixtures.ExecutionEvidenceTests().fixture('none')
        reg=registration();reg['source_zip_sha256']=args['source_zip_sha256']
        reg['host_namespaces']=args['host_namespaces']
        actual['Name']='/'+p.NAME;actual['Config']['Cmd']=p.bootstrap(reg['source_zip_sha256'],'d'*64)
        actual['Config']['Env']=['PYTHONDONTWRITEBYTECODE=1','PYTHONUNBUFFERED=1',
            'OMP_NUM_THREADS=1','OPENBLAS_NUM_THREADS=1','MALLOC_ARENA_MAX=2',
            'TMPDIR=/output/_tmp/fixtures']
        actual['HostConfig']['Tmpfs']={'/tmp':'rw,nosuid,noexec,size=32m'}
        actual['HostConfig']['LogConfig']={'Type':'json-file','Config':{'max-size':'2m','max-file':'2'}}
        actual['Mounts']=[dict(Type='bind',Source=path,Destination=target,RW=writable)
            for target,(path,writable) in p.bindings().items()]
        return actual,kernel,reg,dict(container_id=args['container_id'],registration_pin='d'*64)

    def test_create_only_offline_profile_exact_bootstrap_and_one_private_rw_mount(self):
        argv=p.create_argv('a'*64,'b'*64)
        self.assertEqual(argv[:4],['sudo','-n','docker','create'])
        self.assertEqual(argv[argv.index('--pull')+1],'never');self.assertNotIn('--rm',argv)
        self.assertIn('--read-only',argv);self.assertIn(p.PINNED_IMAGE,argv)
        self.assertEqual(sum(v[1] for v in p.bindings().values()),1)
        self.assertTrue(all(not p.bindings()[key][1] for key in ['/heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]]))
        compile(p.bootstrap('a'*64,'b'*64)[-1],'<frozen F3 bootstrap>','exec')

    def test_content_validation_is_not_actual_execution_or_publication(self):
        actual,kernel,reg,kw=self.fixture();proof=p.check_execution(actual,kernel,reg,**kw)
        for key in ('actual_collection_attested','actual_host_settled','consumer_released','actual_two_user_gate'):
            self.assertFalse(proof[key])

    def test_clean_terminal_is_distinct_from_a_running_default_zero(self):
        actual,kernel,reg,kw=self.fixture()
        with self.assertRaises(QualificationError):p.check_execution(actual,kernel,reg,terminal=True,**kw)
        actual['State']=dict(Status='exited',Running=False,Pid=0,ExitCode=0,Error='',
            OOMKilled=False,Dead=False,Restarting=False,Paused=False,FinishedAt='2026-11-15T16:00:00Z')
        self.assertTrue(p.check_execution(actual,kernel,reg,terminal=True,**kw)['terminal_content_checked'])

    def test_mutable_lease_extra_mount_or_mutable_canonical_not_silently_accepted(self):
        for destination in ('/heavy.lock','/canonical','/source.zip'):
            actual,kernel,reg,kw=self.fixture()
            next(m for m in actual['Mounts'] if m['Destination']==destination)['RW']=True
            with self.subTest(destination=destination),self.assertRaises(QualificationError):
                p.check_execution(actual,kernel,reg,**kw)

    def test_bad_source_name_image_restart_network_tmp_log_or_environment_refuses(self):
        changes=[lambda a:a.update(Name='/other'),lambda a:a.update(Image='latest'),
            lambda a:a.update(RestartCount=1),lambda a:a['HostConfig'].update(NetworkMode='bridge'),
            lambda a:a['HostConfig'].update(Tmpfs={}),lambda a:a['HostConfig'].update(LogConfig={}),
            lambda a:a['Config'].update(Env=[])]
        for change in changes:
            actual,kernel,reg,kw=self.fixture();change(actual)
            with self.assertRaises(QualificationError):p.check_execution(actual,kernel,reg,**kw)

    def test_correct_inspect_without_independent_kernel_evidence_cannot_pass(self):
        actual,kernel,reg,kw=self.fixture()
        for field,value in (('interfaces',['lo','eth0']),('no_new_privileges','0'),('cgroup',{})):
            bad=deepcopy(kernel);bad[field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):p.check_execution(actual,bad,reg,**kw)


if __name__=='__main__':unittest.main()
