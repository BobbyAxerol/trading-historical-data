"""Pure generated container facts; no launch, inspection or commissioning."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_commissioning_readiness as fixtures
from tools.okx_overnight import f_finish_f4_profile as p

SOURCE=p.CONTROL+'/f4-canary-v1/source.zip'


class ProfileTests(unittest.TestCase):
    def fixture(self,mode='canary'):
        document,kernel,expected=fixtures.ExecutionEvidenceTests().fixture(p.profile(mode).network)
        mounts=p.mount_map(SOURCE)
        document['Mounts']=[dict(Type='bind',Destination=k,Source=v[0],RW=v[1]) for k,v in mounts.items()]
        expected.pop('expected_mounts');expected.pop('profile')
        return document,kernel,dict(expected,mode=mode,source=SOURCE)

    def test_create_only_pinned_readonly_dropped_caps_no_pull_or_environment_install(self):
        command=['-I','-S','-B','-c','frozen generated fixture']
        argv=p.create_argv(mode='canary',name='primus-hmd-okx-f4-test-1',source=SOURCE,command=command)
        self.assertEqual(argv[:4],['sudo','-n','docker','create'])
        self.assertEqual(argv[argv.index('--pull')+1],'never')
        self.assertIn('--read-only',argv);self.assertNotIn('--rm',argv)
        self.assertEqual(argv[-len(command)-1:], [p.PINNED_IMAGE,*command])
        self.assertFalse(any('docker.sock' in v or 'pip install' in v for v in argv))
        mounts=[argv[i+1] for i,v in enumerate(argv) if v=='--mount']
        self.assertEqual(sum(not v.endswith(',readonly') for v in mounts),1)
        self.assertIn('dst=/output',mounts[-1]);self.assertIn(p.CONTROL,mounts[-1])

    def test_offline_fixtures_and_live_canary_scheduled_share_fixed_limits(self):
        for mode in p.MODES:
            document,kernel,args=self.fixture(mode)
            result=p.check_execution(document,kernel,**args)
            self.assertFalse(result['commissioned']);self.assertFalse(result['actual_collection_attested'])
            self.assertFalse(result['actual_scheduled_cycle_attested']);self.assertFalse(result['timer_enabled'])
            self.assertEqual(p.profile(mode).memory_bytes,2*p.GIB)

    def test_unknown_mode_arbitrary_container_name_or_unbounded_command_refuse(self):
        for changed in (dict(mode='native'),dict(name='portal-other'),dict(command=[]),
                dict(command=['x'*120001]),dict(command=['\x00'])):
            args=dict(mode='fixtures',name='primus-hmd-okx-f4-test',source=SOURCE,command=['-I'])
            args.update(changed)
            with self.subTest(changed=str(changed)[:80]),self.assertRaises(QualificationError):p.create_argv(**args)

    def test_root_home_symlink_spelling_escape_or_mount_option_injection_refuse(self):
        for source in ('/source.zip',p.CONTROL+'/f4-one/../source.zip',
                p.CONTROL+'/f4-one//source.zip',p.CONTROL+'/f4-one,a/source.zip',
                '/home/bobby/source.zip',p.CONTROL+'/other/source.zip'):
            with self.subTest(source=source),self.assertRaises(QualificationError):p.mount_map(source)

    def test_actual_clean_terminal_content_still_never_commissions(self):
        document,kernel,args=self.fixture('scheduled')
        document['State']=dict(Status='exited',Running=False,ExitCode=0,Pid=0,OOMKilled=False,
            Dead=False,Restarting=False,Paused=False,Error='',FinishedAt='2026-11-15T14:30:00.123Z')
        result=p.check_execution(document,kernel,terminal=True,**args)
        self.assertTrue(result['terminal_content_checked']);self.assertFalse(result['commissioned'])
        self.assertFalse(result['shared_daily_ledger_checked'])

    def test_running_zero_exit_default_and_every_unsafe_terminal_field_refuse(self):
        document,kernel,args=self.fixture()
        good=dict(Status='exited',Running=False,ExitCode=0,Pid=0,OOMKilled=False,Dead=False,
            Restarting=False,Paused=False,Error='',FinishedAt='2026-11-15T14:30:00Z')
        for key,bad in dict(Status='running',Running=True,ExitCode=True,Pid=1,OOMKilled=True,
                Dead=True,Restarting=True,Paused=True,Error='failure',FinishedAt='0001-01-01T00:00:00Z').items():
            copy=deepcopy(document);copy['State']=dict(good,**{key:bad})
            with self.subTest(key=key),self.assertRaises(QualificationError):
                p.check_execution(copy,kernel,terminal=True,**args)

    def test_wrong_image_live_network_or_extra_writable_canonical_reject(self):
        for change in ('image','network','rw'):
            document,kernel,args=self.fixture()
            if change=='image':document['Image']='python:latest'
            elif change=='network':document['HostConfig']['NetworkMode']='host'
            else:document['Mounts'][1]['RW']=True
            with self.subTest(change=change),self.assertRaises(QualificationError):p.check_execution(document,kernel,**args)


if __name__=='__main__':unittest.main()
