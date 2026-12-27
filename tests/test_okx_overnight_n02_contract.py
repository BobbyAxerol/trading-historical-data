"""Tiny synthetic invocation fixtures; never real worker/test-slot evidence."""
import copy
import datetime as dt
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import authority as a,n02_contract as c


class N02ContractTests(unittest.TestCase):
    def fixture(self):
        reg=dict(attempt='a1',source_zip_sha256='a'*64,phase_started_epoch=a.ACTIVATED+10,
            deadline_epoch=a.ACTIVATED+10810)
        stamp=lambda n:dt.datetime.fromtimestamp(n,dt.timezone.utc).isoformat().replace('+00:00','Z')
        doc=dict(Id='synthetic',Image=c.IMAGE,RestartCount=0,
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=4*a.GIB,
                MemorySwap=4*a.GIB,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],
                SecurityOpt=['no-new-privileges'],NetworkMode='none',CgroupParent='primus-build.slice'),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=c.bootstrap('a'*64,'a1')),
            State=dict(Running=False,Status='exited',ExitCode=0,OOMKilled=False,Dead=False,Paused=False,
                Restarting=False,Error='',StartedAt=stamp(a.ACTIVATED+20),FinishedAt=stamp(a.ACTIVATED+50)))
        return reg,doc,dict(container_id='synthetic')

    def test_offline_caps_and_same_shared_envelope(self):
        args=c.argv('a'*64,'a1')
        for flag,value in (('--pull','never'),('--restart','no'),('--network','none'),('--cpus','2'),
            ('--memory','4g'),('--memory-swap','4g'),('--pids-limit','128'),('--user','1000:1000'),
            ('--cgroup-parent','primus-build.slice')):
            self.assertEqual(args[args.index(flag)+1],value)
        self.assertIn('--read-only',args);self.assertNotIn('--rm',args)
        self.assertFalse(any('src=/srv/primus/src/' in value for value in args))
        refs={destination:readonly for _,destination,readonly in c.mounts()}
        self.assertTrue(all(refs[name] for name in ('/t1','/s1','/storage','/monitor','/identity.json','/policy.json')))
        self.assertFalse(refs['/a1']);self.assertFalse(refs['/n'])

    def test_bootstrap_frozen_members_and_only_two_generations(self):
        code=c.bootstrap('a'*64,'a2')[3];compile(code,'synthetic-bootstrap','exec')
        self.assertIn('/n/n02-a2-source.zip',code);self.assertIn('4194304',code)
        self.assertIn('len(names)==len(set(names))',code)
        for digest,attempt in [('bad','a1'),('a'*64,'a3'),('G'*64,'a1')]:
            with self.assertRaises(QualificationError):c.bootstrap(digest,attempt)

    def test_slot_cgroup_fd_and_aggregate_limits_all_required(self):
        args=('/primus.slice/primus-build.slice/primus-build-synthetic.service',
            ['/home/bobby/.cache/primus-build/slot.lock'],
            {'cpu.max':'300000 100000','memory.max':str(8*a.GIB)})
        self.assertTrue(c.validate_slot(*args)['normal_build_slot_observed'])
        for changed in [('/',args[1],args[2]),(args[0],[],args[2]),
            (args[0],args[1],dict(args[2],**{'cpu.max':'400000 100000'}))]:
            with self.assertRaises(QualificationError):c.validate_slot(*changed)

    def test_clean_exit_is_not_acceptance_or_publication(self):
        reg,doc,launch=self.fixture();actual=c.terminal(doc,reg,launch)
        self.assertEqual(actual['status'],'A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION')
        self.assertFalse(actual['acceptance_pass']);self.assertFalse(actual['consumer_released'])
        doc['State'].update(Running=True,Status='running')
        self.assertEqual(c.terminal(doc,reg,launch)['status'],'WAIT_ACTUAL_A1_CLEAN_EXIT')

    def test_oom_exit_restart_network_or_security_drift_blocked(self):
        reg,doc,launch=self.fixture()
        for section,key,value in [('State','OOMKilled',True),('State','ExitCode',137),
            ('HostConfig','NetworkMode','bridge'),('HostConfig','CgroupParent',''),
            ('HostConfig','MemorySwap',8*a.GIB),('HostConfig','ReadonlyRootfs',False)]:
            changed=copy.deepcopy(doc);changed[section][key]=value
            with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)
        changed=copy.deepcopy(doc);changed['RestartCount']=1
        with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)

    def test_actual_start_finish_cannot_escape_original_phase_clock(self):
        reg,doc,launch=self.fixture()
        for key,epoch in [('StartedAt',a.ACTIVATED),('FinishedAt',reg['deadline_epoch']+1)]:
            changed=copy.deepcopy(doc);changed['State'][key]=dt.datetime.fromtimestamp(epoch,dt.timezone.utc).isoformat().replace('+00:00','Z')
            with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)


if __name__=='__main__':unittest.main()
