"""Pure source/security/argv fixtures; never create a slice, unit or Docker."""
import copy
import datetime as dt
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import authority as a,n03_contract as c
from tests import test_okx_overnight_n03_probe as fixture


class N03ContractTests(unittest.TestCase):
    def fixture(self):
        reg=dict(attempt='a1',source_zip_sha256='a'*64,phase_started_epoch=a.ACTIVATED+10,deadline_epoch=a.ACTIVATED+1810)
        stamp=lambda n:dt.datetime.fromtimestamp(n,dt.timezone.utc).isoformat().replace('+00:00','Z')
        doc=dict(Id='synthetic',Image=c.IMAGE,RestartCount=0,
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=1000000000,Memory=2*a.GIB,MemorySwap=2*a.GIB,
                PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],SecurityOpt=['no-new-privileges'],NetworkMode='none',CgroupParent=c.SLICE),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=c.bootstrap('a'*64,'a1')),
            Mounts=[dict(Type='bind',Source=str(src),Destination=dst,RW=not ro) for src,dst,ro in c.mounts()],
            State=dict(Running=False,Status='exited',ExitCode=0,OOMKilled=False,Dead=False,Paused=False,Restarting=False,
                Error='',StartedAt=stamp(a.ACTIVATED+20),FinishedAt=stamp(a.ACTIVATED+50)))
        return reg,doc,dict(container_id='synthetic')

    def test_runtime_slice_is_project_child_only_and_parent_limits_unchanged(self):
        commands=c.slice_commands();self.assertIn('--runtime',commands[0]);self.assertIn(c.SLICE,commands[0])
        self.assertNotIn('primus-build.slice',commands[0]);self.assertFalse(any('/etc/' in arg for cmd in commands for arg in cmd))
        c.validate_slice(c.CGROUP,{'cpu.max':'100000 100000','memory.max':str(2*a.GIB),'memory.swap.max':'0','pids.max':'128'},
            {'cpu.max':'300000 100000','memory.max':str(8*a.GIB)})
        with self.assertRaises(QualificationError):c.validate_slice('/',{}, {})

    def test_same_common_physical_mount_and_finite_offline_caps(self):
        args=c.argv('a'*64,'a1')
        for flag,value in (('--pull','never'),('--cpus','1'),('--memory','2g'),('--memory-swap','2g'),
            ('--pids-limit','128'),('--network','none'),('--cgroup-parent',c.SLICE)):
            self.assertEqual(args[args.index(flag)+1],value)
        self.assertNotIn('--rm',args);self.assertIn('--read-only',args)
        mounted=c.mounts();self.assertIn((c.PHYSICAL,str(a.RUNTIME),False),mounted)
        self.assertFalse(any(str(a.REPO) in str(source) or 'docker.sock' in str(source) or '/home/' in str(source) for source,_,_ in mounted))
        self.assertIn((c.Path('/sys/fs/cgroup'+c.CGROUP),'/phase-cgroup',True),mounted)

    def test_bootstrap_hash_asset_expansion_and_two_start_limit(self):
        code=c.bootstrap('a'*64,'a2')[3];compile(code,'frozen-source-fixture','exec')
        self.assertIn('n03-a2-source.zip',code);self.assertIn('4194304',code);self.assertIn('len(names)==len(set(names))',code)
        for pin,attempt in [('latest','a1'),('a'*64,'a3')]:
            with self.assertRaises(QualificationError):c.bootstrap(pin,attempt)

    def probe(self,**changes):
        params=fixture.N03ProbeTests().config();params.update(changes);body=b'# synthetic inline source only\n'
        with patch('tools.okx_overnight.n03_probe.time.time',return_value=a.ACTIVATED+100):
            return c.native_probe_argv(params,body,source_sha256=hashlib.sha256(body).hexdigest(),
                attempt='a1',gid=1001,groups=[996,1001],wall_seconds=120)

    def test_native_real_user_own_env_and_same_aggregate_slice_without_install(self):
        args=self.probe()
        for value in ('--uid=1001','--gid=1001','--property=Slice='+c.SLICE,'--property=NoNewPrivileges=yes',
            '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=','--property=PrivateNetwork=yes',
            '--property=ReadOnlyPaths=/home/thanhvuong/pool_alpha',
            '--property=ReadWritePaths='+str(a.RUNTIME/'storage'),'--property=SupplementaryGroups=996 1001'):
            self.assertIn(value,args)
        self.assertIn('/home/thanhvuong/pool_alpha/.venv/bin/python',args)
        self.assertNotIn('pip',args);self.assertNotIn('--uid=0',args)
        code=args[args.index('-c')+1];self.assertTrue(code.startswith("import os;os.chdir('/home/thanhvuong/pool_alpha')"))

    def test_probe_group_pin_and_missing_reader_role_do_not_get_fallback(self):
        params=fixture.N03ProbeTests().config();body=b'# fixture'
        for groups in ([1001],[1001,996],[True,996,1001]):
            with self.assertRaises(QualificationError):
                c.native_probe_argv(params,body,source_sha256=hashlib.sha256(body).hexdigest(),
                    attempt='a1',gid=1001,groups=groups,wall_seconds=120)

    def test_clean_exit_requires_further_publication_and_user_receipts(self):
        reg,doc,launch=self.fixture();self.assertFalse(c.terminal(doc,reg,launch)['complete'])
        doc['State'].update(Running=True,Status='running')
        self.assertEqual(c.terminal(doc,reg,launch)['status'],'WAIT_ACTUAL_N03_TERMINAL_NOT_PUBLICATION_PROOF')

    def test_oom_restart_security_scope_and_clock_drift_stop(self):
        reg,doc,launch=self.fixture()
        for section,key,value in [('State','OOMKilled',True),('State','ExitCode',137),
            ('HostConfig','CgroupParent','primus-build.slice'),('HostConfig','NetworkMode','bridge'),
            ('HostConfig','MemorySwap',4*a.GIB),('Config','User','0:0')]:
            changed=copy.deepcopy(doc);changed[section][key]=value
            with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)
        changed=copy.deepcopy(doc);changed['Mounts'].append(dict(Type='bind',Source='/var/run/docker.sock',Destination='/socket',RW=True))
        with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)
        changed=copy.deepcopy(doc);changed['State']['FinishedAt']=dt.datetime.fromtimestamp(reg['deadline_epoch']+1,dt.timezone.utc).isoformat()
        with self.assertRaises(QualificationError):c.terminal(changed,reg,launch)


if __name__=='__main__':unittest.main()
