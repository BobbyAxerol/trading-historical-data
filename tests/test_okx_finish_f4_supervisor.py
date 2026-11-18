"""Generated lifecycle fixtures. No actual Docker/systemd/kernel attestation."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tests import test_okx_commissioning_readiness as kernel_fixtures
from tools.okx_overnight import f_finish_budget as f,f_finish_f4_supervisor as s

CID='a'*64
TOKEN='b'*64
ACTIVATION='c'*64
NAME='primus-hmd-okx-f4-generated-1'


def facts(status='running',**changes):
    state=dict(Status=status,Running=status=='running',Pid=100 if status=='running' else 0,
        ExitCode=0,Paused=False,Restarting=False,OOMKilled=False,Dead=False,Error='',
        FinishedAt='2026-11-15T17:30:00Z')
    state.update(changes)
    return dict(Id=CID,Image=s.profile.PINNED_IMAGE,RestartCount=0,State=state)


class SupervisorTests(unittest.TestCase):
    def test_initial_hash_once_then_metadata_witness_refuses_even_same_bytes_replacement(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'source.zip';path.write_bytes(b'generated frozen source')
            pin=hashlib.sha256(path.read_bytes()).hexdigest()
            with patch.object(s,'sha',wraps=s.sha) as hashed:
                identity=s.pin_identity(path,pin)
                for _ in range(100):s.check_identity(path,identity)
                self.assertEqual(hashed.call_count,1)
            replacement=path.with_suffix('.replacement');replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            with self.assertRaisesRegex(ValueError,'IDENTITY_DRIFT'):s.check_identity(path,identity)

    def test_bad_initial_hash_or_in_place_change_never_refreshes_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'registration.json';path.write_bytes(b'generated')
            with self.assertRaises(ValueError):s.pin_identity(path,'a'*64)
            identity=s.pin_identity(path,hashlib.sha256(path.read_bytes()).hexdigest())
            path.write_bytes(b'generated-new')
            with self.assertRaises(ValueError):s.check_identity(path,identity)

    def test_running_default_zero_is_not_terminal_and_created_never_means_started(self):
        self.assertEqual(s.state(facts(),cid=CID),'RUNNING_NOT_TERMINAL')
        self.assertEqual(s.state(facts('created'),cid=CID),'CREATED_NOT_STARTED')
        self.assertEqual(s.state(facts('exited'),cid=CID),'EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT')

    def test_every_unsafe_actual_state_or_identity_refuses_without_retry(self):
        for change in (dict(OOMKilled=True),dict(ExitCode=137,Status='exited',Running=False,Pid=0),
                dict(Running=False,Pid=100),dict(Paused=True),dict(Dead=True),dict(Restarting=True),
                dict(Error='failed'),dict(Pid=True),dict(ExitCode=True),dict(Status='removed',Running=False,Pid=0)):
            with self.subTest(change=change),self.assertRaises(QualificationError):s.state(facts(**change),cid=CID)
        for change in (dict(Id='d'*64),dict(Image='latest'),dict(RestartCount=1)):
            bad=facts();bad.update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):s.state(bad,cid=CID)

    def test_transient_observation_repolls_same_handle_not_restart(self):
        slept=[];calls=[]
        def inspect(cid):
            calls.append(cid)
            if len(calls)==1:raise subprocess.TimeoutExpired('generated inspect',20)
            return facts()
        with patch.object(s.c2,'inspect',side_effect=inspect):
            result=s.inspect_same(CID,guard=lambda:None,sleep=slept.append)
        self.assertEqual(result['Id'],CID);self.assertEqual(calls,[CID,CID]);self.assertEqual(slept,[2])

    def test_exhausted_observation_stays_unknown_never_fabricates_terminal(self):
        with patch.object(s.c2,'inspect',side_effect=subprocess.CalledProcessError(1,'generated')) as inspect:
            with self.assertRaisesRegex(RuntimeError,'UNKNOWN_NO_RESTART'):
                s.inspect_same(CID,guard=lambda:None,sleep=lambda n:None)
            self.assertEqual(inspect.call_args_list,[unittest.mock.call(CID)]*3)

    def test_cpu_upper_bound_preserves_missing_final_counter_and_real_overrun(self):
        self.assertEqual(s.cpu_bound(None,started=100,now=112.1),14)
        self.assertEqual(s.cpu_bound(dict(cpu_seconds=5000,observed_epoch=110),started=100,now=112.1),5004)
        with self.assertRaises(QualificationError):s.cpu_bound(dict(cpu_seconds=1,observed_epoch=120),started=100,now=112)

    def test_lease_requires_exact_original_pending_f4_worker_and_source(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            now=(f.ACTIVATED+10)*1000;f.create(db,binding=ACTIVATION,now_ms=now)
            f.reserve(db,binding=ACTIVATION,token=TOKEN,stage='F4',kind='WORKER',source_sha='d'*64,
                budget=f.costs(cpu_millis=1000000),now_ms=now)
            self.assertEqual(s.lease(db,activation=ACTIVATION,token=TOKEN,source_pin='d'*64,now_ms=now)['cpu_millis'],1000000)
            with self.assertRaises(QualificationError):s.lease(db,activation=ACTIVATION,token=TOKEN,source_pin='e'*64,now_ms=now)
            f.settle(db,binding=ACTIVATION,token=TOKEN,actual=f.costs(cpu_millis=1000000),outcome='PASS',now_ms=now)
            with self.assertRaises(QualificationError):s.lease(db,activation=ACTIVATION,token=TOKEN,source_pin='d'*64,now_ms=now)

    def test_deadline_watchdog_is_only_exact_cid_with_image_command_and_no_rm(self):
        now=f.ACTIVATED+100
        argv=s.watchdog_argv(cid=CID,command=['-I','-c','generated'],source_pin='d'*64,name=NAME,deadline=now+600,now=now)
        code=argv[-1]
        self.assertEqual(argv[:3],['sudo','-n','systemd-run'])
        self.assertIn('--on-active=540s',argv);self.assertIn('--property=PrivateNetwork=yes',argv)
        self.assertIn(CID,code);self.assertIn(s.profile.PINNED_IMAGE,code);self.assertIn('"stop"',code)
        self.assertNotIn('"rm"',code);self.assertNotIn('docker ps',code)
        self.assertIn('--property=RuntimeMaxSec=75',argv)
        for changed in (dict(name='portal-other'),dict(deadline=f.DEADLINE+1),
                dict(command=['\x00']),dict(command=['x'*32769]),dict(deadline=now+80)):
            args=dict(cid=CID,command=['-I'],source_pin='d'*64,name=NAME,deadline=now+600,now=now);args.update(changed)
            with self.subTest(changed=str(changed)[:60]),self.assertRaises(QualificationError):s.watchdog_argv(**args)


class WatchdogModelTests(unittest.TestCase):
    def fixture(self,*,existing=False,timer_change=None,service_change=None,file_uid=0):
        self.now=f.ACTIVATED+100;self.deadline=self.now+600
        timer=NAME+'-deadline.timer';service=NAME+'-deadline.service'
        tp=dict(LoadState='loaded',ActiveState='active',SubState='waiting',Unit=service,
            Transient='yes',TimersMonotonic='GENERATED_ON_ACTIVE_540S',
            FragmentPath='/run/systemd/transient/'+timer)
        sp=dict(LoadState='loaded',ActiveState='inactive',User='root',Group='bobby',
            Slice='primus-build.slice',CPUQuotaPerSecUSec='250ms',MemoryMax=str(128*1024**2),
            MemorySwapMax='0',TasksMax='32',NoNewPrivileges='yes',PrivateNetwork='yes',
            ProtectSystem='strict',ProtectHome='yes',Restart='no',Transient='yes',
            FragmentPath='/run/systemd/transient/'+service)
        tp.update(timer_change or {});sp.update(service_change or {})
        self.commands=[];lookups=0;now=self.now
        def output(argv,**kwargs):
            nonlocal lookups
            self.commands.append(argv);lookups+=1
            value=dict(LoadState='loaded' if existing else 'not-found') if lookups==1 else tp if argv[4]==timer else sp
            return ''.join(k+'='+v+'\n' for k,v in value.items())
        class Fragment:
            def __init__(self,name):self.name=name
            def __truediv__(self,name):return Fragment(self.name+'/'+name)
            def __str__(self):return self.name
            def resolve(self):return self
            def is_symlink(self):return False
            def stat(self):return SimpleNamespace(st_mode=0o100644,st_uid=file_uid,st_size=1024,st_mtime=now)
        self.argv=s.watchdog_argv(cid=CID,command=['-I'],source_pin='d'*64,name=NAME,deadline=self.deadline,now=self.now)
        self.stack=[patch.object(s.subprocess,'check_output',side_effect=output),
            patch.object(s.subprocess,'run',return_value=subprocess.CompletedProcess(self.argv,0)),
            patch.object(s,'Path',Fragment),patch.object(s,'sha',return_value='f'*64)]

    def install(self):
        from contextlib import ExitStack
        with ExitStack() as stack:
            for patcher in self.stack:stack.enter_context(patcher)
            return s.install_watchdog(self.argv,cid=CID,command=['-I'],source_pin='d'*64,
                name=NAME,deadline=self.deadline,now=self.now)

    def test_generated_full_unit_fragment_protocol_is_not_production_commissioning(self):
        self.fixture();result=self.install()
        self.assertTrue(result['actual_timer_active']);self.assertFalse(result['permanent_updater'])
        self.assertEqual(result['container_id'],CID);self.assertEqual(len(result['fragments']),2)
        self.assertEqual(len(self.commands),3)

    def test_existing_or_inactive_timer_never_becomes_armed_receipt(self):
        for changed in (dict(existing=True),dict(timer_change=dict(ActiveState='inactive')),
                dict(timer_change=dict(Unit='portal-other.service')),
                dict(timer_change=dict(FragmentPath='/tmp/other.timer'))):
            with self.subTest(changed=changed):
                self.fixture(**changed)
                with self.assertRaises(QualificationError):self.install()

    def test_wrong_actual_service_caps_or_fragment_ownership_refuse(self):
        for changed in (dict(service_change=dict(MemoryMax='max')),
                dict(service_change=dict(PrivateNetwork='no')),dict(service_change=dict(NoNewPrivileges='no')),
                dict(service_change=dict(ActiveState='active')),dict(file_uid=1000)):
            with self.subTest(changed=changed):
                self.fixture(**changed)
                with self.assertRaises(QualificationError):self.install()


class LifecycleModelTests(unittest.TestCase):
    def run_model(self,root,*,failure=None):
        root=Path(root);stage=root/'f4-stage-1';folder=stage/'fixtures';folder.mkdir(parents=True)
        source=stage/'source.zip';source.write_bytes(b'GENERATED_SOURCE_NOT_ACTUAL_ZIP')
        source_pin=hashlib.sha256(source.read_bytes()).hexdigest();self.now=f.ACTIVATED+100
        command=['-I','-B','-c','generated fixture not executed']
        doc,kernel,expected=kernel_fixtures.ExecutionEvidenceTests().fixture('none')
        doc.update(Name='/'+NAME,Id=CID,Image=s.profile.PINNED_IMAGE,RestartCount=0)
        doc['Config']['Cmd']=command;kernel.update(source_zip_sha256=source_pin,container_hostname=CID[:12])
        reg=dict(mode='fixtures',source_zip_sha256=source_pin,finite_token=TOKEN,
            deadline_epoch=self.now+600,host_namespaces=expected['host_namespaces'],manifest_sha256=f.BASELINE)
        raw=f.encoded(reg);regpin=hashlib.sha256(raw).hexdigest();(folder/'registration.json').write_bytes(raw)
        kernel.update(registration_sha256=regpin,collected_epoch_ns=int(self.now*1e9))
        if failure=='stale-file':(folder/'kernel.json').write_bytes(f.encoded(kernel))
        self.created=[];self.starts=[];self.inspects=[];self.armed=[];observations=0
        def output(argv,**kwargs):
            if argv[:4]==['sudo','-n','docker','ps']:return b''
            self.created.append(argv);return (CID+'\n').encode()
        def run(argv,**kwargs):
            self.starts.append(argv)
            if failure!='missing-kernel':(folder/'kernel.json').write_bytes(f.encoded(kernel))
            result=dict(container_id=CID,mode='fixtures',registration_sha256=regpin,source_zip_sha256=source_pin)
            if failure=='wrong-result':result['container_id']='e'*64
            (folder/'result.json').write_bytes(f.encoded(result))
            return subprocess.CompletedProcess(argv,0)
        def inspect(cid):
            nonlocal observations
            self.inspects.append(cid)
            if not self.starts:return dict(doc,State=facts('created')['State'])
            observations+=1
            return dict(doc,State=facts('running' if observations==1 else 'exited',
                OOMKilled=failure=='oom' and observations>1)['State'])
        def watchdog(argv,**kwargs):
            self.armed.append(argv)
            return dict(actual_timer_active=failure!='watchdog',container_id=CID,deadline_epoch=reg['deadline_epoch'])
        def sleep(n):self.now+=n
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            f.create(db,binding=ACTIVATION,now_ms=int(self.now*1000))
            budget=f.costs(cpu_millis=1000000,read_bytes=16*1024**2,output_bytes=1024**2)
            f.reserve(db,binding=ACTIVATION,token=TOKEN,stage='F4',kind='WORKER',source_sha=source_pin,budget=budget,now_ms=int(self.now*1000))
            with patch.object(s.a,'RUN',root),patch.object(s.a,'REPO',Path.cwd().resolve()),\
                    patch.object(s.profile,'CONTROL',str(root)),\
                    patch.object(s,'normal_slot'),patch.dict(s.os.environ,PRIMUS_HMD_FINISH_F_APPROVED='approved'),\
                    patch.object(s.subprocess,'check_output',side_effect=output),\
                    patch.object(s.subprocess,'run',side_effect=run),patch.object(s.c2,'inspect',side_effect=inspect),\
                    patch.object(s,'_sample',side_effect=lambda *a:dict(cpu_seconds=1,observed_epoch=self.now)):
                doc['Mounts']=[dict(Type='bind',Destination=k,Source=v[0],RW=v[1]) for k,v in s.profile.mount_map(str(source)).items()]
                if failure:
                    with self.assertRaises((QualificationError,FileNotFoundError)):
                        s.run_one(folder=folder,mode='fixtures',name=NAME,source=source,command=command,
                            reg=reg,registration_pin=regpin,db=db,activation=ACTIVATION,token=TOKEN,
                            admit=lambda:None,guard=lambda:None,watchdog_install=watchdog,clock=lambda:self.now,sleep=sleep)
                    result=None
                else:
                    result=s.run_one(folder=folder,mode='fixtures',name=NAME,source=source,command=command,
                        reg=reg,registration_pin=regpin,db=db,activation=ACTIVATION,token=TOKEN,
                        admit=lambda:None,guard=lambda:None,watchdog_install=watchdog,clock=lambda:self.now,sleep=sleep)
                # Substage return/early failure must NEVER settle the whole
                # stage, mint a new lease, mark commissioning or refund costs.
                self.assertEqual(f.status(db,binding=ACTIVATION,now_ms=int(self.now*1000))['pending'],1)
                self.assertEqual(db.execute('SELECT state FROM reservations WHERE token=?',(TOKEN,)).fetchone()[0],'PENDING')
        return folder,result

    def test_whole_generated_lifecycle_arms_watchdog_before_one_start_and_requires_clean_terminal(self):
        with tempfile.TemporaryDirectory() as root:
            folder,result=self.run_model(root)
            self.assertEqual(len(self.created),1);self.assertEqual(len(self.starts),1);self.assertEqual(len(self.armed),1)
            self.assertEqual(self.inspects,[CID]*3);self.assertEqual(result['actual']['State']['Status'],'exited')
            self.assertFalse(result['commissioned']);self.assertFalse(result['permanent_updater'])
            self.assertTrue((folder/'terminal.json').is_file());self.assertFalse((folder/'failure.json').exists())
            self.assertTrue(json.loads((folder/'guard.json').read_bytes())['profile_qualified'])

    def test_failure_never_restarts_refunds_or_invents_success(self):
        for failure in ('watchdog','missing-kernel','wrong-result','oom','stale-file'):
            with self.subTest(failure=failure),tempfile.TemporaryDirectory() as root:
                folder,result=self.run_model(root,failure=failure)
                self.assertIsNone(result);self.assertFalse((folder/'terminal.json').exists())
                self.assertLessEqual(len(self.created),1);self.assertLessEqual(len(self.starts),1)
                if failure in {'watchdog','stale-file'}:self.assertFalse(self.starts)
                if failure!='stale-file':
                    report=json.loads((folder/'failure.json').read_bytes())
                    self.assertFalse(report['commissioned']);self.assertTrue(report['whole_original_reservation_retained'])


if __name__=='__main__':unittest.main()
