"""Generated finite-profile/FD fixtures; no Docker, original DB or launch."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from contextlib import ExitStack
from decimal import Decimal

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_page_acceptance import _identity, _read
from tools.okx_overnight import v06_audit_runtime as r
from tools.run_okx_nonbook_t1_20261112 import IMAGE

PIN = 'e'*64
REG = 'f'*64
CID = 'a'*64


class SourceRuntimeTests(unittest.TestCase):
    def test_control_fractional_clocks_charges_and_integer_signatures_roundtrip(self):
        from collectors.okx.catalog import strict_json
        from collectors.okx.venue_journal import encoded
        original = dict(registered_epoch=1794682678.1663804,
            worker_deadline_epoch=1794743999.875, cpu_seconds_charged=1000.125,
            signature=[2048,29687883,8869806080,1794678922637653069])
        value = r.control_json(encoded(original))
        self.assertEqual(value, original)
        self.assertIs(type(value['registered_epoch']),float)
        self.assertIs(type(value['signature'][-1]),int)
        self.assertIs(type(value['worker_deadline_epoch']-1794743900.125),float)
        self.assertEqual(r.control_json(encoded(value)),original)
        self.assertEqual(strict_json(b'{"price":123.000000000000000001}')['price'],
            Decimal('123.000000000000000001'))

    def test_control_duplicate_nan_and_float_overflow_stop(self):
        for raw in (b'{"epoch":1,"epoch":2}',b'{"epoch":NaN}',
                b'{"epoch":Infinity}',b'{"epoch":1e999}'):
            with self.subTest(raw=raw),self.assertRaises(ValueError):r.control_json(raw)

    def test_predecessor_requires_actual_stopped_zero_start_and_full_costs(self):
        from collectors.okx.venue_journal import encoded
        reg=encoded(dict(caps=r.CAPS,manifest_sha256=r.MANIFEST,source_zip_sha256=PIN,
            prep_started_epoch=r.PREP_STARTED,hard_deadline_epoch=r.DEADLINE,
            prep_cpu_debit=360,controller_cpu_reserve=180,read_debit=768*r.MIB,
            output_reserve=16*r.MIB))
        raw=b'generated source only'
        unit=dict(Id=r.OLD_NAME+'.service',ActiveState='inactive',MainPID='0',
            Result='success',ExecMainStatus='0')
        sizes=dict(temp_bytes=0,output_bytes=r.MIB)
        with patch.object(r,'OLD_REG_PIN',hashlib.sha256(reg).hexdigest()), \
             patch.object(r,'OLD_ZIP_PIN',PIN):
            with self.assertRaisesRegex(QualificationError,'AUTHENTIC_PRIOR'):
                r.validate_prior_queue(reg,raw,unit,[],False,sizes)
        old=dict(r.control_json(reg),source_zip_sha256=hashlib.sha256(raw).hexdigest())
        reg=encoded(old)
        with patch.object(r,'OLD_REG_PIN',hashlib.sha256(reg).hexdigest()), \
             patch.object(r,'OLD_ZIP_PIN',hashlib.sha256(raw).hexdigest()):
            result=r.validate_prior_queue(reg,raw,unit,[],False,sizes)
            self.assertEqual(result['charged_resources'],r.PRIOR)
            self.assertEqual(result['worker_starts_consumed'],0)
            for changed,ids,started,size in [(dict(unit,ActiveState='active'),[],False,sizes),
                (unit,[CID],False,sizes),(unit,[],True,sizes),
                (unit,[],False,dict(sizes,temp_bytes=1)),
                (unit,[],False,dict(sizes,output_bytes=17*r.MIB))]:
                with self.assertRaises(QualificationError):
                    r.validate_prior_queue(reg,raw,changed,ids,started,size)
        self.assertEqual(r.CPU_DEBIT,1080)
        self.assertEqual(r.READ_DEBIT,1536*r.MIB)
        self.assertEqual(r.OUTPUT_RESERVE,32*r.MIB)

    def actual(self):
        return dict(Id=CID, Name='/'+r.NAME, Image=IMAGE, RestartCount=0,
            State=dict(Running=True, Status='running', OOMKilled=False, Dead=False,
                Paused=False, Restarting=False, Error=''),
            HostConfig=dict(NanoCpus=2*10**9, Memory=2*r.GIB, MemorySwap=2*r.GIB,
                PidsLimit=128, ReadonlyRootfs=True, NetworkMode='none',
                CgroupParent='primus-build.slice', CapDrop=['ALL'],
                SecurityOpt=['no-new-privileges'], RestartPolicy=dict(Name='no'),
                LogConfig=dict(Type='json-file',Config={'max-size':'2m','max-file':'2'}),
                Tmpfs={'/tmp':'rw,nosuid,noexec,size=32m'}),
            Config=dict(User='1000:1000', Entrypoint=['python'], Cmd=r.bootstrap(PIN,REG),
                Env=['PYTHONDONTWRITEBYTECODE=1','OMP_NUM_THREADS=1',
                    'OPENBLAS_NUM_THREADS=1','TMPDIR=/out/_scratch/fixtures']),
            Mounts=[dict(Type='bind',Source=str(p),Destination=target,RW=not ro)
                for p,target,ro in r.bindings()])

    def check(self, actual):
        return r.actual_profile(actual, dict(source_zip_sha256=PIN,registration_sha256=REG),CID)

    def test_actual_full_profile_and_non_destructive_argv(self):
        self.assertTrue(self.check(self.actual())['Running'])
        command=r.argv(PIN,REG)
        self.assertEqual(command[:5],['sudo','-n','docker','run','-d'])
        self.assertNotIn('--rm',command)
        self.assertIn('none',command); self.assertIn('--read-only',command)
        self.assertNotIn('build',command); self.assertNotIn('--privileged',command)
        self.assertEqual(command[-3:],r.bootstrap(PIN,REG)[-3:])
        self.assertTrue(all(ro for _,target,ro in r.bindings()
            if target in {'/input','/storage','/source.zip','/control'}))

    def test_resource_security_image_and_command_drift_refused(self):
        changes=[('Image','sha256:'+'0'*64),('Name','/unrelated'),('RestartCount',1)]
        for key,value in changes:
            actual=self.actual(); actual[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(actual)
        for key,value in [('NanoCpus',3*10**9),('Memory',4*r.GIB),('NetworkMode','bridge'),
            ('ReadonlyRootfs',False),('MemorySwap',4*r.GIB),('PidsLimit',256),
            ('Privileged',True),('Binds',['/unexpected:/x']),('Devices',[{}]),
            ('CapAdd',['SYS_ADMIN']),('DeviceRequests',[{}]),('PidMode','host'),
            ('LogConfig',dict(Type='json-file',Config={})),('Tmpfs',{})]:
            actual=self.actual(); actual['HostConfig'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(actual)
        for key,value in [('User','0:0'),('Entrypoint',['sh']),('Cmd',['-c','wrong']),('Env',[])]:
            actual=self.actual(); actual['Config'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(actual)

    def test_readwrite_source_missing_or_foreign_mount_and_oom_refused(self):
        for change in (lambda a:a['Mounts'][2].update(RW=True),
            lambda a:a['Mounts'].pop(),lambda a:a['Mounts'][0].update(Source='/unrelated'),
            lambda a:a['State'].update(OOMKilled=True)):
            actual=self.actual();change(actual)
            with self.assertRaises(QualificationError):self.check(actual)

    def test_bootstrap_pins_syntax_and_single_backslash_rejection(self):
        code=r.bootstrap(PIN,REG)[-1];compile(code,'<frozen>','exec')
        self.assertIn('chr(92) not in n',code)
        self.assertIn("inside('"+REG+"')",code)
        for pin,reg in [('bad',REG),(PIN,'x'*64),(PIN,None)]:
            with self.assertRaises(QualificationError):r.bootstrap(pin,reg)

    def test_db_hash_anchored_chunked_unchanged_and_budgeted(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'journal.sqlite';raw=b'x'*(r.MIB+3)
            path.write_bytes(raw);signature=list(_identity(path.stat()))
            charges=[];guards=[]
            result=r.database_pin(root,signature,guard=lambda:guards.append(1),
                charge=lambda kind,n:charges.append((kind,n)))
            self.assertEqual(result,dict(sha256=hashlib.sha256(raw).hexdigest(),identity=signature))
            self.assertEqual(charges,[('read_bytes',r.MIB),('read_bytes',3)])
            self.assertGreater(len(guards),2);self.assertEqual(path.read_bytes(),raw)

    def test_any_db_sidecar_or_symlink_or_changed_signature_refused(self):
        for suffix in ('-wal','-shm','-journal'):
            with tempfile.TemporaryDirectory() as folder:
                root=Path(folder);path=root/'journal.sqlite';path.write_bytes(b'fixture')
                (root/('journal.sqlite'+suffix)).write_bytes(b'never ignored')
                with self.subTest(suffix=suffix),self.assertRaisesRegex(QualificationError,'SIDECAR'):
                    r.database_pin(root,list(_identity(path.stat())),guard=lambda:None,charge=lambda *a:None)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'journal.sqlite';other=root/'other';other.write_bytes(b'fixture')
            path.symlink_to(other)
            with self.assertRaises(OSError):r.database_pin(root,list(_identity(other.stat())),
                guard=lambda:None,charge=lambda *a:None)
            path.unlink();path.write_bytes(b'fixture');signature=list(_identity(path.stat()));signature[3]+=1
            with self.assertRaises(QualificationError):r.database_pin(root,signature,
                guard=lambda:None,charge=lambda *a:None)

    def test_db_read_refusal_or_short_read_never_retried(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'journal.sqlite';path.write_bytes(b'fixture')
            signature=list(_identity(path.stat()))
            def stop(*args):raise RuntimeError('CAP')
            with self.assertRaisesRegex(RuntimeError,'CAP'):
                r.database_pin(root,signature,guard=lambda:None,charge=stop)
            with patch.object(r.os,'pread',return_value=b'') as read:
                with self.assertRaisesRegex(QualificationError,'SHORT_DB_HASH'):
                    r.database_pin(root,signature,guard=lambda:None,charge=lambda *a:None)
                self.assertEqual(read.call_count,1)

    def test_final_witness_checks_root_folder_and_leaf_without_payload_read(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);directory=root/('a'*64);directory.mkdir()
            path=directory/'page-000000.json';raw=b'fixture';path.write_bytes(raw)
            _,proof=_read(root,str(path.relative_to(root)),hashlib.sha256(raw).hexdigest(),
                128,lambda:None,lambda *a:None)
            r.physical_witness(root,proof)
            for field in ('root_identity','directory_identity','identity'):
                wrong=deepcopy(proof);wrong[field][1]+=1
                with self.subTest(field=field),self.assertRaises(QualificationError):
                    r.physical_witness(root,wrong)
            for name in ('../outside','/absolute/file','a/b/c','a\\b/file'):
                wrong=deepcopy(proof);wrong['path']=name
                with self.subTest(path=name),self.assertRaises(QualificationError):
                    r.physical_witness(root,wrong)

    def test_observation_retries_only_timeouts_never_launch(self):
        from tools.okx_overnight import n02_tests
        with patch.object(n02_tests,'inspect',side_effect=[subprocess.TimeoutExpired('inspect',20),
                self.actual()]) as read,patch.object(r.time,'sleep'):
            self.assertEqual(r.inspect_bounded(CID)['Id'],CID);self.assertEqual(read.call_count,2)
        with patch.object(n02_tests,'inspect',side_effect=ValueError('bad')) as read:
            with self.assertRaises(ValueError):r.inspect_bounded(CID)
            self.assertEqual(read.call_count,1)

    def test_settlement_requires_actual_terminal_and_all_resource_tails(self):
        actual=self.actual();actual['State'].update(Running=False,ExitCode=0)
        reg=dict(worker_deadline_epoch=r.DEADLINE)
        measured=r.control_json(b'{"cpu_seconds_charged":1000.125,"read_bytes_charged":1073741824}')
        own=dict(process_tree_cpu_seconds=10,process_io=dict(rchar=1000))
        sizes=dict(temp_bytes=0,output_bytes=r.MIB)
        charges=r.settle(reg,measured,own,sizes,actual,r.DEADLINE-1)
        self.assertEqual(charges['cpu_seconds'],1030.125)
        self.assertEqual(charges['read_bytes'],r.GIB+r.MIB)
        self.assertEqual(charges['output_bytes'],sizes['output_bytes']+r.PRIOR['output_bytes']+4*r.MIB)
        for change in (lambda m,o,s,a:m.update(cpu_seconds_charged=r.CAPS['cpu_seconds']),
            lambda m,o,s,a:m.update(read_bytes_charged=r.CAPS['read_bytes']),
            lambda m,o,s,a:s.update(output_bytes=r.CAPS['output_bytes']),
            lambda m,o,s,a:o['process_io'].update(rchar=r.CONTROLLER_READ+1),
            lambda m,o,s,a:a['State'].update(Running=True),
            lambda m,o,s,a:a['State'].update(OOMKilled=True)):
            m,o,s,a=map(deepcopy,(measured,own,sizes,actual));change(m,o,s,a)
            with self.assertRaises(QualificationError):r.settle(reg,m,o,s,a,r.DEADLINE-1)

    def test_source_only_module_never_implies_publication(self):
        self.assertEqual(r.CAPS['max_starts'],1);self.assertEqual(r.CAPS['retries'],0)
        self.assertLess(r.PREP_STARTED,r.DEADLINE-r.CAPS['worker_wall_seconds'])
        self.assertIn('v06_source_runtime',r.TESTS[-1])

    def test_finite_controller_one_start_ack_actual_terminal_and_settlement(self):
        """Simulated transport only; not a real container/profile certificate."""
        from tools.okx_overnight import a1_meter,n02_tests
        from tools import run_okx_venue_v06_20261114 as capture
        with tempfile.TemporaryDirectory() as folder,ExitStack() as stack:
            root=Path(folder);run=root/'run';inputs=root/'input';runtime=root/'runtime'
            for path in (run/'control',run/'out',runtime/'storage/_primus_metadata',
                         runtime/'state/monitoring',runtime/'logs'):path.mkdir(parents=True)
            for name in r.INPUT_PINS:
                path=inputs/name;path.parent.mkdir(parents=True,exist_ok=True)
                path.write_text(json.dumps({'source_zip_sha256':PIN}))
            reg=dict(caps=r.CAPS,input_pins=r.INPUT_PINS,source_zip_sha256=PIN,
                registered_epoch=r.PREP_STARTED+1.125)
            path=run/'control/registration.json';path.write_text(json.dumps(reg))
            pin=hashlib.sha256(path.read_bytes()).hexdigest()
            policy=root/'policy.json';policy.write_text('{}')
            original_sha=r.sha
            def hashed(path):
                if str(path).endswith('/release_manifest.json'):return r.MANIFEST
                return original_sha(path)
            original_stat=Path.stat
            def stated(path,*args,**kwargs):
                return original_stat(policy if str(path)=='/etc/primus-hmd-volume/policy.json' else path,
                    *args,**kwargs)
            for key,value in [('RUN',run),('INPUT',inputs),('RUNTIME',runtime)]:
                stack.enter_context(patch.object(r,key,value))
            stack.enter_context(patch.object(Path,'stat',stated))
            stack.enter_context(patch.object(r,'sha',side_effect=hashed))
            stack.enter_context(patch.object(r,'controller_profile',return_value={'simulated':True}))
            stack.enter_context(patch.object(r,'host_checks'))
            stack.enter_context(patch.object(r,'host_admission'))
            stack.enter_context(patch.object(r,'monitor_health',return_value={'healthy':True}))
            stack.enter_context(patch.object(r.resource,'setrlimit'))
            stack.enter_context(patch.object(r.signal,'signal'))
            stack.enter_context(patch.object(r.time,'sleep'))
            stack.enter_context(patch.object(r.time,'time',return_value=r.PREP_STARTED+120.25))
            stack.enter_context(patch.object(n02_tests,'normal_slot'))
            stack.enter_context(patch.object(capture,'verify_profile'))
            stack.enter_context(patch.object(a1_meter,'process_measurement',return_value=dict(
                process_tree_cpu_seconds=1,process_io=dict(rchar=1000))))
            actual={};polls=[]
            def started(command,**kwargs):
                worker_pin=original_sha(run/'control/worker-registration.json')
                actual.update(self.actual())
                actual['Config']['Cmd']=r.bootstrap(PIN,worker_pin)
                (run/'out/kernel.json').write_text('{}')
                (run/'out/result.json').write_text(json.dumps(dict(
                    status='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE',
                    registration_sha256=worker_pin,charged_resources=dict(
                        cpu_seconds_charged=1000.125,read_bytes_charged=r.GIB))))
                return CID
            def observed(cid):
                if cid==r.WRITER:return dict(State=dict(Running=False,Status='exited',ExitCode=0))
                polls.append(cid);value=deepcopy(actual)
                if len(polls)>1:value['State'].update(Running=False,Status='exited',ExitCode=0)
                return value
            launch=stack.enter_context(patch.object(r.subprocess,'check_output',side_effect=started))
            stack.enter_context(patch.object(r,'inspect_bounded',side_effect=observed))
            r.run(pin)
            complete=json.loads((run/'completion.json').read_bytes())
            self.assertTrue(complete['accounting_settled'])
            self.assertFalse(complete['data_accepted']);self.assertFalse(complete['consumer_released'])
            self.assertEqual(launch.call_count,1);self.assertEqual(polls,[CID,CID])
            self.assertTrue((run/'control/profile.json').exists())
            self.assertTrue((run/'actual-terminal.json').exists())
            worker=r.control_json((run/'control/worker-registration.json').read_bytes())
            self.assertIs(type(worker['registered_epoch']),float)
            self.assertEqual(worker['registered_epoch'],reg['registered_epoch'])
            self.assertIs(type(worker['worker_deadline_epoch']),float)
            self.assertEqual(complete['charged_resources']['cpu_seconds'],1030.125)
