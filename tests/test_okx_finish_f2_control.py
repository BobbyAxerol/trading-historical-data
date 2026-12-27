"""Generated controller projections/receipts; NO Docker/unit/CAS execution."""
from copy import deepcopy
import ast
import inspect
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tests.test_okx_finish_f2_probe import params as probe_params,facts as probe_facts
from tools.okx_overnight import f_finish_budget as f,f_finish_f2_control as p


def registration():
    config=dict(source_zip_sha256='a'*64,f_deadline_epoch=f.DEADLINE,native_test_count=200,
        source_sha256={'tools/okx_overnight/f_finish_f2_control.py':'b'*64},minute_database_pin=p.MINUTE_PIN)
    predecessor=dict(status='F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION',manifest_sha256='c'*64)
    host=dict(binding='d'*64,identity_sha256='e'*64,policy_sha256='f'*64,boot_id='fixture-boot',
        host_netns='net:[fixture]',output_device=2048,old_ohlcv_reference=dict(path='old/release.json',sha256='1'*64))
    return dict(config=config,predecessor=predecessor,now=f.ACTIVATED+100,host=host,
        reader=dict(reference=dict(path='old/existing.whl',sha256='2'*64)),identities={},
        inputs={key:'3'*64 for key in p.stage.q.INPUT_PATHS},source_pin='a'*64)


def report(params):
    return dict(status='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION',username=params['username'],mode=params['mode'],
        **{key:params[key] for key in ('uid','gid','groups')},codec_versions=p.probe.CODECS,
        artifact_sha256=params['artifact_reference']['sha256'],snapshot_sha256=params['snapshot_reference']['sha256'],
        own_pool='/home/'+params['username']+'/pool_alpha',own_venv='/home/'+params['username']+'/pool_alpha/.venv',
        environment_changed=False,manifest_changed=False,network_requests=0,raw_deleted=0,
        native_write_and_private_denials_tested=params['username']=='thanhvuong',
        security=p.probe.security(params,**probe_facts(params)),
        queries=[dict(case=case,rows=min(32,case['expected_rows']),cursor_resumed=case['expected_rows']>16,sha256='f'*64)
            for case in params['cases']],cpu_seconds=1.,wall_seconds=2.,read_rchar_bytes=10000)


class F2ControlTests(unittest.TestCase):
    def test_reserve_before_reader_and_original_input_preparation(self):
        tree=ast.parse(inspect.getsource(p.run));calls={}
        for node in ast.walk(tree):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute):
                calls.setdefault(node.func.attr,[]).append(node.lineno)
        reserved=min(calls['reserve'])
        self.assertLess(reserved,min(calls['freeze_reader']))
        self.assertLess(reserved,min(calls['stage_registration']) if 'stage_registration' in calls else
            min(node.lineno for node in ast.walk(tree) if isinstance(node,ast.Call)
                and isinstance(node.func,ast.Name) and node.func.id=='stage_registration'))

    def test_whole_registration_retains_existing_fixed_caps_and_scope(self):
        args=registration();value=p.stage_registration(**args)
        self.assertIs(p.stage.validate_registration(value,now=f.ACTIVATED+101),value)
        self.assertEqual(value['worker_deadline_epoch']-value['worker_started_epoch'],24*3600)
        self.assertEqual(value['publication_deadline_epoch']-value['worker_started_epoch'],27*3600)
        self.assertEqual(value['f_deadline_epoch'],f.DEADLINE)
        self.assertFalse(value['consumer_released']);self.assertEqual(value['provider_gets'],0)

    def test_live_unproven_predecessor_or_deadline_or_source_drift_refuse(self):
        for change in (lambda v:v['predecessor'].update(status='WAIT_A1_ACTUAL_RUNNING'),
                       lambda v:v.update(now=f.DEADLINE-27*3600),lambda v:v.update(source_pin='0'*64),
                       lambda v:v['config'].update(f_deadline_epoch=f.DEADLINE+1)):
            args=registration();change(args)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.stage_registration(**args)

    def test_worker_publication_controller_reservation_inside_F2_not_extra(self):
        self.assertEqual(p.RESERVATION['cpu_millis'],56600000)
        self.assertLessEqual(p.RESERVATION['cpu_millis']+2400000,f.STAGES['F2'][0])
        self.assertLessEqual(p.RESERVATION['read_bytes']+320*1024**2,f.STAGES['F2'][1])
        self.assertLessEqual(p.RESERVATION['output_bytes']+32*1024**2,f.STAGES['F2'][2])
        self.assertEqual(p.RESERVATION['requests'],0)

    def test_controller_read_addition_nonfinite_cpu_and_fixed_clock(self):
        args=dict(started=f.ACTIVATED+100,now=f.ACTIVATED+200,cpu=20.,rchar=30,logical=40)
        self.assertEqual(p.controller_costs(**args)['read_bytes'],70)
        for change in (dict(cpu=600),dict(rchar=p.CONTROL_CAPS['read_bytes']),dict(cpu=float('nan')),
                       dict(now=f.DEADLINE-119),dict(started=f.ACTIVATED-1)):
            with self.subTest(change=change),self.assertRaises(QualificationError):p.controller_costs(**dict(args,**change))

    def test_supplied_real_user_receipt_requires_six_queries_security_and_finite_costs(self):
        params=probe_params();value=report(params)
        self.assertIs(p.probe_report(value,params),value)
        for change in (lambda v:v.update(username='bobby'),lambda v:v['queries'].pop(),
                       lambda v:v['queries'][0].update(rows=1),lambda v:v['security'].update(aggregate_cpus=2),
                       lambda v:v.update(environment_changed=True),lambda v:v.update(read_rchar_bytes=5*p.GIB),
                       lambda v:v.update(native_write_and_private_denials_tested=False)):
            value=report(params);change(value)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.probe_report(value,params)

    def test_readonly_poll_retries_same_container_not_a_new_start(self):
        cid='a'*64;value=[dict(Id=cid,State=dict(Running=True,Pid=123))]
        with patch.object(p.subprocess,'check_output',side_effect=[subprocess.TimeoutExpired('docker inspect',20),json.dumps(value).encode()]) as observed,patch.object(p.time,'sleep'):
            self.assertEqual(p.inspect(cid),value[0]);self.assertEqual(observed.call_count,2)
            self.assertEqual(observed.call_args_list[0].args,observed.call_args_list[1].args)
        with patch.object(p.subprocess,'check_output',side_effect=subprocess.TimeoutExpired('docker inspect',20)) as observed,patch.object(p.time,'sleep'):
            with self.assertRaises(subprocess.TimeoutExpired):p.inspect(cid)
            self.assertEqual(observed.call_count,3)

    def test_hard_or_data_fault_never_becomes_generic_technical_retry(self):
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='original price mismatch')),'UNCLASSIFIED_STOP')
        for reason,fault in (('N_HOST_MEMORY_FLOOR','MEMORY_FLOOR'),('N_DISK_INODE_FLOOR','DISK_FLOOR'),
            ('F2_CONTROL_MANIFEST_DRIFT_STOP','HASH'),('F2_CONTROL_REBOOT_STOP','REBOOT'),
            ('F2_CONTROL_PUBLICATION_PHASE_OOM','OOM'),('F2_RUNTIME_EXACT_ACTUAL_PROFILE','ACCOUNTING'),
            ('F2_QUAL_FRESH_NATIVE_FIXTURES_ZERO_SKIP','HARNESS')):
            self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason=reason)),fault)
        self.assertEqual(p.failure_fault(dict(error_type='NameError',reason='fixture controller name')),'CONTROLLER')
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='x'),dict(State=dict(OOMKilled=True,ExitCode=137))),'OOM')

    def test_controller_metadata_excludes_native_witness_but_caps_own_logs(self):
        with tempfile.TemporaryDirectory() as directory,patch.object(p.runtime,'RUN',Path(directory)):
            root=Path(directory)
            for name in ('source','control','publication'):(root/name).mkdir()
            (root/'source/code.py').write_bytes(b'fixture')
            with (root/'publication/post-acl.jsonl').open('wb') as stream:stream.truncate(20*1024**2)
            self.assertLess(p.controller_metadata(),1024**2)
            with (root/'publication'/(p.probe.NAME+'package.log')).open('wb') as stream:stream.truncate(16*1024**2)
            with self.assertRaises(QualificationError):p.controller_metadata()


if __name__=='__main__':unittest.main()
