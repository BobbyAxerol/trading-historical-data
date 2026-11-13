"""Small synthetic controller gates; no actual unit, slot, package or CAS."""
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tools.okx_overnight import n03_control as n
from tests import test_okx_overnight_n03_authority as authority_fixture
from tests import test_okx_overnight_n03_contract as contract_fixture
from tests import test_okx_overnight_n03_probe as probe_fixture


class N03ControllerTests(unittest.TestCase):
    def test_check_without_a1_is_read_only_and_cannot_activate_or_acquire_slot(self):
        output=io.StringIO()
        with (patch.object(n,'inputs',return_value=None),patch.object(n,'activate',side_effect=AssertionError('no activation')),
            patch.object(n.n02_tests,'normal_slot',side_effect=AssertionError('no slot')),
            patch.object(n.n02_control,'preflight',side_effect=AssertionError('no runtime admission')),
            patch('sys.argv',['n03_control','--check']),patch('sys.stdout',output)):
            n.main()
        report=json.loads(output.getvalue());self.assertEqual(report['status'],'WAIT_REAL_A1_AND_CLEAN_EXIT')
        self.assertEqual(report['runtime_writes'],report['payload_read_bytes']);self.assertFalse(report['consumer_released'])

    def test_publication_authority_without_actual_a1_never_starts_a_clock(self):
        with (patch.object(n,'inputs',return_value=None),patch.dict(n.os.environ,{'PRIMUS_HMD_N_20261113_APPROVED':'approved'}),
            patch.object(n.os,'getuid',return_value=1000),patch.object(n.a,'REPO',Path.cwd().resolve()),
            patch.object(n,'activate',side_effect=AssertionError('no activation')),
            patch('sys.argv',['n03_control','--activate-approved'])):
            with self.assertRaisesRegex(QualificationError,'REAL_A1_REQUIRED'):n.main()

    def test_clock_binding_is_light_before_queue_without_slice_probe_or_worker(self):
        with tempfile.TemporaryDirectory(prefix='hmd-n03-controller-fixture-') as directory:
            out=io.StringIO()
            with (patch.object(n.a,'RUN',Path(directory)),patch.object(n.a,'REPO',Path.cwd().resolve()),
                patch.object(n,'inputs',return_value={'synthetic':True}),
                patch.dict(n.os.environ,{'PRIMUS_HMD_N_20261113_APPROVED':'approved'}),patch.object(n.os,'getuid',return_value=1000),
                patch.object(n.subprocess,'check_output',return_value='feat/option-ingestion\n'),
                patch.object(n.n02_control,'preflight',return_value=({}, {}, b'', b'')),
                patch.object(n,'activate',return_value=dict(deadline_epoch=123)) as activate,
                patch.object(n,'launch',side_effect=AssertionError('no worker')),
                patch.object(n.n02_tests,'normal_slot',side_effect=AssertionError('no queue yet')),
                patch('sys.argv',['n03_control','--activate-approved']),patch('sys.stdout',out)):
                n.main()
            self.assertEqual(activate.call_count,1);report=json.loads(out.getvalue())
            self.assertEqual(report['deadline_epoch'],123);self.assertFalse(report['worker_started'])

    def test_repeat_activation_retains_original_clock_and_every_existing_debit(self):
        owner,evidence=authority_fixture.N03AuthorityTests().inputs();now=n.a.ACTIVATED+1200
        with tempfile.TemporaryDirectory(prefix='hmd-n03-controller-fixture-') as directory:
            root=Path(directory);run=root/'run';run.mkdir();bulk=root/'bulk';owner['inputs']['output_device']=root.stat().st_dev
            (run/'n03-ledger.json').write_bytes(encoded(dict(phase_started_epoch=None,worker_starts=0,cpu_seconds_charged=0)))
            with patch.object(n.a,'RUN',run),patch.object(n.c,'BULK',bulk),patch.object(n.time,'time',return_value=now):
                first=n.activate(owner,evidence)
            ledger=json.loads((run/'n03-ledger.json').read_bytes());ledger.update(cpu_seconds_charged=700,read_bytes_charged=5*n.a.GIB)
            (run/'n03-ledger.json').write_bytes(encoded(ledger))
            with patch.object(n.a,'RUN',run),patch.object(n.c,'BULK',bulk),patch.object(n.time,'time',return_value=now+30):
                second=n.activate(owner,evidence)
            self.assertEqual(first,second);self.assertEqual(json.loads((run/'n03-ledger.json').read_bytes()),ledger)

    def native(self,mode='endpoint'):
        params=probe_fixture.N03ProbeTests().config(mode=mode)
        public=n.a.RUNTIME/'storage'/n.n03_package.PREFIX
        params['artifact']=str(public/Path(params['artifact']).name)
        params.update(public_files=[str(public/value) for value in (Path(params['artifact']).name,'release.json','index.sqlite',
            'part-00000001.parquet','qualification.json','snapshots.jsonl')]+[str(n.MANIFEST)],
            public_directories=[str(n.a.RUNTIME/'storage'),str(n.MANIFEST.parent),str(public)])
        if mode=='acl':params['cases']=[]
        user=dict(uid=1001,gid=1001,groups=[996,1001]);reg=dict(attempt='a1',deadline_epoch=params['deadline_epoch'],
            users=dict(thanhvuong=user),version='0.1.0rc11',manifest_sha256='c'*64,
            source_sha256={'tools/okx_overnight/n03_probe.py':'d'*64},n02=dict(completion_sha256='e'*64,result_sha256='f'*64))
        prepared=dict(status='PRIVATE_N03_WHEEL_FIXTURES_LINKS_AND_QUERY_PASS_NOT_PUBLICATION',
            n02_completion_sha256='e'*64,n02_result_sha256='f'*64,
            wheel=dict(path=n.n03_package.PREFIX+'/'+Path(params['artifact']).name,sha256='a'*64,version='0.1.0rc11'),
            snapshot_reference=dict(sha256='b'*64),proposed_manifest_sha256='0'*64,cases=params['cases'])
        request=dict(status='APPROVED_FINITE_NATIVE_PROBE_REQUEST',registration_sha256='1'*64,
            unit=n.c.NAME+'a1-'+mode+'-thanhvuong',user=user,params=params,source_sha256='d'*64)
        return reg,prepared,request

    def request(self,reg,prepared,request,manifest='0'*64):
        with patch.object(n.time,'time',return_value=n.a.ACTIVATED+10),patch.object(n,'sha',return_value=manifest):
            return n.validate_request(request,reg,prepared,registration_sha256='1'*64)

    def test_native_request_exact_source_user_units_paths_and_proposed_snapshot(self):
        reg,prepared,request=self.native();self.assertEqual(self.request(reg,prepared,request),('endpoint','thanhvuong'))
        reg,prepared,request=self.native('acl');self.assertEqual(self.request(reg,prepared,request,'c'*64),('acl','thanhvuong'))

    def test_native_request_cannot_cross_cas_side_or_expand_privileged_command(self):
        reg,prepared,request=self.native()
        for key,value in (('source_sha256','f'*64),('registration_sha256','f'*64),('unit','another-job'),
                          ('user',dict(uid=0,gid=0,groups=[0]))):
            changed=copy.deepcopy(request);changed[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.request(reg,prepared,changed)
        with self.assertRaises(QualificationError):self.request(reg,prepared,request,'c'*64)
        changed=copy.deepcopy(request);changed['params']['artifact_sha256']='9'*64
        with self.assertRaises(QualificationError):self.request(reg,prepared,changed)

    def test_actual_settlement_adds_phase_terminal_reserve_without_reset_or_env_change(self):
        reg,actual,launch=contract_fixture.N03ContractTests().fixture()
        reg.update(phase_activation_sha256='a'*64,manifest_sha256='b'*64,cpu_seconds_debit=180,
            phase_cpu_start_seconds=100,read_bytes_debit=64*n.MIB,metadata_output_bytes_debit=128*n.MIB)
        result=dict(status='N03_PUBLISHED_NATIVE_USERS_PASS_REQUIRES_ACTUAL_CLEAN_EXIT',registration_sha256='c'*64,
            phase_activation_sha256='a'*64,previous_manifest_sha256='b'*64,manifest_sha256='d'*64,
            consumer_released=True,source_proof_verified=True,network_requests=0,raw_deleted=0,new_payload_bytes=0,
            user_environments_changed=False,prior_budgets_reset=False,snapshot_reference={},wheel={},
            charged_resources=dict(cpu_seconds_charged=200,read_bytes_charged=65*n.MIB),
            probes={key:dict(synthetic=True) for key in ('acl-bobby','acl-thanhvuong','endpoint-bobby','endpoint-thanhvuong')})
        args=dict(phase_final=125,registration_sha256='c'*64,retained_metadata=4096)
        report=n.settled_report(reg,launch,actual,result,**args)
        self.assertEqual(report['cpu_seconds_charged'],207);self.assertEqual(report['read_bytes_charged'],69*n.MIB)
        self.assertFalse(report['user_environments_changed']);self.assertEqual(report['cleanup_bytes_reclaimed'],0)
        for change in (dict(phase_final=99),dict(phase_final=float('nan')),dict(retained_metadata=512*n.MIB)):
            with self.assertRaises(QualificationError):n.settled_report(reg,launch,actual,result,**dict(args,**change))
        for key,value in (('OOMKilled',True),('Running',True),('ExitCode',137)):
            changed=copy.deepcopy(actual);changed['State'][key]=value
            with self.assertRaises(QualificationError):n.settled_report(reg,launch,changed,result,**args)
        result['probes'].pop('endpoint-bobby')
        with self.assertRaises(QualificationError):n.settled_report(reg,launch,actual,result,**args)

    def test_missing_completion_does_not_even_inspect_docker(self):
        with tempfile.TemporaryDirectory(prefix='hmd-n03-controller-fixture-') as directory:
            with patch.object(n.a,'RUN',Path(directory)),patch.object(n.n02_tests,'inspect',side_effect=AssertionError('no Docker')):
                self.assertIsNone(n.inputs())


if __name__=='__main__':unittest.main()
