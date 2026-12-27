"""Tiny synthetic controller/cost/clock fixtures; never activate real A1."""
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import authority as a,n02_control as n
from tests import test_okx_overnight_n02_contract as contract_fixture
from tests import test_okx_overnight_n02_authority as authority_fixture


class N02ControllerTests(unittest.TestCase):
    def fixture(self):
        reg,actual,launch=contract_fixture.N02ContractTests().fixture();reg.update(readiness=dict(rows=1000),cpu_seconds_debit=200,read_bytes_debit=1000)
        queries=[dict(series_density=density,span_ms=span,exact_rows_compared=1024,
            matching_rows=1024,cursor_resume_tested=True,owned_rows_peak=512,owned_bytes_peak=n.MIB,cursor_pages=3)
            for density in ('dense','sparse') for span in (300000,3600000,86400000)]
        result=dict(status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',phase='N02',attempt='a1',
            source_proof_verified=True,all248_raw_ledger_part_hashes_verified=True,consumer_released=False,
            network_requests=0,raw_deleted=0,manifest_unchanged=True,prior_budgets_reset=False,
            acceptance=dict(status='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE',source_rows=1000+6*43201,
                gap_buckets=0,expected_intervals=6,expected_intervals_complete=True,conflicting_revisions=0,
                consumer_released=False,source_proof_verified=False),
            benchmark=dict(status='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION',queries=queries),
            native_overlaps=[dict(synthetic=True) for _ in range(8)],
            lifecycle=[dict(inst_type=kind,native_readback=True) for kind in ('OPTION','FUTURES')],
            existing_reference=dict(new_reference_capture=False,coverage=dict(intervals=[{},{}],continuous_between_intervals=False)),
            measurement=dict(status='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE'),
            charged_resources=dict(cpu_seconds_charged=250.25,read_bytes_charged=2000,temp_bytes=4096,output_bytes=8192))
        return reg,actual,launch,result

    def test_only_full_report_plus_actual_clean_exit_can_settle_not_publish(self):
        reg,actual,launch,result=self.fixture();settled=n.settled_report(reg,launch,actual,result)
        self.assertEqual(settled['cpu_seconds_charged'],253);self.assertFalse(settled['consumer_released'])
        self.assertEqual(settled['network_requests'],0)

    def test_progress_running_or_unclean_exit_never_substitutes_for_success(self):
        reg,actual,launch,result=self.fixture()
        for key,value in [('Running',True),('ExitCode',137),('OOMKilled',True)]:
            changed=copy.deepcopy(actual);changed['State'][key]=value
            with self.assertRaises(QualificationError):n.settled_report(reg,launch,changed,result)

    def test_partial_rows_missing_query_source_proof_gap_or_conflict_refused(self):
        reg,actual,launch,result=self.fixture();variants=[]
        for key,value in [('source_rows',1),('gap_buckets',1),('conflicting_revisions',1)]:
            changed=copy.deepcopy(result);changed['acceptance'][key]=value;variants.append(changed)
        changed=copy.deepcopy(result);changed['benchmark']['queries'].pop();variants.append(changed)
        changed=copy.deepcopy(result);changed['native_overlaps'].pop();variants.append(changed)
        changed=copy.deepcopy(result);changed['source_proof_verified']=False;variants.append(changed)
        changed=copy.deepcopy(result);changed['existing_reference']['coverage']['continuous_between_intervals']=True;variants.append(changed)
        for changed in variants:
            with self.assertRaises(QualificationError):n.settled_report(reg,launch,actual,changed)

    def test_cost_reset_nonfinite_negative_or_over_cap_rejected(self):
        reg,actual,launch,result=self.fixture()
        for key,value in [('cpu_seconds_charged',100),('cpu_seconds_charged',float('nan')),
            ('read_bytes_charged',999),('read_bytes_charged',256*a.GIB+1),('temp_bytes',-1),('output_bytes',24*a.GIB)]:
            changed=copy.deepcopy(result);changed['charged_resources'][key]=value
            with self.assertRaises(QualificationError):n.settled_report(reg,launch,actual,changed)

    def test_phase_reentry_preserves_original_clock_and_all_costs(self):
        now,activation,ready,_,_=authority_fixture.N02AuthorityTests().fixture()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);run=root/'run';run.mkdir();bulk=root/'bulk'
            activation['inputs']['output_device']=root.stat().st_dev
            (run/'n02-ledger.json').write_text(json.dumps(dict(phase_started_epoch=None,worker_starts=0,cpu_seconds_charged=0)))
            with patch.object(a,'RUN',run),patch.object(n.c,'BULK',bulk),patch.object(n.time,'time',return_value=now):
                first=n.activate(activation,ready)
            ledger=json.loads((run/'n02-ledger.json').read_bytes());ledger.update(cpu_seconds_charged=900,read_bytes_charged=5*a.GIB)
            (run/'n02-ledger.json').write_text(json.dumps(ledger))
            with patch.object(a,'RUN',run),patch.object(n.c,'BULK',bulk),patch.object(n.time,'time',return_value=now+60):
                second=n.activate(activation,ready)
            self.assertEqual(first,second);self.assertEqual(json.loads((run/'n02-ledger.json').read_bytes()),ledger)

    def test_check_during_live_writer_is_read_only_without_activation(self):
        output=io.StringIO()
        with (patch.object(n,'readiness',return_value=dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT')),
            patch.object(n,'preflight',side_effect=AssertionError('must not activate')),
            patch('sys.argv',['n02_control','--check']),patch('sys.stdout',output)):
            n.main()
        result=json.loads(output.getvalue());self.assertEqual(result['runtime_writes'],0)
        self.assertEqual(result['payload_read_bytes'],0)

    def test_light_clock_activation_precedes_slot_queue_but_cannot_start_tests_or_worker(self):
        with tempfile.TemporaryDirectory() as folder:
            output=io.StringIO();phase=dict(phase_started_epoch=100,deadline_epoch=10900)
            with (patch.object(a,'RUN',Path(folder)),patch.object(a,'REPO',Path.cwd().resolve()),
                patch.dict(n.os.environ,{'PRIMUS_HMD_N_20261113_APPROVED':'approved'}),
                patch.object(n.os,'getuid',return_value=1000),
                patch.object(n,'readiness',return_value=dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE')),
                patch.object(n,'preflight',return_value=({}, {}, b'', b'')),
                patch.object(n,'activate',return_value=phase) as activation,
                patch.object(n.tests,'normal_slot',side_effect=AssertionError('queue not yet entered')),
                patch.object(n.tests,'run',side_effect=AssertionError('no fixture unit')),
                patch.object(n,'launch',side_effect=AssertionError('no A1 worker')),
                patch.object(n.subprocess,'check_output',return_value='feat/option-ingestion\n'),
                patch('sys.argv',['n02_control','--activate-approved']),patch('sys.stdout',output)):
                n.main()
            self.assertEqual(activation.call_count,1);result=json.loads(output.getvalue())
            self.assertEqual(result['deadline_epoch'],10900);self.assertEqual(result['payload_read_bytes'],0)
            self.assertFalse(result['fixture_started']);self.assertFalse(result['worker_started'])

    def test_light_activation_is_still_forbidden_while_capture_is_live(self):
        with (patch.dict(n.os.environ,{'PRIMUS_HMD_N_20261113_APPROVED':'approved'}),
            patch.object(n.os,'getuid',return_value=1000),patch.object(a,'REPO',Path.cwd().resolve()),
            patch.object(n,'readiness',return_value=dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT')),
            patch.object(n,'activate',side_effect=AssertionError('must not activate')),
            patch('sys.argv',['n02_control','--activate-approved'])):
            with self.assertRaisesRegex(QualificationError,'NO_TEST_OR_A1_DURING_LIVE_WRITER'):n.main()

    def stop_fixture(self):
        reg,actual,launch,_=self.fixture();reg['phase_activation_sha256']='f'*64;actual['State']['ExitCode']=1
        failure=dict(registration_sha256='e'*64,phase_activation_sha256='f'*64,source_zip_sha256='a'*64,
            charged_resources=dict(cpu_seconds_charged=230,read_bytes_charged=2000),
            process_measurement=dict(process_tree_cpu_seconds=31.2,process_io=dict(rchar=1500)),stage='PILOT')
        return reg,actual,launch,failure

    def test_terminal_failure_retains_measured_cpu_reads_and_all_failed_output(self):
        reg,actual,launch,failure=self.stop_fixture()
        stopped=n.stopped_report(reg,launch,actual,failure,registration_sha256='e'*64,
            retained=dict(temp_bytes=10000,output_bytes=20000))
        self.assertTrue(stopped['accounting_complete']);self.assertEqual(stopped['cpu_seconds_charged'],234)
        self.assertEqual(stopped['read_bytes_charged'],2500)
        self.assertEqual(stopped['output_bytes'],20000);self.assertFalse(stopped['automatic_retry_authorized'])

    def test_oom_missing_or_unpinned_costs_consume_phase_not_fabricate_measurements(self):
        reg,actual,launch,failure=self.stop_fixture()
        cases=[(actual,None),(actual,dict(failure,registration_sha256='0'*64)),
            (dict(actual,State=dict(actual['State'],OOMKilled=True)),failure)]
        for document,proof in cases:
            stopped=n.stopped_report(reg,launch,document,proof,registration_sha256='e'*64,
                retained=dict(temp_bytes=10000,output_bytes=20000))
            self.assertFalse(stopped['accounting_complete']);self.assertEqual(stopped['cpu_seconds_charged'],15000)
            self.assertEqual(stopped['read_bytes_charged'],256*a.GIB)
            self.assertIn('CEILINGS_CHARGED',stopped['accounting_basis'])

    def test_live_handle_is_not_terminal_even_if_failure_progress_or_receipt_exists(self):
        reg,actual,launch,failure=self.stop_fixture();actual['State'].update(Running=True,Status='running')
        result=n.stopped_report(reg,launch,actual,failure,registration_sha256='e'*64,
            retained=dict(temp_bytes=10000,output_bytes=20000))
        self.assertFalse(result['actual_terminal_verified']);self.assertEqual(result['status'],'WORKER_STILL_LIVE_OBSERVE_SAME_HANDLE')

    def test_nonfinite_terminal_accounting_is_preserved_as_unknown_not_zero(self):
        reg,actual,launch,failure=self.stop_fixture();failure['process_measurement']['process_tree_cpu_seconds']=float('nan')
        result=n.stopped_report(reg,launch,actual,failure,registration_sha256='e'*64,
            retained=dict(temp_bytes=10000,output_bytes=20000))
        self.assertFalse(result['accounting_complete']);self.assertEqual(result['cpu_seconds_charged'],15000)

    def test_observation_timeout_repolls_exact_same_handle_without_start_or_reset(self):
        value={'State':{'Running':True}}
        with (patch.object(n.tests,'inspect',side_effect=[n.subprocess.TimeoutExpired(['docker','inspect'],20),value]) as inspect,
            patch.object(n.time,'time',return_value=100),patch.object(n.time,'sleep') as sleep):
            self.assertIs(n.observe_same_handle('exact-existing-cid',200),value)
        self.assertEqual(inspect.call_args_list[0],inspect.call_args_list[1]);sleep.assert_called_once_with(1)

    def test_unknown_terminal_after_original_deadline_never_becomes_success(self):
        with (patch.object(n.tests,'inspect',side_effect=n.subprocess.TimeoutExpired(['docker','inspect'],20)),
            patch.object(n.time,'time',return_value=231),patch.object(n.time,'sleep',side_effect=AssertionError('no renewed wait'))):
            with self.assertRaisesRegex(QualificationError,'UNAVAILABLE_AFTER_HARD_DEADLINE'):
                n.observe_same_handle('exact-existing-cid',200)


if __name__=='__main__':unittest.main()
