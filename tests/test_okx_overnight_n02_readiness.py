"""Tiny metadata/estimate fixtures; no Arrow, live store, test slot or network."""
import copy
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n02_readiness as gate
from tools.okx_overnight import authority as a
from tools.okx_overnight.control import bootstrap
from tools.run_okx_nonbook_t1_20261112 import IMAGE


class N02ReadinessTests(unittest.TestCase):
    def fixture(self,running=True):
        reg=dict(source_zip_sha256='a'*64,deadline_amendment=dict(deadline_epoch=a.ACTIVATED+28800))
        docker=dict(Id='b'*64,Image=IMAGE,RestartCount=0,
            State=dict(Running=running,Status='running' if running else 'exited',ExitCode=0,
                OOMKilled=False,Dead=False,Paused=False,Restarting=False,Error='',
                StartedAt='2026-11-13T01:51:15.392500015Z',FinishedAt='2026-11-13T02:00:00.000000000Z'),
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=2*a.GIB,
                MemorySwap=2*a.GIB,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],SecurityOpt=['no-new-privileges']),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=bootstrap('a'*64)))
        return docker,reg,dict(container_id='b'*64)

    def test_running_returns_wait_not_acceptance(self):
        result=gate.terminal(*self.fixture())
        self.assertEqual(result['status'],'WAIT_248_AND_ACTUAL_CLEAN_EXIT')
        self.assertEqual(result['payload_read_bytes'],0);self.assertFalse(result['execution_approved'])

    def test_oom_restart_wrong_source_and_nonzero_exit_refused(self):
        for field,value in (('OOMKilled',True),('ExitCode',1),('Error','bad')):
            docker,reg,launch=self.fixture(False);docker['State'][field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):gate.terminal(docker,reg,launch)
        docker,reg,launch=self.fixture();docker['RestartCount']=1
        with self.assertRaises(QualificationError):gate.terminal(docker,reg,launch)
        docker,reg,launch=self.fixture();docker['Config']['Cmd']=bootstrap('c'*64)
        with self.assertRaises(QualificationError):gate.terminal(docker,reg,launch)

    def test_clean_exit_is_only_precondition_not_data_pass(self):
        self.assertEqual(gate.terminal(*self.fixture(False))['status'],'N01_CLEAN_EXIT_VERIFY248_NEXT')

    def measured(self):
        groups={str(n):dict(rows=100000,parts=100) for n in range(8)}
        pilot={str(n):dict(scope='FULL_PIPELINE_MEASUREMENT_ONLY_NOT_ACCEPTANCE',rows=1000,parts=1,
            cpu_seconds=.01,read_bytes=1000,temp_bytes=1000,output_bytes=1000) for n in range(8)}
        return groups,pilot

    def test_fit_keeps_reserves_and_not_source_acceptance(self):
        result=gate.fit_estimate(*self.measured(),already_cpu=10)
        self.assertEqual(result['estimated_totals']['cpu_seconds'],626)
        self.assertFalse(result['source_accepted']);self.assertFalse(result['execution_approved'])
        self.assertEqual(result['blocking_resources'],[])

    def test_slow_or_oversize_pilot_stops_without_cap_growth(self):
        groups,pilot=self.measured();pilot['0']['cpu_seconds']=100
        self.assertIn('cpu_seconds',gate.fit_estimate(groups,pilot)['blocking_resources'])
        pilot['0']['temp_bytes']=a.GIB
        self.assertIn('temp_bytes',gate.fit_estimate(groups,pilot)['blocking_resources'])
        pilot.pop('7')
        with self.assertRaises(QualificationError):gate.fit_estimate(groups,pilot)

    def split_measured(self):
        groups,pilot=self.measured()
        for key in groups:
            groups[key]['parquet_bytes']=10000
            pilot[key].update(read_bytes=3100,source_part_read_bytes=3000)
        return groups,pilot

    def test_whole_shard_hash_scales_by_shard_bytes_not_sampled_rows(self):
        groups,pilot=self.split_measured()
        result=gate.fit_estimate(groups,pilot,already_reads=12345)
        # Per group: 2 * (3*10000 source bytes + 100*100 residual).
        self.assertEqual(result['estimated_totals']['read_bytes'],
            8*80000+12345+4*a.GIB)
        self.assertEqual(result['read_model'],
            'WHOLE_SHARD_BYTES_PLUS_SCALED_PIPELINE_RESIDUAL_V2')
        self.assertEqual(result['multiplier'],2)
        self.assertFalse(result['execution_approved'])
        self.assertFalse(result['source_accepted'])

    def test_split_model_keeps_all_prior_cpu_io_and_output_debits(self):
        groups,pilot=self.split_measured()
        base=gate.fit_estimate(groups,pilot)
        debited=gate.fit_estimate(groups,pilot,already_cpu=77,already_reads=1234,already_output=4567)
        for key,delta in (('cpu_seconds',77),('read_bytes',1234),('output_bytes',4567)):
            self.assertEqual(debited['estimated_totals'][key]-base['estimated_totals'][key],delta)

    def test_old_measurements_stay_legacy_and_are_not_reinterpreted(self):
        groups,pilot=self.measured()
        result=gate.fit_estimate(groups,pilot)
        self.assertEqual(result['read_model'],'LEGACY_MAX_ROW_PART_SCALE_V1')
        self.assertEqual(result['estimated_totals']['read_bytes'],8*2*100*1000+4*a.GIB)

    def test_partial_impossible_or_noninteger_read_components_refused(self):
        for bad in (-1,0,True,3000.0,3101,30001):
            groups,pilot=self.split_measured();pilot['0']['source_part_read_bytes']=bad
            with self.subTest(bad=bad),self.assertRaises(QualificationError):
                gate.fit_estimate(groups,pilot)
        groups,pilot=self.split_measured();pilot['0'].pop('source_part_read_bytes')
        with self.assertRaisesRegex(QualificationError,'MIXED_READ'):
            gate.fit_estimate(groups,pilot)
        groups,pilot=self.split_measured();groups['0']['parquet_bytes']=999
        with self.assertRaisesRegex(QualificationError,'READ_COMPONENT'):
            gate.fit_estimate(groups,pilot)

    def test_residual_pipeline_reads_still_block_fit_when_large(self):
        groups,pilot=self.split_measured();pilot['0']['read_bytes']=2*a.GIB
        result=gate.fit_estimate(groups,pilot)
        self.assertIn('read_bytes',result['blocking_resources'])
        self.assertEqual(result['status'],'STOP_A1_ESTIMATE_EXCEEDS_CAP')


if __name__=='__main__':unittest.main()
