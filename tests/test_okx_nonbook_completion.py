"""Tiny stdlib completion-gate fixtures, never a production acceptance scan."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_completion import R3_ID,PINS,inspect_completion,observation
from collectors.okx.nonbook_r3 import r3_cmd
from collectors.okx.numeric_archive import sha


class CompletionTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);self.root=Path(temporary.name)
        self.tasks=[dict(logical_file_key=f'{n:064x}',module='1' if n//31<6 else '2',
            inst_type=('FUTURES','OPTION','SPOT','SPOT','SWAP','SWAP','FUTURES','OPTION')[n//31],
            scope=('ETH-USD','ETH-USD','BETH-ETH','ETH-USDT','ETH-USD','ETH-USDT','ETH-USD','ETH-USD')[n//31])
            for n in range(248)]
        self.pilot=[self.tasks[n]['logical_file_key'] for n in range(0,248,31)]
        self.order=self.pilot+[t['logical_file_key'] for t in self.tasks if t['logical_file_key'] not in self.pilot]
        self.refs=[dict(logical_file_key=k,rows=10,parts=1,duplicates=0,conflicting_revisions=0) for k in self.order]
        self.write('registration.json',dict(tasks=self.tasks,pilot_file_keys=self.pilot))
        self.write('recovery-r3-registration.json',dict(deadline_epoch=5000))
        self.write('recovery-r3-deadline-amendment.json',{})
        (self.root/'recovery-r3-source.zip').write_bytes(b'CODE_FIXTURE')
        self.write('recovery-r2-checkpoint.json',dict(files=self.refs[:87]))
        self.write('recovery-r2-qualification.json',dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS',
            numeric=self.refs[:8]))
        self.write('recovery-r3-progress.json',dict(total_cpu_seconds_charged=1200,updated_at='FIXTURE'))
        self.checkpoint(100)
        self.pins={name:sha(self.root/name) for name in PINS}
        self.observed=dict(container_id=R3_ID,running=True,exit_code=0,oom_killed=False,restart_count=0,
            finished_at='1970-01-01T01:00:00Z')

    def write(self,name,value):(self.root/name).write_bytes(encoded(value))
    def checkpoint(self,count):self.write('recovery-r3-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',files=self.refs[:count]))
    def inspect(self,**kwargs):return inspect_completion(self.root,self.observed,now=2000,guard=lambda:None,
        pins=self.pins,**kwargs)
    def success(self):
        self.checkpoint(248);self.observed['running']=False
        self.write('recovery-r3-result.json',dict(status='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES',files=self.refs,
            consumer_released=False,raw_deleted=0,prior_budgets_reset=False,manifest_unchanged=True,
            total_cpu_seconds_charged=4900,http_attempts=256,response_charged_bytes=34090219,captured_files=248))

    def test_running_is_wait_not_source_acceptance_or_execution_permission(self):
        before={p:p.read_bytes() for p in self.root.iterdir()}
        report=self.inspect()
        self.assertEqual(report['completed_files'],100)
        self.assertEqual(report['status'],'WAITING_FOR_CLEAN_SOURCE_COMPLETION')
        self.assertFalse(report['source_accepted']);self.assertFalse(report['consumer_released'])
        self.assertEqual((report['payload_read_bytes'],report['runtime_writes'],report['network_requests']),(0,0,0))
        self.assertEqual(before,{p:p.read_bytes() for p in self.root.iterdir()})
        self.assertFalse(report['scenario']['is_budget_or_completion_promise'])
        self.assertGreater(report['scenario']['remaining_cpu_if_current_rate_and_pilot_days_repeat'],0)

    def test_full_checkpoint_while_running_still_waits_for_clean_exit(self):
        self.success();self.observed['running']=True
        self.assertEqual(self.inspect()['status'],'WAITING_FOR_CLEAN_SOURCE_COMPLETION')

    def test_only_full_matching_clean_terminal_is_ready_not_accepted(self):
        self.success();report=self.inspect()
        self.assertEqual(report['status'],'READY_FOR_BOUNDED_ACCEPTANCE_NOT_YET_ACCEPTED')
        self.assertFalse(report['source_accepted']);self.assertFalse(report['consumer_released'])
        self.assertEqual(sum(g['completed_files'] for g in report['groups'].values()),248)

    def test_stopped_partial_oom_or_failure_never_ready_or_retried(self):
        self.observed['running']=False;self.observed['exit_code']=1
        for oom in (False,True):
            self.observed['oom_killed']=oom
            self.assertEqual(self.inspect()['status'],'BLOCKED_TERMINAL_PARTIAL_RETAIN_ALL')
        self.success();self.observed['oom_killed']=False
        self.write('recovery-r3-failure.json',dict(status='KEEP_FAILURE'))
        self.assertEqual(self.inspect()['status'],'BLOCKED_TERMINAL_PARTIAL_RETAIN_ALL')

    def test_success_without_all248_or_matching_result_refused(self):
        self.success();self.checkpoint(247)
        with self.assertRaisesRegex(QualificationError,'TERMINAL_PROOF'):self.inspect()
        self.checkpoint(248)
        path=self.root/'recovery-r3-result.json';result=json.loads(path.read_bytes());result['files']=result['files'][::-1]
        self.write(path.name,result)
        with self.assertRaisesRegex(QualificationError,'TERMINAL_PROOF'):self.inspect()

    def test_network_cpu_quota_or_manifest_drift_is_not_a_success(self):
        for field,value in (('total_cpu_seconds_charged',5001),('http_attempts',601),
                ('response_charged_bytes',2*1024**3+1),('manifest_unchanged',False),
                ('consumer_released',True),('prior_budgets_reset',True)):
            self.success();path=self.root/'recovery-r3-result.json';result=json.loads(path.read_bytes())
            result[field]=value;self.write(path.name,result)
            with self.subTest(field=field),self.assertRaises(QualificationError):self.inspect()

    def test_original_pin_prefix_conflict_and_read_cap_fail_closed(self):
        with self.assertRaisesRegex(QualificationError,'READ_CAP'):self.inspect(read_cap=1)
        self.write('registration.json',{})
        with self.assertRaisesRegex(QualificationError,'PIN'):self.inspect()

    def test_negative_boolean_or_missing_capture_accounting_is_not_success(self):
        for field,value in (('total_cpu_seconds_charged',-1),('total_cpu_seconds_charged',True),
                ('http_attempts',True),('response_charged_bytes',0),('captured_files',247)):
            self.success();path=self.root/'recovery-r3-result.json';result=json.loads(path.read_bytes())
            result[field]=value;self.write(path.name,result)
            with self.subTest(field=field),self.assertRaises(QualificationError):self.inspect()

    def test_out_of_order_prefix_or_conflict_is_not_a_checkpoint(self):
        self.write('recovery-r3-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',files=self.refs[:100][::-1]))
        with self.assertRaisesRegex(QualificationError,'PREFIX'):self.inspect()
        changed=copy.deepcopy(self.refs[:100]);changed[-1]['conflicting_revisions']=1
        self.write('recovery-r3-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',files=changed))
        with self.assertRaisesRegex(QualificationError,'CONFLICT'):self.inspect()

    def test_terminal_deadline_cannot_be_silently_refreshed(self):
        self.success();self.observed['finished_at']='1970-01-01T02:00:00Z'
        with self.assertRaisesRegex(QualificationError,'DEADLINE'):self.inspect()

    def test_observation_is_exact_and_never_leaks_environment(self):
        doc=dict(Id=R3_ID,RestartCount=0,
            Image='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45',
            State=dict(Running=True,ExitCode=0,OOMKilled=False,FinishedAt='0001-01-01T00:00:00Z'),
            Config=dict(User='1000:1000',Entrypoint=['python'],Env=['SECRET=DO_NOT_EMIT'],
                Cmd=r3_cmd(PINS['recovery-r3-source.zip'])),
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=2147483648,
                MemorySwap=2147483648,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],
                SecurityOpt=['no-new-privileges']))
        self.assertNotIn('SECRET',json.dumps(observation(doc)))
        for field,value in (('Id','other'),('RestartCount',1)):
            with self.assertRaises(QualificationError):observation(dict(doc,**{field:value}))
        changed=copy.deepcopy(doc);changed['HostConfig']['Memory']=4*1024**3
        with self.assertRaises(QualificationError):observation(changed)


if __name__=='__main__':unittest.main()
