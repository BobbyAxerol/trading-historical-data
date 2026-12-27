import copy
import hashlib
import unittest
import io
import csv
from pathlib import Path
import tempfile
import zipfile
import subprocess
import sys

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_recovery import remaining_budget,check_terminal,expected_capture_cmd,decode_receipt,sample_membership
from collectors.okx.nonbook_t1_capture import PROFILES
from collectors.okx.nonbook_transport import CEILINGS


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.limits=dict(CEILINGS,cpu_seconds=5000,wall_seconds=5400,cpu_count=2,
            memory_bytes=2*1024**3,output_bytes=12*1024**3,interval_seconds=1.01)
        self.failure=dict(total_cpu_seconds_charged=212.039319)
        self.network=dict(attempts=14,charged_bytes=22808391,crosscheck_attempts=6)
        self.observation=dict(container_id='46b3e755491111362a26cd71c1ca101bf5c4af79cf988a2c9a6bd919a25cd918',
            running=False,exit_code=1,oom_killed=False,restart='no',image='fixture-image',
            cpu_nanos=2000000000,memory=2147483648,memory_swap=2147483648,pids=128,
            user='1000:1000',readonly_rootfs=True,cap_drop=['ALL'],security_opt=['no-new-privileges'],
            entrypoint=['python'],cmd_sha256=hashlib.sha256(encoded(expected_capture_cmd('a'*64))).hexdigest())
    def budget(self,**changes):
        return remaining_budget(self.limits,self.failure,self.network,deadline_epoch=1000,now=900,**changes)
    def test_keeps_all_costs_and_never_grants_execution(self):
        before=copy.deepcopy((self.limits,self.failure,self.network));result=self.budget()
        self.assertEqual(result['cpu_seconds_remaining'],4780)
        self.assertEqual(result['http_attempts_remaining'],586)
        self.assertEqual(result['response_bytes_remaining'],2*1024**3-22808391)
        self.assertEqual(result['rest_crosschecks_remaining'],18)
        self.assertFalse(result['execution_approved']);self.assertFalse(result['budgets_reset'])
        self.assertEqual(before,(self.limits,self.failure,self.network))
    def test_expired_deadline_is_not_renewed(self):
        result=remaining_budget(self.limits,self.failure,self.network,deadline_epoch=1000,now=1100)
        self.assertTrue(result['deadline_expired']);self.assertEqual(result['deadline_epoch'],1000)
        self.assertEqual(result['wall_seconds_remaining'],0)
    def test_cpu_reset_nonfinite_bool_and_overcharge_reject(self):
        for value in (True,-1,float('nan'),float('inf'),5001):
            self.failure['total_cpu_seconds_charged']=value
            with self.subTest(value=value),self.assertRaises(QualificationError):self.budget()
        self.failure['total_cpu_seconds_charged']=212.039319
        with self.assertRaises(QualificationError):self.budget(settled_cpu=212)
    def test_original_resource_ceiling_drift_or_wrong_types_reject(self):
        for key,value in (('cpu_seconds',6000),('cpu_count',3),('cpu_count',2.0),
                          ('memory_bytes',4*1024**3),('output_bytes',24*1024**3),('interval_seconds',0.5)):
            before=self.limits.copy();self.limits[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.budget()
            self.limits=before
    def test_network_counter_rollback_types_or_ceiling_reject(self):
        for key,value in (('attempts',-1),('attempts',True),('attempts',601),
                          ('charged_bytes',2*1024**3+1),('crosscheck_attempts',25)):
            before=self.network.copy();self.network[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):self.budget()
            self.network=before
    def test_only_exact_terminal_worker_source_and_resources_accepted(self):
        check_terminal(self.observation,image='fixture-image',zip_sha='a'*64)
        cases=(('running',True),('running',0),('exit_code',0),('oom_killed',True),('restart','always'),
            ('image','changed'),('memory',4*1024**3),('readonly_rootfs',False),('cap_drop',[]),
            ('cmd_sha256','b'*64),('container_id','b'*64),('user','0:0'))
        for key,value in cases:
            with self.subTest(key=key),self.assertRaises(QualificationError):
                check_terminal(dict(self.observation,**{key:value}),image='fixture-image',zip_sha='a'*64)
    def test_wrong_source_zip_changes_command_identity(self):
        self.assertNotEqual(expected_capture_cmd('a'*64),expected_capture_cmd('b'*64))

    def test_receipt_grammar_preserves_original_float_binding(self):
        raw=encoded(dict(deadline=1794468479.2531164,interval=1.01))
        self.assertEqual(encoded(decode_receipt(raw)),raw)
        for raw in (b'{"x":1,"x":2}',b'{"x":NaN}',b'{"x":Infinity}'):
            with self.subTest(raw=raw),self.assertRaises(ValueError):decode_receipt(raw)

    def test_cli_has_no_execution_mode_and_requires_explicit_check(self):
        tool=Path(__file__).resolve().parents[1]/'tools/plan_okx_nonbook_recovery.py'
        for args in ([],['--check','--run-approved'],['--check','--resume-approved']):
            with self.subTest(args=args):
                result=subprocess.run([sys.executable,'-I','-B',str(tool),*args],
                    capture_output=True,text=True,timeout=5)
                self.assertEqual(result.returncode,2)
                self.assertIn('usage:',result.stderr)
                self.assertNotIn('Traceback',result.stderr)

    def test_sample_membership_requires_exact_raw_csv_row_and_is_bounded(self):
        values=['ETH-USD-270326-2500-C','1','buy','0.1','53','1793462400278','0']
        body=io.StringIO(newline='');writer=csv.writer(body);writer.writerow(PROFILES['1'].header);writer.writerow(values)
        sample=dict(zip(PROFILES['1'].header,values));charged=[]
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'source.zip'
            with zipfile.ZipFile(path,'w') as archive:archive.writestr('public.csv',body.getvalue())
            result=sample_membership(path,dict(module='1'),sample,guard=lambda:None,charge=charged.append)
            self.assertTrue(result['verified']);self.assertGreater(sum(charged),0)
            with self.assertRaisesRegex(QualificationError,'NOT_IN_ARCHIVE'):
                sample_membership(path,dict(module='1'),dict(sample,size='54'),guard=lambda:None,charge=lambda n:None)
            with self.assertRaisesRegex(QualificationError,'EXPANSION_CAP'):
                sample_membership(path,dict(module='1'),sample,guard=lambda:None,charge=lambda n:None,expanded_cap=1)


if __name__=='__main__':unittest.main()
