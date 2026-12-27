"""Pure DR2 authority/result tests, never a runtime/profile qualification."""
import ast
from copy import deepcopy
from pathlib import Path
import unittest

from tools.okx_overnight import a1_dr2 as d


def packet():
    return dict(packet=d.PACKET, started_epoch=d.STARTED, deadline_epoch=d.DEADLINE,
        source_zip_sha256='a'*64, members=107, caps=d.CAPS, manifest_sha256=d.old.old.MANIFEST,
        pipeline_temp_cap=d.PIPELINE_TEMP_CAP, max_starts=1, retries=0,
        prior_budgets_reset=False, cal_receipts=d.CAL_RECEIPTS, dr1_receipts=d.cal.RECEIPTS)


def terminal():
    return dict(status='DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS', failure=None, consumer_released=False,
        result=dict(acceptance=dict(source_rows=145113167, gap_buckets=0,expected_intervals_complete=True),
            source_proof_verified=True, all248_raw_ledger_part_hashes_verified=True,
            network_requests=0,raw_deleted=0),cpu_seconds_charged=90000,read_bytes_charged=200*d.GIB,
        observed_resources=dict(temp_bytes=100*d.GIB,output_bytes=20*d.GIB),finished_epoch=d.DEADLINE-60)


def actual():
    return dict(RestartCount=0,State=dict(Status='exited',ExitCode=0,Error='',Running=False,
        OOMKilled=False,Dead=False,Restarting=False,Paused=False))


class DR2Tests(unittest.TestCase):
    def test_registered_new_packet_keeps_old_ceiling_and_earlier_deadline(self):
        self.assertIsNone(d.registered(packet(),'a'*64,107))
        self.assertEqual(d.CAPS['cpu_seconds'],110000)
        self.assertEqual(d.CAPS['temp_bytes'],128*d.GIB)
        self.assertEqual(d.DEADLINE-d.STARTED,12*3600)
        self.assertLessEqual(d.DEADLINE,d.old.DEADLINE)

    def test_cannot_repin_reset_or_add_start(self):
        for key,value in (('source_zip_sha256','c'*64),('deadline_epoch',d.DEADLINE+1),
                ('max_starts',2),('retries',1),('prior_budgets_reset',True)):
            with self.subTest(key=key):
                p=packet();p[key]=value
                with self.assertRaises(Exception):d.registered(p,'a'*64,107)

    def test_actual_full_result_only(self):
        self.assertIsNone(d.completed(actual(),terminal()))

    def test_actual_oom_or_restart_never_passes(self):
        for key in ('OOMKilled','Running','Dead','Restarting','Paused'):
            with self.subTest(key=key):
                a=actual();a['State'][key]=True
                with self.assertRaises(Exception):d.completed(a,terminal())
        a=actual();a['RestartCount']=1
        with self.assertRaises(Exception):d.completed(a,terminal())

    def test_prefix_or_partial_rows_are_not_full_acceptance(self):
        for field,value in (('source_rows',27876073),('gap_buckets',1),('expected_intervals_complete',False)):
            with self.subTest(field=field):
                t=terminal();t['result']['acceptance'][field]=value
                with self.assertRaises(Exception):d.completed(actual(),t)

    def test_past_costs_and_final_resource_caps_remain_binding(self):
        for key,value in (('cpu_seconds_charged',110001),('read_bytes_charged',256*d.GIB+1),
                ('finished_epoch',d.DEADLINE+1)):
            with self.subTest(key=key):
                t=terminal();t[key]=value
                with self.assertRaises(Exception):d.completed(actual(),t)

    def test_controller_limits_precede_heavy_imports(self):
        source=Path('tools/okx_overnight/a1_dr2_control.py').read_text()
        tree=ast.parse(source)
        run=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='run')
        self.assertIsInstance(run.body[0],ast.Assign)
        self.assertEqual(run.body[0].value.func.id,'preparation_limits')
        self.assertIn('applied_before_heavy_imports=True',source)
        self.assertIn('applied_before_worker=True',source)

    def test_bootstrap_compiles_and_rejects_unknown_pin(self):
        from tools.okx_overnight.a1_dr2_control import bootstrap
        command=bootstrap('a'*64)
        self.assertEqual(command[:3],['-I','-B','-c'])
        compile(command[3],'<dr2-bootstrap>','exec')
        self.assertIn('from tools.okx_overnight.a1_dr2_worker import inside;',command[3])
        for value in ('a'*63,'g'*64,'A'*64,None):
            with self.subTest(pin=value):
                with self.assertRaises(ValueError):bootstrap(value)

    def test_lightweight_controller_does_not_repack_source(self):
        source=Path('tools/okx_overnight/a1_dr2_control.py').read_text()
        tree=ast.parse(source)
        run=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='run')
        calls=[n for n in ast.walk(run) if isinstance(n,ast.Call)
            and isinstance(n.func,ast.Attribute) and n.func.attr=='source']
        self.assertEqual(len(calls),1)


if __name__=='__main__':unittest.main()
