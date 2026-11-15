"""Tiny stdlib policy fixtures, never native/profile/data acceptance."""
from copy import deepcopy
from pathlib import Path
import ast
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_digest_packet as p


class DigestPacketTests(unittest.TestCase):
    def selected(self):
        rows=(1946,1937,1947,1943,1940,33076,1917,32383)
        return [dict(group=group,artifact=dict(relative='numeric/'+str(i),root='/t1/numeric/'+str(i)),
            part=dict(rows=count,bytes=100)) for i,(group,count) in enumerate(zip(sorted(p.GROUPS),rows))]

    def test_fixed_original_master_and_all_old_costs(self):
        p.admission(p.PREP_STARTED);p.admission(p.DEADLINE-p.WORKER_WALL-61)
        self.assertEqual(p.DEADLINE,1794763840)
        self.assertEqual(p.PRIOR['cpu_seconds'],74404.365589)
        self.assertEqual(p.PRIOR['older_read_tail'],'UNKNOWN_RETAINED')
        self.assertLess(p.PRIOR['cpu_seconds']+p.CAPS['cpu_seconds'],110000)

    def test_full_window_no_rolling_or_expired_admission(self):
        for now in (p.PREP_STARTED-1,p.DEADLINE-p.WORKER_WALL-60,p.DEADLINE,float('nan'),float('inf'),True):
            with self.assertRaises(QualificationError):p.admission(now)

    def test_no_get_db_publication_retry_or_old_budget_reset(self):
        value=p.policy()
        self.assertEqual(value['max_starts'],1);self.assertEqual(value['retries'],0)
        self.assertEqual(value['network_gets'],0)
        for key in ('original_db_access','measurement_db_access','publish','prior_budgets_reset'):self.assertIs(value[key],False)
        self.assertEqual(value['read_debit'],384*p.MIB)

    def test_exact_eight_whole_part_denominator(self):
        selected=self.selected();self.assertEqual(p.selected(selected),selected)
        for mutate in ('group','rows','path','large'):
            bad=deepcopy(selected)
            if mutate=='group':bad[0]['group']=bad[1]['group']
            elif mutate=='rows':bad[0]['part']['rows']+=1
            elif mutate=='path':bad[0]['artifact']['relative']='../escape'
            else:bad[0]['part']['bytes']=16*p.MIB+1
            with self.assertRaises(QualificationError):p.selected(bad)

    def test_mismatched_fixed_mount_target_refused(self):
        bad=self.selected();bad[0]['artifact']['root']='/other/input'
        with self.assertRaises(QualificationError):p.selected(bad)

    def actual(self):
        return dict(Id='ed0f49a5a7ab04edee506549439adc5a2ad966501abd8d5771a63f9336f5bd95',
            State=dict(Status='exited',Running=False,Pid=0,ExitCode=1,OOMKilled=False),RestartCount=0)

    def test_failed_dr3_is_cost_predecessor_never_data_pass(self):
        value=p.predecessor(dict(cpu_seconds_charged=p.PRIOR['cpu_seconds']),self.actual())
        self.assertFalse(value['dr3_accepted']);self.assertTrue(value['prior_starts_consumed'])

    def test_running_oom_restart_wrong_id_or_forged_debit_rejected(self):
        for key,value in (('Running',True),('Pid',1),('ExitCode',0),('OOMKilled',True)):
            actual=self.actual();actual['State'][key]=value
            with self.assertRaises(QualificationError):p.predecessor(dict(cpu_seconds_charged=p.PRIOR['cpu_seconds']),actual)
        with self.assertRaises(QualificationError):p.predecessor(dict(cpu_seconds_charged=0),self.actual())
        actual=self.actual();actual['RestartCount']=1
        with self.assertRaises(QualificationError):p.predecessor(dict(cpu_seconds_charged=p.PRIOR['cpu_seconds']),actual)

    def test_native_imports_only_in_matching_worker_or_test_functions(self):
        root=Path(__file__).resolve().parents[1]
        for name in ('tools/okx_overnight/a1_digest_control.py','tools/okx_overnight/a1_digest_measurement.py'):
            tree=ast.parse((root/name).read_bytes())
            for node in tree.body:
                if isinstance(node,ast.Import):self.assertFalse(any(v.name.split('.')[0] in ('pyarrow','duckdb','pandas') for v in node.names))
                if isinstance(node,ast.ImportFrom):self.assertNotIn((node.module or '').split('.')[0],('pyarrow','duckdb','pandas'))


if __name__=='__main__':unittest.main()
