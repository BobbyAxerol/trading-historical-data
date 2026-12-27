"""Successor authority/clock/profile/reader regression; synthetic inputs only."""
import ast
import copy
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_complete as p, a1_complete_control as c
from tools.okx_overnight import a1_complete_publish as pub, n03_probe


class CompleteTests(unittest.TestCase):
    def test_clock_is_first_approved_preparation_not_worker_start(self):
        self.assertEqual(p.DEADLINE-p.STARTED,48*3600)
        self.assertEqual(p.DEADLINE,1794902769)
        self.assertEqual(n03_probe.execution_settings('A1-COMPLETE')['deadline'],p.DEADLINE)

    def test_new_and_old_costs_separate_and_inclusive(self):
        self.assertEqual(p.PREP_CPU+p.FIXTURE_CPU+p.CONTROL_CPU+p.PUBLICATION_CPU+p.WORKER_CPU,140000)
        self.assertLessEqual(p.PRIOR['cpu_seconds']+p.CAPS['cpu_seconds'],220000)
        self.assertLessEqual(p.PRIOR['temp_bytes']+p.CAPS['temp_bytes'],192*p.GIB)
        self.assertLessEqual(p.PRIOR['output_bytes']+p.CAPS['output_bytes'],28*p.GIB)
        self.assertEqual(p.PRIOR['older_read_tail'],'UNKNOWN_RETAINED')
        self.assertEqual(p.WORKER_CAPS['read_bytes']+p.PREP_READ+p.FIXTURE_READ+p.CONTROL_READ+p.PUBLICATION_READ,2*1024*p.GIB)

    def model(self):
        return dict(planning_envelope_fits=True,evidence_sha256=p.cost.PINS,
            prior_costs=p.PRIOR,projected=dict(cpu_seconds=129010,wall_seconds=158870,
                read_bytes=1800*p.GIB,temp_bytes=113*p.GIB,output_bytes=19*p.GIB))

    def test_fit_retains_all_stage_wall_and_actual_clock(self):
        p.admission(self.model(),now=p.STARTED+1)
        for now in (p.STARTED-1,p.DEADLINE-900,p.STARTED+45000,float('nan')):
            with self.subTest(now=now),self.assertRaises(QualificationError):p.admission(self.model(),now=now)

    def test_no_cost_or_manifest_relaxation(self):
        for key in p.CAPS:
            m=copy.deepcopy(self.model());m['projected'][key]=p.CAPS[key]+1
            with self.subTest(key=key),self.assertRaises(QualificationError):p.admission(m,now=p.STARTED+1)
        for key in ('prior_costs','evidence_sha256'):
            m=copy.deepcopy(self.model());m[key]={}
            with self.assertRaises(QualificationError):p.admission(m,now=p.STARTED+1)

    def test_fail_stops_every_transition(self):
        for phase in ('fixture','full','publication'):
            self.assertEqual(p.next_stage(phase,passed=False,full_starts=0),'STOP_RETAINED')
        self.assertEqual(p.next_stage('fixture',passed=True,full_starts=0),'full')
        self.assertEqual(p.next_stage('full',passed=True,full_starts=1),'publication')
        self.assertEqual(p.next_stage('publication',passed=True,full_starts=1),'complete')

    def test_no_second_full_or_publication_without_full(self):
        for phase,count in (('fixture',1),('full',0),('publication',0),('full',2)):
            with self.assertRaises(QualificationError):p.next_stage(phase,passed=True,full_starts=count)

    def test_exact_offline_profiles_no_new_image_or_writable_input(self):
        for mode in ('fixture','full'):
            args=c.argv(dict(source_zip_sha256='a'*64),mode)
            self.assertEqual(args[args.index('--network')+1],'none')
            self.assertEqual(args[args.index('--pull')+1],'never')
            self.assertEqual(args[args.index('--memory')+1],str(4*p.GIB))
            self.assertEqual(args[args.index('--cpus')+1],'2')
            self.assertIn('--read-only',args);self.assertIn('--cap-drop',args)
            for _,destination,rw in c.bindings(mode):
                if destination not in ('/out','/worker-tmp'):self.assertFalse(rw)
            ast.parse(c.bootstrap('a'*64,mode)[-1])

    def test_explicit_frozen_reader_not_current_h07_equality(self):
        program=pub.reader_program(Path('/p/reader.whl'),Path('/source'))
        ast.parse(program)
        self.assertIn('2.3.3',program);self.assertIn('24.0.0',program)
        self.assertNotIn('pip',program)
        self.assertEqual(p.PREFIX_ROWS,27876073)
        self.assertEqual(p.ROWS,145113167)

    def test_success_cannot_be_manufactured_from_missing_or_old_receipt(self):
        for status in ('DR3_FULL_ACCEPTANCE_AND_BENCHMARK_PASS','A1_COMPLETE_STOP_RETAINED'):
            with self.assertRaises(QualificationError):p.accepted(dict(status=status))

    def test_native_profile_separate_from_historical_dr3(self):
        value=n03_probe.execution_settings('A1-COMPLETE')
        self.assertIn('hmda1complete',value['cgroup'])
        self.assertIn('A1-COMPLETE',str(value['private']))
        self.assertNotEqual(value,n03_probe.execution_settings('DR3-P1'))

    def test_register_and_publisher_are_explicit_successor_not_old_run_retry(self):
        import inspect
        text=inspect.getsource(c)
        self.assertIn('COMPLETE_NO_CONSUMED_START_RETRY',text)
        self.assertIn('COMPLETE_ONE_FULL_ONLY',text)
        self.assertIn('COMPLETE_EXACT_ONE_DATASET_CAS',text)
        self.assertNotIn('docker\',\'build',text)


if __name__=='__main__':unittest.main()
