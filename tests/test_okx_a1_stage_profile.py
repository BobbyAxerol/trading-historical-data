"""Tiny stdlib timer oracle. NOT native execution or performance evidence."""
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_stage_profile import StageProfile,TimedStream


class StageProfileTests(unittest.TestCase):
    def fixture(self):
        now=[0.0,0.0,0]
        profile=StageProfile(clock=lambda:now[0],cpu=lambda:now[1],reads=lambda:now[2])
        def advance(wall,cpu,reads):
            for i,value in enumerate((wall,cpu,reads)):now[i]+=value
        return profile,advance

    def test_nested_stages_are_exclusive_without_cpu_division(self):
        p,advance=self.fixture()
        with p.stage('write'):
            advance(2,1,10)
            with p.stage('sort'):advance(5,3,20)
            advance(3,2,30)
        result=p.report()
        self.assertEqual(result['write'],dict(wall_seconds=5,cpu_seconds=3,rchar_bytes=40,calls=1))
        self.assertEqual(result['sort'],dict(wall_seconds=5,cpu_seconds=3,rchar_bytes=20,calls=1))

    def test_three_nested_and_repeated_stages_do_not_double_count(self):
        p,advance=self.fixture()
        with p.stage('a'):
            advance(1,1,1)
            with p.stage('b'):
                advance(2,2,2)
                with p.stage('c'):advance(3,3,3)
        with p.stage('a'):advance(4,4,4)
        result=p.report()
        self.assertEqual([result[x]['wall_seconds'] for x in 'abc'],[5,2,3])
        self.assertEqual(sum(x['rchar_bytes'] for x in result.values()),10)
        self.assertEqual(result['a']['calls'],2)

    def test_failure_is_measured_without_being_swallowed(self):
        p,advance=self.fixture()
        with self.assertRaisesRegex(ValueError,'native failure'):
            with p.stage('sort'):
                advance(1,1,4);raise ValueError('native failure')
        self.assertEqual(p.report()['sort']['rchar_bytes'],4)

    def test_report_refuses_an_active_stage_and_bad_names(self):
        p,_=self.fixture()
        with p.stage('open'):
            with self.assertRaises(QualificationError):p.report()
        for name in ('',None,1,'x'*65):
            with self.assertRaises(QualificationError):
                with p.stage(name):pass

    def test_backward_counters_refuse(self):
        p,advance=self.fixture()
        with self.assertRaisesRegex(QualificationError,'MONOTONIC'):
            with p.stage('bad'):advance(-1,0,0)

    def test_deferred_stream_creation_next_and_close_are_all_charged(self):
        p,advance=self.fixture();calls=[]
        class Reader:
            def __init__(self):self.done=False
            def __next__(self):
                advance(3,2,12)
                if self.done:raise StopIteration
                self.done=True;return 'bounded batch'
            def close(self):advance(1,1,4);calls.append('closed')
        class Stream:
            def to_arrow_reader(self,*,batch_size):
                calls.append(batch_size);advance(2,1,8);return Reader()
        with p.stage('canonical_write_readback'):
            reader=TimedStream(Stream(),p).to_arrow_reader(batch_size=256)
            self.assertEqual(list(reader),['bounded batch'])
            advance(5,3,20);reader.close()
        result=p.report()
        self.assertEqual(calls,[256,'closed'])
        self.assertEqual(result['reconciliation_sort']['wall_seconds'],9)
        self.assertEqual(result['canonical_write_readback']['wall_seconds'],5)
        self.assertEqual(sum(v['rchar_bytes'] for v in result.values()),56)
