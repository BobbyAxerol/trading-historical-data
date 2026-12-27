"""Tiny stdlib synthetic resource fences; no payload/codec/runtime activation."""
import os
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight.authority import DEADLINE,GIB


class A1MeterTests(unittest.TestCase):
    def facts(self):
        return dict(process_tree_cpu_seconds=10,cgroup_cpu_seconds=12,
            process_io=dict(rchar=100),temp_bytes=1000,output_bytes=2000)

    def run_guard(self,facts,**kwargs):
        return meter.fence(facts,now=DEADLINE-1000,deadline_epoch=DEADLINE,cpu_debit=20,**kwargs)

    def test_actual_cpu_io_and_prior_costs_not_reset(self):
        result=self.run_guard(self.facts(),logical_reads=50,read_debit=30)
        self.assertEqual(result['cpu_seconds_charged'],32)
        self.assertEqual(result['read_bytes_charged'],130)
        self.assertFalse(result['acceptance_pass']);self.assertFalse(result['consumer_released'])
        self.assertEqual(self.run_guard(self.facts(),logical_reads=200)['read_bytes_charged'],200)

    def test_cpu_wall_and_absolute_global_reserves(self):
        facts=self.facts();facts['cgroup_cpu_seconds']=14920
        with self.assertRaisesRegex(QualificationError,'CPU_FINALIZATION'):
            self.run_guard(facts)
        with self.assertRaisesRegex(QualificationError,'WALL_FINALIZATION'):
            meter.fence(self.facts(),now=DEADLINE-59,deadline_epoch=DEADLINE+10000)

    def test_read_output_temp_caps_and_invalid_cost_fail(self):
        for field,value,code in [('temp_bytes',64*GIB+1,'TEMP_CAP'),
            ('output_bytes',24*GIB-8*1024**2,'OUTPUT_FINALIZATION')]:
            facts=self.facts();facts[field]=value
            with self.assertRaisesRegex(QualificationError,code):self.run_guard(facts)
        with self.assertRaisesRegex(QualificationError,'ALL_READ_CAP'):
            self.run_guard(self.facts(),logical_reads=256*GIB+1)
        with self.assertRaisesRegex(QualificationError,'FINITE_NONNEGATIVE'):
            self.run_guard(self.facts(),logical_reads=float('nan'))

    def test_hardlinks_count_once_and_retained_scratch_count(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'pilot/_scratch').mkdir(parents=True)
            (root/'pilot/_scratch/spill').write_bytes(b'a'*17)
            (root/'candidate.sqlite').write_bytes(b'sql')
            (root/'part.parquet').write_bytes(b'pqt')
            os.link(root/'part.parquet',root/'part-link.parquet')
            actual=meter.allocation(root)
            self.assertEqual(actual['files'],3)
            self.assertEqual(actual['logical_bytes'],23)
            self.assertGreaterEqual(actual['temp_bytes'],20)
            self.assertGreaterEqual(actual['output_bytes'],3)

    def test_symlink_directory_and_file_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'bad').symlink_to('/tmp',target_is_directory=True)
            with self.assertRaises(QualificationError):meter.allocation(root)
            (root/'bad').unlink();(root/'file').write_bytes(b'x');(root/'bad').symlink_to(root/'file')
            with self.assertRaises(QualificationError):meter.allocation(root)

    def test_only_ephemeral_spill_may_disappear_during_stat(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'_scratch').mkdir();spill=root/'_scratch/spill'
            spill.write_bytes(b'x');part=root/'part.parquet';part.write_bytes(b'pqt')
            original=Path.lstat
            def missing_spill(path,*args,**kwargs):
                if path==spill:raise FileNotFoundError()
                return original(path,*args,**kwargs)
            with patch.object(Path,'lstat',missing_spill):
                self.assertEqual(meter.allocation(root)['logical_bytes'],3)
            def missing_part(path,*args,**kwargs):
                if path==part:raise FileNotFoundError()
                return original(path,*args,**kwargs)
            with patch.object(Path,'lstat',missing_part):
                with self.assertRaisesRegex(QualificationError,'IMMUTABLE_FILE_DISAPPEARED'):
                    meter.allocation(root)


if __name__=='__main__':unittest.main()
