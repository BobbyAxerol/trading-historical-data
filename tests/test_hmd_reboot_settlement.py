import gzip
import hashlib
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec=importlib.util.spec_from_file_location('reboot',Path(__file__).resolve().parents[1]/'tools/settle_hmd_reboot_20261110.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)


class RebootSettlementTests(unittest.TestCase):
    def fixture(self,**changes):
        args=dict(before=dict(cpu_seconds=100,wall_seconds=200,expanded_bytes=1000),
                  started='2026-11-10T13:00:00Z',finished='2026-11-10T13:01:00Z',
                  completed_expanded=200,full_pending_expanded=500,
                  observed_expanded=1500,observed_cpu=200)
        args.update(changes);return args
    def test_whole_quota_lifetime_and_probe_caps_debited(self):
        d=m.bounds(**self.fixture())
        self.assertEqual(d['cpu_seconds'],122+m.PROBE_CPU)
        self.assertEqual(d['wall_seconds'],60+m.PROBE_WALL)
        self.assertEqual(d['expanded_bytes'],2200)
    def test_actual_docker_nanosecond_timestamps_on_host_python(self):
        d=m.bounds(**self.fixture(started='2026-11-10T13:15:45.193271175Z',
                                 finished='2026-11-10T14:12:26.526389907Z'))
        self.assertEqual(d['lost_attempt_wall_bound'],3402)
        self.assertEqual(d['lost_attempt_cpu_bound'],6806)
    def test_no_understatement_against_durable_progress(self):
        for change in [dict(observed_expanded=1701),dict(observed_cpu=223)]:
            with self.assertRaises(ValueError):m.bounds(**self.fixture(**change))
    def test_invalid_times_and_unbounded_expansion_rejected(self):
        for change in [dict(finished='2026-11-10T12:00:00Z'),
                       dict(full_pending_expanded=0),dict(completed_expanded=-1),
                       dict(full_pending_expanded=m.PROBE_EXPANDED_CAP+1)]:
            with self.assertRaises(ValueError):m.bounds(**self.fixture(**change))
    def test_exact_gzip_full_read_crc_and_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'source.gz';p.write_bytes(gzip.compress(b'unchanged\n'*100))
            h=hashlib.sha256(p.read_bytes()).hexdigest()
            self.assertEqual(m.gzip_size(p,h,p.stat().st_size),1000)
            with self.assertRaises(RuntimeError):m.gzip_size(p,'0'*64,p.stat().st_size)
            with self.assertRaises(RuntimeError):m.gzip_size(p,h,p.stat().st_size,limit=100)
    def test_corrupt_gzip_rejected_not_counted_as_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'bad.gz';p.write_bytes(gzip.compress(b'row\n')[:-5])
            with self.assertRaises((EOFError,OSError)):
                m.gzip_size(p,hashlib.sha256(p.read_bytes()).hexdigest(),p.stat().st_size)


if __name__=='__main__':unittest.main()
