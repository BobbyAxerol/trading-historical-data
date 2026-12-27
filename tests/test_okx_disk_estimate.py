import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('estimate', Path(__file__).resolve().parents[1]/'tools/okx_disk_estimate.py')
estimate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(estimate)
fspec = importlib.util.spec_from_file_location('forecast', Path(__file__).resolve().parents[1]/'tools/okx_disk_forecast.py')
forecast = importlib.util.module_from_spec(fspec)
fspec.loader.exec_module(forecast)


class OfflineEstimateTests(unittest.TestCase):
    def test_exact_shape(self):
        row = dict(instId='ETH-USDT', action='snapshot', ts='1234',
                   asks=[['0', '0', '0'], ['1.000000000000000001', '2', '3']], bids=[])
        self.assertIs(estimate.validate_record(row), row)

    def test_reject_lossy_or_unknown_values(self):
        base = dict(instId='ETH-USDT', action='update', ts='1234', asks=[], bids=[])
        for change in ({'ts': '001234'}, {'asks': [[1.5, '2', '3']]},
                       {'action': 'unknown'}, {'extra': 1}, {'bids': [['1', '2']]}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                estimate.validate_record(base | change)

    def test_finite_unique_source_set(self):
        self.assertEqual(len(estimate.SAMPLES), 8)
        self.assertEqual(len({x[2] for x in estimate.SAMPLES}), 8)
        self.assertEqual(estimate.OUTPUT_CAP, 10*1024**3)
        self.assertEqual(estimate.EXPANDED_CAP, 10*1024**3)

    def test_scope_weighted_forecast(self):
        samples = [dict(product=p, day='2026-11-01', raw_bytes=10, parquet_bytes=i+1)
                   for i, p in enumerate(forecast.MAP)]
        files = [dict(inst_type=k, scope=s, estimated_size_mb=str(i+1))
                 for i, (k, s) in enumerate(forecast.MAP.values())]
        rows = forecast.scenarios(files, samples)
        self.assertEqual(rows[0]['parquet_recent_profile_bytes'], forecast.D('104857.6'))
        self.assertEqual(rows[-1]['parquet_recent_profile_bytes'], forecast.D('3774873.6'))


if __name__ == '__main__':
    unittest.main()
