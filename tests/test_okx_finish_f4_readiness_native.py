"""Generated three-dataset native SDK fixtures, NOT actual F4 commissioning.

Run only in the admitted pinned image/ordinary slot. Mocked manifest pin is
limited to a synthetic temp storage; never admission for production data.
"""
import hashlib
import json
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY
from loaders.okx_venue import OHLCV_ID, DAILY_ID, METRICS_ID
from storage_manifest import write_release_manifest
from tests.test_okx_finish_f4_venue_group import run_model
from tests.test_okx_venue_reader import VenueReaderTests
from tools.okx_overnight import f_finish_f4_readiness as r


class NativeReadinessTests(unittest.TestCase):
    def prepare(self):
        case = VenueReaderTests();case.setUp();self.addCleanup(case.doCleanups)
        manifest_path = case.root/'_primus_metadata/release_manifest.json'
        entries = []
        for kind, dataset in r.VENUES:
            kinds = (kind,) if kind in {'minute', 'daily'} else (
                'open_interest', 'account_long_short', 'top_account_long_short', 'top_position_long_short')
            _, result, _ = run_model(kinds)
            case.publish([[result['rows']]], dataset=dataset,
                kind='metrics' if kind == 'open_interest' else 'bars',
                scale=18 if kind == 'daily' else 24)
            manifest = json.loads(manifest_path.read_bytes())
            entries.extend(manifest['datasets'])
        manifest['datasets'] = entries;write_release_manifest(case.root, manifest)
        return case.root.resolve(), hashlib.sha256(manifest_path.read_bytes()).hexdigest()

    def invoke(self, root, pin, *, emit=None):
        charges = [];progress = []
        with patch.object(r, 'MANIFEST', pin):
            result = r.venue_inputs(root, now_ms=30_000*DAY, guard=lambda: None,
                charge=lambda key, value: charges.append((key, value)),
                emit=emit or progress.append)
        return result, charges, progress

    def test_three_original_readers_read_each_tail_once_and_derive_all_four_metrics(self):
        root, pin = self.prepare()
        with patch.object(r.public, '_rows', wraps=r.public._rows) as read:
            result, charges, progress = self.invoke(root, pin)
        self.assertEqual(read.call_count, 3)
        self.assertEqual(result['series_counts'], {OHLCV_ID: 1, METRICS_ID: 1, DAILY_ID: 1})
        self.assertEqual(result['physical_sdk_tails'], 3)
        self.assertEqual(len(result['native_plans']), 6)
        self.assertEqual(len(progress), 3)
        self.assertTrue(any(key == 'decode_bytes' and value > 0 for key, value in charges))
        daily = next(v for v in result['native_plans'] if v['frontier']['kind'] == 'daily')
        self.assertEqual(daily['window']['end_ms']-daily['frontier']['certified_end_ms'], DAY)
        self.assertFalse(result['frontier_advanced'])
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['full_history_certified'])
        self.assertEqual(result['provider_requests'], 0)

    def test_wrong_pin_or_corrupted_physical_shard_cannot_propose_a_frontier(self):
        root, pin = self.prepare()
        with self.assertRaises(QualificationError):self.invoke(root, '0'*64)
        shard = next((root/'crypto/okx/ohlcv'/OHLCV_ID).glob('*.parquet'))
        shard.write_bytes(b'GENERATED_CORRUPT_SHARD_ONLY')
        with self.assertRaises((QualificationError, ValueError)):self.invoke(root, pin)

    def test_manifest_change_between_series_stops_without_switching_snapshot(self):
        root, pin = self.prepare();progress = []
        def change(value):
            progress.append(value)
            path = root/'_primus_metadata/release_manifest.json'
            path.write_bytes(path.read_bytes()+b' ')
        with self.assertRaises(QualificationError):self.invoke(root, pin, emit=change)
        self.assertEqual(len(progress), 1)


if __name__ == '__main__':unittest.main()
