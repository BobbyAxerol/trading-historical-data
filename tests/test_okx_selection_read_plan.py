"""Tiny size-arithmetic fixtures, NOT full-density market-data acceptance."""
import datetime as dt
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from loaders.okx_history import OkxHistoryUnavailable
from loaders.okx_selection import _metadata_read_plan
from tests import test_okx_selection_past_prefix as fixtures

MIB = 1024**2
START, DAY, NAMES = fixtures.START, fixtures.DAY, fixtures.NAMES


class SelectionReadPlanTests(unittest.TestCase):
    def plan(self, sizes, *, offset, held=False, end_offset=None, cap=None):
        references = {}
        by_path = {}
        for day, size in enumerate(sizes):
            date = dt.datetime.fromtimestamp((START+day*DAY)/1000, dt.timezone.utc).date()
            name = 'ETH-USD-optionchain-'+str(date)+'.json'
            references[name] = dict(path=name, sha256='a'*64)
            by_path[name] = size
        at = START+offset*DAY
        end = at+1 if end_offset is None else START+end_offset*DAY
        with patch.object(Path, 'stat', lambda path: SimpleNamespace(st_size=by_path[path.name])):
            return _metadata_read_plan(Path('/fixture'), references, at=at, end=end,
                held=held, max_metadata_bytes=cap)

    def test_default_admits_full_thirty_day_prefix_with_bounded_read_plan(self):
        today, prefix, needed, planned, limit = self.plan([9*MIB]*30, offset=29)
        self.assertEqual((len(prefix), needed, planned, limit), (30, [], 270*MIB, 270*MIB))
        self.assertEqual(today, prefix[-1])

    def test_explicit_small_limit_is_not_silently_increased(self):
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'METADATA_READ_BUDGET'):
            self.plan([9*MIB]*8, offset=7, cap=64*MIB)
        self.assertEqual(self.plan([9*MIB]*30, offset=29, cap=512*MIB)[-1],512*MIB)

    def test_automatic_hard_ceiling_is_not_waived(self):
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'METADATA_READ_BUDGET'):
            self.plan([18*MIB]*30, offset=29)

    def test_future_indexes_are_not_in_presence_prefix(self):
        _, prefix, needed, planned, limit = self.plan([9*MIB]*30, offset=0)
        self.assertEqual((len(prefix), needed, planned, limit), (1, [], 9*MIB, 64*MIB))

    def test_held_future_is_charged_once_including_shared_current_day(self):
        _, prefix, needed, planned, _ = self.plan([9*MIB]*30, offset=7,
            held=True, end_offset=10)
        self.assertEqual((len(prefix),len(needed),planned),(8,3,90*MIB))

    def test_real_tiny_thirty_day_reader_keeps_causal_and_hash_checks(self):
        helper = fixtures.PastPrefixSelectionTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); fixture=helper.fixture(root,offsets=range(30))
            result=helper.select(root,fixture,START+29*DAY)
            self.assertEqual([r['instrument'] for r in result['instruments']],list(NAMES[:2]))
            self.assertEqual(result['metadata_bytes_read'],result['metadata_bytes_planned'])
            self.assertEqual(result['metadata_read_budget_bytes'],64*MIB)
            first=fixture[2][0][1]; first.write_bytes(first.read_bytes()+b' ')
            with self.assertRaisesRegex(Exception,'hash/length changed'):
                helper.select(root,fixture,START+29*DAY)

    def test_invalid_explicit_limits_stay_rejected(self):
        helper=fixtures.PastPrefixSelectionTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); fixture=helper.fixture(root)
            for cap in (True,0,15*MIB,513*MIB,64.0*MIB):
                with self.subTest(cap=cap), self.assertRaisesRegex(OkxHistoryUnavailable,'BOUNDED_NATIVE'):
                    helper.select(root,fixture,START+DAY,max_metadata_bytes=cap)


if __name__ == '__main__': unittest.main()
