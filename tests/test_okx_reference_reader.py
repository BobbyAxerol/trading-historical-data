"""Offline fixtures: disjoint coverage and native-ID selection, never venue proof."""
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_derivative_books import native_profile
from loaders.okx_history import OkxHistoryUnavailable, OkxMarketHistory, interval_profiles
from loaders.okx_options import HistoricalOptionChain
from loaders.okx_selection import IDENTITY_BASIS, POLICY
from tests import test_okx_history_storage as fixtures


class IntervalReaderTests(unittest.TestCase):
    def profile(self, a, b, bar='1m'):
        return dict(kind='index', identity='ETH-USD', start_ms=a, end_ms=b, bar=bar, parts=[])

    def admit(self, refs, start, end):
        return interval_profiles({'series': refs},kind='index',identity='ETH-USD',
                                 start=start,end=end,filters={'bar':'1m'})

    def test_both_disjoint_intervals_work_without_flattening_gap(self):
        a,b=self.profile(10,20),self.profile(30,40)
        self.assertEqual(self.admit([b,a],10,20),[a])
        self.assertEqual(self.admit([b,a],30,40),[b])
        for left,right in ((19,31),(20,30),(0,20),(30,41)):
            with self.subTest(a=left,b=right),self.assertRaisesRegex(OkxHistoryUnavailable,'COVERAGE'):
                self.admit([a,b],left,right)

    def test_adjacent_ok_overlap_duplicate_invalid_role_rejected(self):
        self.assertEqual(len(self.admit([self.profile(10,20),self.profile(20,30)],10,30)),2)
        for refs in ([self.profile(10,20)]*2,[self.profile(10,20),self.profile(19,30)],
                     [self.profile(20,10)]):
            with self.assertRaisesRegex(OkxHistoryUnavailable,'OVERLAPPING'):
                self.admit(refs,10,20)
        self.assertEqual(len(self.admit([self.profile(10,20),self.profile(10,20,'1Dutc')],10,20)),1)

    def test_gap_fails_before_first_batch_even_when_numeric_parts_exist(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);fixture=fixtures.HistoryStorageTests();fixture.setup_storage(root)
            # Real numeric reader against a deliberately disjoint public fixture.
            bundle=json.loads((root/'bundle.json').read_text());p=bundle['series'][0]
            bundle['series']=[dict(p,start_ms=10,end_ms=50),dict(p,start_ms=60,end_ms=100)]
            with patch('loaders.okx_history.resolve',return_value=(bundle,'x')):
                request=fixture.request();request.pop('currencies');request.pop('rate_role')
                request.pop('native_rate_basis');request.pop('product_scope')
                iterator=OkxMarketHistory(storage_root=root).iter_batches(kind='borrow',identities=['ETH'],**request)
                with self.assertRaisesRegex(OkxHistoryUnavailable,'COVERAGE'):
                    next(iterator)

    def test_index_asof_reads_previous_completed_minute_not_future_bar(self):
        import pyarrow as pa
        at='1970-01-01T00:02:00Z'
        bundle=dict(reference_policy=dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
            availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'))
        row=dict(known_from_ms=120000,close=Decimal('100.01'))
        reader=OkxMarketHistory(storage_root='/tmp')
        with patch('loaders.okx_history.resolve',return_value=(bundle,'x')):
            with patch.object(reader,'iter_batches',return_value=iter(pa.Table.from_pylist([row]).to_batches())) as batches:
                ref=reader.index_asof(instrument='ETH-USD',as_of=at)
                self.assertEqual((ref['event_ms'],ref['known_ms'],ref['price']),(119999,120000,'100.01'))
                self.assertIn('00:01:00',batches.call_args.kwargs['start_date'])
            with patch.object(reader,'iter_batches',return_value=iter(pa.Table.from_pylist([dict(row,known_from_ms=180000)]).to_batches())):
                with self.assertRaisesRegex(OkxHistoryUnavailable,'FUTURE'):
                    reader.index_asof(instrument='ETH-USD',as_of=at)
            with patch.object(reader,'iter_batches',return_value=iter(pa.Table.from_pylist([row]).to_batches())):
                with self.assertRaisesRegex(OkxHistoryUnavailable,'STALE'):
                    reader.index_asof(instrument='ETH-USD',as_of='1970-01-01T00:02:30Z',max_reference_age_ms=100)

    def test_index_model_not_implicitly_accepted_in_old_release(self):
        with patch('loaders.okx_history.resolve',return_value=({},'x')):
            with self.assertRaisesRegex(OkxHistoryUnavailable,'MODEL_NOT_ACCEPTED'):
                OkxMarketHistory(storage_root='/tmp').index_asof(instrument='ETH-USD',as_of='2026-11-01T00:01:00Z')


class NativeSelectionTests(unittest.TestCase):
    def fixture(self,root):
        day=int(dt.datetime(2026,11,1,tzinfo=dt.timezone.utc).timestamp()*1000)
        names=['ETH-USD-261127-80-C','ETH-USD-261127-120-P','ETH-USD-261127-150-C']
        doc=dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS',profile=native_profile(),
            logical_readback='PASS_REHASHED_ALL_NUMERIC_GROUPS',start_ms=day,end_ms=day+86400000,
            members={n:dict(status='PASS',first_ms=day,last_ms=day+86400000-1,
                           snapshots=[dict(ts_ms=day)]) for n in names})
        path=root/'ETH-USD-optionchain-2026-11-01.json';atomic_json(path,doc)
        ref=dict(path=path.name,sha256=sha(path))
        book=dict(instruments={n:dict(segments=[ref]) for n in names})
        core=dict(native_selection=dict(policy=POLICY,identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False,book_snapshot_sha256='b'*64))
        reference=dict(venue='OKX',instrument='ETH-USD',role='INDEX',price='100',event_ms=day+59999,
                       known_ms=day+60000,availability='MODELED',snapshot_id='a'*64)
        return core,book,reference,names,doc,path

    def call(self,root,fixture,**kwargs):
        core,book,reference,*_=fixture
        with patch('loaders.okx_selection.resolve',return_value=(core,'a'*64)),\
             patch('loaders.okx_selection.resolve_bundle',return_value=(book,'b'*64)),\
             patch.object(OkxMarketHistory,'index_asof',return_value=reference):
            return HistoricalOptionChain(storage_root=root).select_asof(venue='OKX',underlying='ETH',
                settlement_scope='coin',as_of='2026-11-01T00:01:00Z',**kwargs)

    def test_inclusive_boundaries_both_rights_native_only_no_book_read(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);f=self.fixture(root);out=self.call(root,f)
            self.assertEqual({r['instrument'] for r in out['instruments']},set(f[3][:2]))
            self.assertEqual(out['book_payload_bytes_read'],0)
            self.assertFalse(out['historical_factor_vintages'])
            self.assertFalse(out['automatic_executable_full_chain'])

    def test_held_outside_corridor_retained_and_missing_day_blocks(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);f=self.fixture(root);name=f[3][-1]
            out=self.call(root,f,held_instruments=[name],hold_end='2026-11-01T00:02:00Z')
            row=next(r for r in out['instruments'] if r['instrument']==name)
            self.assertTrue(row['held_pin']);self.assertFalse(row['entry_eligible'])
            self.assertFalse(out['held_coverage'][name]['quote_freshness_through_interval_proven'])
            with self.assertRaisesRegex(OkxHistoryUnavailable,'DAY_GAP'):
                self.call(root,f,held_instruments=[name],hold_end='2026-11-02T00:02:00Z')

    def test_held_missing_expiry_and_unqualified_bootstrap_block(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);f=self.fixture(root);name=f[3][-1]
            with self.assertRaisesRegex(OkxHistoryUnavailable,'ABSENT'):
                self.call(root,f,held_instruments=['ETH-USD-261127-200-C'],hold_end='2026-11-01T00:02:00Z')
            with self.assertRaisesRegex(OkxHistoryUnavailable,'EXPIRY'):
                self.call(root,f,held_instruments=[name],hold_end='2026-11-28T00:00:00Z')
            f[4]['members'][name]['snapshots']=[];atomic_json(f[5],f[4]);f[1]['instruments'][name]['segments'][0]['sha256']=sha(f[5])
            # The shared reference object binds all members to this same changed fixture.
            with self.assertRaisesRegex(OkxHistoryUnavailable,'BOOTSTRAP'):
                self.call(root,f,held_instruments=[name],hold_end='2026-11-01T00:02:00Z')

    def test_old_core_release_and_book_pin_drift_never_enable_preset(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);f=self.fixture(root)
            f[0]['native_selection']['book_snapshot_sha256']='c'*64
            with self.assertRaisesRegex(OkxHistoryUnavailable,'SNAPSHOT_MISMATCH'):
                self.call(root,f)
            f[0].clear()
            with self.assertRaisesRegex(OkxHistoryUnavailable,'NOT_RELEASED'):
                self.call(root,f)

    def test_source_metadata_mutation_and_unbounded_held_request_reject(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);f=self.fixture(root)
            with self.assertRaisesRegex(OkxHistoryUnavailable,'EXPLICIT_HELD'):
                self.call(root,f,held_instruments=[f[3][0]])
            f[5].write_bytes(f[5].read_bytes()+b' ')
            with self.assertRaises(Exception):
                self.call(root,f)
