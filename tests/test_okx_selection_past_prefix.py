"""Reader regressions with an independent prefix oracle; no market payload."""
import copy
import datetime as dt
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from collectors.okx.native_presence_acceptance import NativePresenceOracle, DAY, MINUTE
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_history import OkxHistoryUnavailable
from loaders.okx_selection import IDENTITY_BASIS, POLICY
from loaders.okx_derivative_books import native_profile
from tests import test_okx_h07_expiry_selection_boundaries as selection_fixtures

START = 1791158400000
NAMES = ('ETH-USD-261127-80-C', 'ETH-USD-261127-120-P', 'ETH-USD-261127-150-C')


class PastPrefixSelectionTests(unittest.TestCase):
    def fixture(self, root, *, offsets=(0, 1)):
        core = dict(native_selection=dict(policy=POLICY, identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False, book_snapshot_sha256='b'*64))
        book = dict(instruments={name: dict(segments=[]) for name in NAMES})
        days = []
        for offset in offsets:
            day = START+offset*DAY
            date = dt.datetime.fromtimestamp(day/1000, dt.timezone.utc).date().isoformat()
            document = dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS', profile=native_profile(),
                logical_readback='PASS', start_ms=day, end_ms=day+DAY,
                members={name: dict(status='PASS', first_ms=day+2, last_ms=day+DAY-1,
                    snapshots=[dict(ts_ms=day+2)]) for name in NAMES})
            path = root/('ETH-USD-optionchain-'+date+'.json')
            atomic_json(path, document)
            ref = dict(path=path.name, sha256=sha(path))
            for item in book['instruments'].values(): item['segments'].append(ref)
            days.append((document, path, ref))
        return core, book, days

    def update(self, day):
        document, path, ref = day
        atomic_json(path, document)
        ref['sha256'] = sha(path)

    def select(self, root, fixture, at, **kwargs):
        return selection_fixtures.H07ExpirySelectionTests().call(root, fixture, at, **kwargs)

    def test_known_contracts_survive_midnight_before_todays_first_push(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root); result=self.select(root,f,START+DAY)
            self.assertEqual([r['instrument'] for r in result['instruments']], list(NAMES[:2]))
            self.assertTrue(all(r['first_observed_ms']==START+2 for r in result['instruments']))
            self.assertTrue(all(r['observed_in_day_from_ms']==START+DAY+2 for r in result['instruments']))
            self.assertEqual(result['book_payload_bytes_read'],0)

    def test_first_day_future_members_are_still_excluded(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root)
            self.assertEqual(self.select(root,f,START)['instruments'], [])
            with self.assertRaisesRegex(OkxHistoryUnavailable, 'ABSENT_FUTURE'):
                self.select(root,f,START,held_instruments=[NAMES[-1]],hold_end=START+MINUTE)

    def test_current_day_absence_is_not_delisting_but_blocks_held_coverage(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root); del f[2][1][0]['members'][NAMES[0]]; self.update(f[2][1])
            result=self.select(root,f,START+DAY)
            known=next(r for r in result['instruments'] if r['instrument']==NAMES[0])
            self.assertIsNone(known['observed_in_day_from_ms'])
            with self.assertRaisesRegex(OkxHistoryUnavailable,'DAY_GAP'):
                self.select(root,f,START+DAY,held_instruments=[NAMES[0]],hold_end=START+DAY+MINUTE)

    def test_previous_day_seed_preserves_outside_band_held_leg(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root)
            result=self.select(root,f,START+DAY,held_instruments=[NAMES[-1]],hold_end=START+DAY+MINUTE)
            held=next(r for r in result['instruments'] if r['instrument']==NAMES[-1])
            self.assertTrue(held['held_pin']); self.assertFalse(held['entry_eligible'])
            proof=result['held_coverage'][NAMES[-1]]
            self.assertEqual((proof['source_days'],proof['bootstrap_preroll_days']), (1,1))
            self.assertFalse(proof['payload_rehashed'])
            self.assertFalse(proof['quote_freshness_through_interval_proven'])

    def test_future_only_or_missing_seed_cannot_qualify_held_inventory(self):
        for snapshots in ([], [dict(ts_ms=START+DAY-1)]):
            with self.subTest(snapshots=snapshots), tempfile.TemporaryDirectory() as folder:
                root=Path(folder); f=self.fixture(root)
                f[2][0][0]['members'][NAMES[-1]]['snapshots']=copy.deepcopy(snapshots)
                self.update(f[2][0])
                with self.assertRaisesRegex(OkxHistoryUnavailable,'PAST_BOOTSTRAP'):
                    self.select(root,f,START+1000,held_instruments=[NAMES[-1]],hold_end=START+MINUTE)

    def test_missing_member_day_between_seed_and_hold_is_not_skipped(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root, offsets=(0,1,2))
            del f[2][1][0]['members'][NAMES[-1]]; self.update(f[2][1])
            f[2][2][0]['members'][NAMES[-1]]['snapshots']=[]; self.update(f[2][2])
            with self.assertRaisesRegex(OkxHistoryUnavailable,'DAY_GAP'):
                self.select(root,f,START+2*DAY,held_instruments=[NAMES[-1]],hold_end=START+2*DAY+MINUTE)

    def test_missing_entire_day_does_not_bridge_presence(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root, offsets=(0,2))
            with self.assertRaisesRegex(OkxHistoryUnavailable,'PRESENCE_DAY_GAP'):
                self.select(root,f,START+2*DAY)

    def test_past_binding_or_hash_drift_fails_before_selection(self):
        for kind in ('binding','hash','timestamp'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as folder:
                root=Path(folder); f=self.fixture(root)
                if kind=='binding': f[1]['instruments'][NAMES[0]]['segments'].pop(0)
                elif kind=='hash': f[2][0][1].write_bytes(f[2][0][1].read_bytes()+b' ')
                else:
                    f[2][0][0]['members'][NAMES[0]]['first_ms']=float(START+2); self.update(f[2][0])
                with self.assertRaises(Exception): self.select(root,f,START+DAY)

    def test_reader_agrees_with_independent_two_day_oracle(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); f=self.fixture(root)
            oracle=NativePresenceOracle(reference_pin='a'*64,book_pin='b'*64,guard=lambda:None)
            for document, _, ref in f[2]: oracle.observe(document,day_reference=ref,book=f[1])
            rows=[dict(venue='OKX',instrument='ETH-USD',series_kind='index',bar='1m',price_role='INDEX',
                event_ts_ms=START+DAY+(i-1)*MINUTE,known_from_ms=START+DAY+i*MINUTE,
                **{key:Decimal('100') for key in ('open','high','low','close')}) for i in range(6)]
            from loaders.okx_replay import _utc_ms
            report=oracle.check_day(rows,start_ms=START+DAY,end_ms=START+DAY+6*MINUTE,
                probe=lambda **request:self.select(root,f,_utc_ms(request['as_of'])))
            self.assertEqual([v['selected'] for v in report['reader_comparisons']], [2]*4)
            self.assertFalse(report['full_h07_accepted'])


if __name__=='__main__': unittest.main()
