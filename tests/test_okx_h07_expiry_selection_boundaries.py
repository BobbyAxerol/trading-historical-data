"""Tiny native selection boundary fixtures; no payload/factor/venue proof."""
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_derivative_books import derivative_identity, native_profile
from loaders.okx_history import OkxHistoryUnavailable
from loaders.okx_options import HistoricalOptionChain
from loaders.okx_selection import IDENTITY_BASIS, POLICY


class H07ExpirySelectionTests(unittest.TestCase):
    day = 1791158400000  # 05Oct2026 00:00UTC
    expiry = day + 8*3600000

    def fixture(self, root):
        names = ['ETH-USD-261005-80-C', 'ETH-USD-261005-120-P', 'ETH-USD-261005-150-C']
        doc = dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS', profile=native_profile(),
            logical_readback='PASS_REHASHED_ALL_NUMERIC_GROUPS', start_ms=self.day,
            end_ms=self.day+86400000, members={name: dict(status='PASS',
                first_ms=self.day+7, last_ms=self.expiry+16079,
                snapshots=[dict(ts_ms=self.day+7)]) for name in names})
        path = root/'ETH-USD-optionchain-2026-10-05.json'; atomic_json(path, doc)
        ref = dict(path=path.name, sha256=sha(path))
        book = dict(instruments={name: dict(segments=[ref]) for name in names})
        core = dict(native_selection=dict(policy=POLICY, identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False, book_snapshot_sha256='b'*64))
        return core, book, names, doc, path, ref

    def call(self, root, values, at, **kwargs):
        stamp = lambda ms: dt.datetime.fromtimestamp(ms/1000, dt.timezone.utc).isoformat()
        known = at//60000*60000
        reference = dict(venue='OKX', instrument='ETH-USD', role='INDEX', price='100',
            event_ms=known-1, known_ms=known,
            availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION', snapshot_id='a'*64)
        if 'hold_end' in kwargs: kwargs['hold_end'] = stamp(kwargs['hold_end'])
        with (patch('loaders.okx_selection.resolve', return_value=(values[0], 'a'*64)),
            patch('loaders.okx_selection.resolve_bundle', return_value=(values[1], 'b'*64)),
            patch('loaders.okx_selection.OkxMarketHistory.index_asof', return_value=reference)):
            return HistoricalOptionChain(storage_root=root).select_asof(venue='OKX', underlying='ETH',
                settlement_scope='coin', as_of=stamp(at), **kwargs)

    def test_inclusive_atm_boundaries_both_rights_before_expiry(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); values=self.fixture(root); result=self.call(root,values,self.expiry-1)
            self.assertEqual({r['instrument'] for r in result['instruments']},set(values[2][:2]))
            self.assertEqual(result['book_payload_bytes_read'],0)
            self.assertFalse(result['historical_factor_vintages'])

    def test_late_push_tail_is_not_permission_to_enter_after_nominal_expiry(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root);before=values[4].read_bytes()
            self.assertEqual(derivative_identity(values[2][0])['nominal_expiry_ms'],self.expiry)
            for at in (self.expiry,self.expiry+16000):
                self.assertEqual(self.call(root,values,at)['instruments'],[])
            self.assertEqual(values[4].read_bytes(),before)  # retain source tail unchanged

    def test_held_outside_band_retained_until_expiry_not_called_fresh_quotes(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root);held=values[2][-1]
            result=self.call(root,values,self.expiry-60000,held_instruments=[held],hold_end=self.expiry)
            row=next(r for r in result['instruments'] if r['instrument']==held)
            self.assertTrue(row['held_pin']);self.assertFalse(row['entry_eligible'])
            proof=result['held_coverage'][held]
            self.assertFalse(proof['payload_rehashed'])
            self.assertFalse(proof['quote_freshness_through_interval_proven'])
            self.assertEqual(proof['end_ms'],self.expiry)

    def test_hold_cannot_cross_expiry_even_when_source_contains_later_pushes(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root)
            with self.assertRaisesRegex(OkxHistoryUnavailable,'CROSSES_EXPIRY'):
                self.call(root,values,self.expiry-1000,held_instruments=[values[2][-1]],hold_end=self.expiry+1)

    def test_expired_held_is_explicit_unavailability_not_automatic_liquidation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root)
            with self.assertRaisesRegex(OkxHistoryUnavailable,'EXPIRED_NO_FORCED_CLOSE'):
                self.call(root,values,self.expiry,held_instruments=[values[2][-1]],hold_end=self.expiry+1)

    def test_first_observation_after_midnight_is_not_backdated(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root)
            self.assertEqual(self.call(root,values,self.day)['instruments'],[])
            with self.assertRaisesRegex(OkxHistoryUnavailable,'ABSENT_FUTURE'):
                self.call(root,values,self.day,held_instruments=[values[2][-1]],hold_end=self.day+1000)
            result=self.call(root,values,self.day+7,held_instruments=[values[2][-1]],hold_end=self.day+1000)
            self.assertTrue(result['held_coverage'][values[2][-1]]['integrity_and_freshness_checked_at_payload_read'])

    def test_future_only_bootstrap_cannot_qualify_held_inventory(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);values=self.fixture(root);held=values[2][-1]
            values[3]['members'][held]['snapshots']=[dict(ts_ms=self.day+9000)]
            atomic_json(values[4],values[3]);values[5]['sha256']=sha(values[4])
            with self.assertRaisesRegex(OkxHistoryUnavailable,'PAST_BOOTSTRAP_MISSING'):
                self.call(root,values,self.day+1000,held_instruments=[held],hold_end=self.day+2000)


if __name__=='__main__': unittest.main()
