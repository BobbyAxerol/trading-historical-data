"""Synthetic contract checks; never labelled historical option source proof."""
import unittest
from unittest.mock import patch

from loaders.okx_history import OkxHistoryUnavailable
from loaders.okx_options import (HistoricalOptionChain, HistoricalOptionEvents,
    HistoricalInstrumentRules, rules_asof, select_option_candidates)


def revision(name='ETH-USD-X-80-C', strike='80', right='C', expiry=100000000000):
    return dict(instrument=name, inst_type='OPTION', family='ETH-USD', settlement_ccy='ETH',
        premium_ccy='ETH', option_right=right, strike=strike, expiry_ms=expiry,
        valid_from_ms=100, known_from_ms=100, valid_to_ms=None, known_to_ms=None,
        revision_sha256='a'*64)


def reference():
    return dict(instrument='ETH-USD', venue='OKX', role='INDEX', event_ms=900,
                known_ms=900, price='100')


class OptionContractTests(unittest.TestCase):
    def test_inclusive_corridor_both_rights_all_expiries_no_implicit_dte(self):
        rows = [revision(), revision('ETH-USD-Y-120-P', '120', 'P'),
                revision('ETH-USD-X-79-C', '79')]
        result = select_option_candidates(rows, reference(), at_ms=1000, max_reference_age_ms=200)
        self.assertEqual({r['instrument'] for r in result}, {rows[0]['instrument'], rows[1]['instrument']})

    def test_current_rules_never_backdated_and_revision_conflicts_reject(self):
        row = revision()
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'ASOF'):
            rules_asof([row], instruments=[row['instrument']], at_ms=99)
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'conflicting'):
            rules_asof([row, dict(row, revision_sha256='b'*64)], instruments=[row['instrument']], at_ms=100)

    def test_held_outside_band_requires_coverage_and_never_forced_close(self):
        row = revision(strike='150')
        args = dict(at_ms=1000, max_reference_age_ms=200, held=[row['instrument']])
        with self.assertRaisesRegex(OkxHistoryUnavailable, 'HELD_COVERAGE'):
            select_option_candidates([row], reference(), **args)
        result = select_option_candidates([row], reference(), held_coverage=[row['instrument']], **args)
        self.assertFalse(result[0]['entry_eligible'])
        self.assertTrue(result[0]['held_pin'])

    def test_wrong_future_or_stale_index_never_used(self):
        for ref in (dict(reference(), price='NaN'), dict(reference(), known_ms=1001),
                    dict(reference(), event_ms=1), dict(reference(), role='MARK')):
            with self.subTest(ref=ref), self.assertRaises(OkxHistoryUnavailable):
                select_option_candidates([revision()], ref, at_ms=1000, max_reference_age_ms=200)

    def chain(self):
        row = revision()
        quote = dict(instrument=row['instrument'], event_ms=900, known_ms=900, source_order=1,
            settlement_ccy='ETH', premium_ccy='ETH', native_quantity_unit='CONTRACTS',
            quote_source='observed', bid_price='0.1', ask_price='0.2', bid_quantity='0.1', ask_quantity='0.5')
        return dict(status='PASS_OBSERVED_NATIVE_OPTIONS', quote_source='observed', quotes=[quote],
                    index_references=[reference()], instrument_revisions=[row], index_max_age_ms=200)

    def chain_request(self):
        return dict(venue='OKX', underlying='ETH', settlement_scope='coin', as_of='1970-01-01T00:00:01Z',
                    quote_source='observed', max_quote_age_ms=200, check_val=True)

    def test_observed_chain_keeps_exact_units_no_hidden_dte_or_proxy(self):
        surface = self.chain()
        with patch('loaders.okx_options.resolve', return_value=({'option_chain_reference': {}}, 'x')):
            with patch('loaders.okx_options._pinned_json', return_value=('x', surface)):
                frame = HistoricalOptionChain(storage_root='/tmp').load_asof(**self.chain_request())
                self.assertEqual(len(frame), 1)
                self.assertEqual(frame.iloc[0]['native_quantity_unit'], 'CONTRACTS')
                self.assertFalse(frame.iloc[0]['economic_conversion'])
                with self.assertRaises(OkxHistoryUnavailable):
                    HistoricalOptionChain(storage_root='/tmp').load_asof(**dict(self.chain_request(), quote_source='proxy'))
                surface['quotes'][0]['premium_ccy'] = 'USDT'
                with self.assertRaisesRegex(OkxHistoryUnavailable, 'UNIT'):
                    HistoricalOptionChain(storage_root='/tmp').load_asof(**self.chain_request())

    def test_missing_chain_and_invalid_explicit_filters_reject(self):
        with patch('loaders.okx_options.resolve', return_value=({}, 'x')):
            with self.assertRaisesRegex(OkxHistoryUnavailable, 'UNAVAILABLE'):
                HistoricalOptionChain(storage_root='/tmp').load_asof(**self.chain_request())
        for filters in ({'option_type': 'bad'}, {'dte_min': 'NaN'}, {'dte_min': 4, 'dte_max': 1}):
            with self.subTest(filters=filters), self.assertRaises(OkxHistoryUnavailable):
                HistoricalOptionChain(storage_root='/tmp').load_asof(**self.chain_request(), **filters)

    def test_unaccepted_option_events_fail_closed_without_provider_io(self):
        from loaders.okx_replay import BookReplayUnavailable
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            request=dict(venue='OKX',start_date='2026-11-01T00:00:01Z',
                end_date='2026-11-01T00:00:02Z',end_exclusive=True,event_kind='quote')
            with self.assertRaisesRegex(OkxHistoryUnavailable,'explicit ETH coin'):
                next(HistoricalOptionEvents(storage_root=root).iter_batches(**request,instruments=['ETH-USD-X-80-C']))
            with self.assertRaises(BookReplayUnavailable):
                next(HistoricalOptionEvents(storage_root=root).iter_batches(**request,instruments=['ETH-USD-261127-2000-C']))

    def test_namespace_exports_are_same_reader_implementations(self):
        import data_loader
        import primus.historical_market_data as namespace
        for cls in (HistoricalOptionChain, HistoricalOptionEvents, HistoricalInstrumentRules):
            self.assertIs(getattr(data_loader, cls.__name__), cls)
            self.assertIs(getattr(namespace, cls.__name__), cls)
